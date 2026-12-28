import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"
import { formatNumber, formatSigned, groupLabel } from "@/lib/model"

export type ModelIdeas = Schemas["ModelIdeas"]
export type ModelIdea = Schemas["ModelIdea"]
export type ModelIdeaRun = Schemas["ModelIdeaRun"]
export type ModelIdeaMark = Schemas["ModelIdeaMark"]
export type ModelIdeaGroup = Schemas["ModelIdeaGroup"]
export type ModelIdeaEarlier = Schemas["ModelIdeaEarlier"]

type When = ModelIdeaMark["when"]
type Figure = ModelIdeaMark["figure"]
type Held = Pick<ModelIdeaMark, "without" | "with_it" | "gain" | "noise" | "better" | "seasons" | "reads">

// ---------------------------------------------------------------- the board's rows and columns

export const WHENS: readonly { key: When; label: string }[] = [
  { key: "tonight", label: "That morning" },
  { key: "tipoff", label: "Before tip-off" },
  { key: "week", label: "1 week out" },
  { key: "month", label: "4 weeks out" },
  { key: "rest_of_season", label: "Rest of season" },
]

export const FIGURES: readonly { key: Figure; label: string }[] = [
  { key: "points", label: "Points" },
  { key: "minutes", label: "Minutes" },
  { key: "points_at_his_minutes", label: "Points at his real minutes" },
  { key: "chance", label: "Chance to play" },
  { key: "games", label: "Games played" },
  { key: "pickups", label: "Points a pickup" },
  { key: "close_calls", label: "Close calls right" },
]

export function figureLabel(key: string): string {
  return FIGURES.find((figure) => figure.key === key)?.label ?? key
}

export function markOf(run: Pick<ModelIdeaRun, "board">, when: When, figure: Figure): ModelIdeaMark | undefined {
  return run.board.find((mark) => mark.when === when && mark.figure === figure)
}

/** What a column shows of an idea: what it aims for. Over the rest of a season a chance is the games he plays. */
export function aimedAt(idea: Pick<ModelIdea, "aim">, when: When): Figure {
  return idea.aim === "chance" && when === "rest_of_season" ? "games" : idea.aim
}

// ---------------------------------------------------------------- one comparison

/** A typical miss smaller by a share of itself: "+0.19%". A change that rounds to nothing has no sign. */
export function formatGain(gain: number): string {
  return `${formatSigned(gain * 100, 2)}%`
}

/** The change as a reader would put it: points for a pickup, calls in a hundred, a share for a miss. */
export function changeText(figure: Figure, held: Held): string {
  if (figure === "pickups") return formatSigned(held.with_it - held.without, 2)
  if (figure === "close_calls") return `${formatSigned((held.with_it - held.without) * 100)}%`
  return formatGain(held.gain)
}

function shown(figure: Figure, value: number): string {
  if (figure === "close_calls") return `${formatNumber(value * 100)}%`
  return formatNumber(value, figure === "chance" ? 4 : 2)
}

const WORDS: Record<ModelIdeaMark["reads"], string> = {
  better: "better",
  maybe_better: "maybe better",
  same: "no clear difference",
  maybe_worse: "maybe worse",
  worse: "worse",
}

export function readsWord(reads: ModelIdeaMark["reads"]): string {
  return WORDS[reads]
}

/** A colour for what is told apart from luck, and only for that. */
export function readsTone(reads: ModelIdeaMark["reads"]): Tone | undefined {
  if (reads === "better") return "up"
  if (reads === "worse") return "down"
  return undefined
}

/** "12.40 without it, 12.38 with it. Better in 8 of 8 seasons; luck moves it 0.03%." */
export function heldDetail(figure: Figure, held: Held): string {
  const luck = `luck moves it ${(held.noise * 100).toFixed(2)}%`
  return `${shown(figure, held.without)} without it, ${shown(figure, held.with_it)} with it. Better in ${held.better} of ${held.seasons} seasons; ${luck}.`
}

// ---------------------------------------------------------------- one run

export interface VerdictWord {
  label: string
  tone: Tone
}

const NEW: Record<ModelIdeaRun["verdict"], VerdictWord> = {
  better: { label: "Better", tone: "up" },
  mixed: { label: "Mixed", tone: "warn" },
  same: { label: "No difference", tone: "quiet" },
  worse: { label: "Worse", tone: "down" },
}

const LIVE: Record<ModelIdeaRun["verdict"], VerdictWord> = {
  better: { label: "Earns its place", tone: "up" },
  mixed: { label: "Mixed", tone: "warn" },
  same: { label: "No difference", tone: "quiet" },
  worse: { label: "Hurts", tone: "down" },
}

export function verdictWord(idea: Pick<ModelIdea, "kind">, run: Pick<ModelIdeaRun, "verdict">): VerdictWord {
  return (idea.kind === "live" ? LIVE : NEW)[run.verdict]
}

/** "2019-20 to 2026-27": a run's seasons are always in a row. */
export function seasonsText(run: Pick<ModelIdeaRun, "seasons">): string {
  const [first, last] = [run.seasons[0], run.seasons.at(-1)]
  return first === last ? (first ?? "") : `${first} to ${last}`
}

/** "near_memory 2.5, near_memory_half_life 10": the weights by their own names. */
export function valuesText(values: ModelIdeaRun["values"]): string {
  return Object.entries(values)
    .map(([path, value]) => `${path.split(".").slice(1).join(".") || path} ${value}`)
    .join(", ")
}

/** How its values were settled, or nothing for an idea with one set. */
export function pickText(run: Pick<ModelIdeaRun, "variants" | "agreed" | "seasons">): string | null {
  if (run.variants < 2) return null
  return `${run.variants} sets of values tried; leaving each season out, ${run.agreed} of ${run.seasons.length} picked this one`
}

export interface IdeaGroupSection {
  by: string
  label: string
  rows: { label: string; group: ModelIdeaGroup }[]
}

/** The groups under their headings, in the order they came. */
export function ideaGroups(groups: readonly ModelIdeaGroup[]): IdeaGroupSection[] {
  const sections: IdeaGroupSection[] = []
  for (const group of groups) {
    const { heading, label } = groupLabel(group.by, group.key)
    let section = sections.find((s) => s.by === group.by)
    if (!section) {
      section = { by: group.by, label: heading, rows: [] }
      sections.push(section)
    }
    section.rows.push({ label, group })
  }
  return sections
}

// ---------------------------------------------------------------- the lists

/** The ideas a table can hold: the ones that have been run. */
export function triedIdeas(ideas: readonly ModelIdea[], kind: ModelIdea["kind"]): { idea: ModelIdea; run: ModelIdeaRun }[] {
  return ideas.flatMap((idea) => (idea.kind === kind && idea.runs[0] ? [{ idea, run: idea.runs[0] }] : []))
}

export function waitingIdeas(ideas: readonly ModelIdea[]): ModelIdea[] {
  return ideas.filter((idea) => idea.runs.length === 0)
}

/** The largest gain first. */
export function earlierIdeas(earlier: readonly ModelIdeaEarlier[], all: boolean): ModelIdeaEarlier[] {
  return earlier.filter((idea) => all || idea.helps).sort((a, b) => b.gain - a.gain)
}
