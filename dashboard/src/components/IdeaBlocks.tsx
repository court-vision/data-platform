import { ChevronRight } from "lucide-react"
import { Fragment, useState } from "react"

import { Block, Chip, Choice, Sep } from "@/components/blocks"
import {
  aimedAt,
  changeText,
  earlierIdeas,
  figureLabel,
  FIGURES,
  formatGain,
  heldDetail,
  ideaGroups,
  markOf,
  pickText,
  readsTone,
  readsWord,
  seasonsText,
  triedIdeas,
  valuesText,
  verdictWord,
  waitingIdeas,
  WHENS,
  type ModelIdea,
  type ModelIdeaEarlier,
  type ModelIdeaMark,
  type ModelIdeaRun,
} from "@/lib/ideas"
import { formatDay } from "@/lib/time"
import s from "./sheet.module.css"
import i from "./ideas.module.css"

type Figure = ModelIdeaMark["figure"]
type Held = Parameters<typeof heldDetail>[1]

/** A change in its colour, or in none when it could be luck. A maybe says so with a question mark. */
export function Change({ figure, held, label }: { figure: Figure; held: Held | undefined; label: string }) {
  if (!held) return <span className={i.none}>—</span>
  const maybe = held.reads === "maybe_better" || held.reads === "maybe_worse"
  return (
    <span
      className={i.change}
      data-tone={readsTone(held.reads)}
      data-same={held.reads === "same" || undefined}
      title={`${label}: ${readsWord(held.reads)}. ${heldDetail(figure, held)}`}
    >
      {changeText(figure, held)}
      {maybe && <span title={readsWord(held.reads)}>?</span>}
      <span className={i.hidden}> {readsWord(held.reads)}</span>
    </span>
  )
}

/** The whole scoreboard of one set of numbers held to another, and who it helps. */
export function Scoreboard({ board, groups }: Pick<ModelIdeaRun, "board" | "groups">) {
  return (
    <>
      <div className={i.scroll}>
        <table className={`${s.table} ${i.board}`}>
          <thead>
            <tr>
              <th scope="col">The whole scoreboard</th>
              {WHENS.map((when) => (
                <th key={when.key} scope="col" className={s.num}>
                  {when.label}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {FIGURES.map((figure) => (
              <tr key={figure.key}>
                <th scope="row" className={s.nowrap}>
                  {figure.label}
                </th>
                {WHENS.map((when) => (
                  <td key={when.key} className={s.num}>
                    <Change figure={figure.key} held={markOf({ board }, when.key, figure.key)} label={`${figure.label}, ${when.label.toLowerCase()}`} />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className={i.boardHead}>That morning's points, by who the player is</p>
      <div className={i.groups}>
        {ideaGroups(groups).map((section) => (
          <dl key={section.by} className={i.group}>
            <dt className={i.groupHead}>{section.label}</dt>
            {section.rows.map(({ label, group }) => (
              <dd key={label} className={i.groupRow}>
                <span>{label}</span>
                <Change figure="points" held={group} label={label} />
              </dd>
            ))}
          </dl>
        ))}
      </div>
    </>
  )
}

/** One idea's newest run in full: what it is, the whole scoreboard, and who it helps. */
function RunDetail({ idea, run }: { idea: ModelIdea; run: ModelIdeaRun }) {
  const picked = pickText(run)
  return (
    <div className={i.detail}>
      <p className={i.why}>{idea.why}</p>
      <p className={i.facts}>
        <span>{formatDay(run.on)}</span>
        <Sep />
        <span>
          {run.nights.toLocaleString()} nights and {run.lines.toLocaleString()} lines, {seasonsText(run)}
        </span>
        <Sep />
        <span>{idea.kind === "live" ? `taken away with ${valuesText(run.values)}` : valuesText(run.values)}</span>
        {picked && (
          <>
            <Sep />
            <span>{picked}</span>
          </>
        )}
        {!run.current && (
          <>
            <Sep />
            <span className={s.warn}>held to an earlier model</span>
          </>
        )}
      </p>
      <Scoreboard {...run} />
      {idea.runs.length > 1 && (
        <p className={i.facts}>
          Before this:{" "}
          {idea.runs
            .slice(1)
            .map((earlier) => `${formatDay(earlier.on)}, ${verdictWord(idea, earlier).label.toLowerCase()}`)
            .join("; ")}
        </p>
      )}
    </div>
  )
}

/** The ideas of one kind that have been run, a row each, one of them open. */
export function IdeasBlock({
  title,
  text,
  kind,
  ideas,
  open,
  onOpen,
}: {
  title: string
  text: string
  kind: ModelIdea["kind"]
  ideas: readonly ModelIdea[]
  open: string | null
  onOpen: (id: string | null) => void
}) {
  const rows = triedIdeas(ideas, kind)
  const columns = WHENS.length + 4
  return (
    <Block title={title} count={rows.length} text={text}>
      {rows.length === 0 ? (
        <p className={s.empty}>None has been run yet.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "64rem" }}>
            <thead>
              <tr>
                <th scope="col">Idea</th>
                {WHENS.map((when) => (
                  <th key={when.key} scope="col" className={s.num}>
                    {when.label}
                  </th>
                ))}
                <th scope="col" className={s.num} title="The points the night's three best pickups came to, each, priced that morning">
                  Points a pickup
                </th>
                <th scope="col" className={s.num} title="Close start-or-sit calls it had right, priced that morning">
                  Close calls
                </th>
                <th scope="col">Verdict</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(({ idea, run }) => {
                const on = open === idea.id
                const word = verdictWord(idea, run)
                return (
                  <Fragment key={idea.id}>
                    <tr className={i.row} data-open={on || undefined}>
                      <th scope="row">
                        <button type="button" className={i.toggle} aria-expanded={on} onClick={() => onOpen(on ? null : idea.id)}>
                          <ChevronRight size={13} aria-hidden />
                          <span>
                            {idea.name}
                            <span className={s.under}>
                              aims at {idea.aim === "chance" ? "the chance to play" : idea.aim}
                              {idea.since && ` · live since ${formatDay(idea.since)}`}
                            </span>
                          </span>
                        </button>
                      </th>
                      {WHENS.map((when) => {
                        const figure = aimedAt(idea, when.key)
                        return (
                          <td key={when.key} className={s.num}>
                            <Change figure={figure} held={markOf(run, when.key, figure)} label={`${figureLabel(figure)}, ${when.label.toLowerCase()}`} />
                          </td>
                        )
                      })}
                      {(["pickups", "close_calls"] as const).map((figure) => (
                        <td key={figure} className={s.num}>
                          <Change figure={figure} held={markOf(run, "tonight", figure)} label={figureLabel(figure)} />
                        </td>
                      ))}
                      <td>
                        <Chip tone={word.tone}>{word.label}</Chip>
                      </td>
                    </tr>
                    {on && (
                      <tr>
                        <td colSpan={columns} className={i.detailCell}>
                          <RunDetail idea={idea} run={run} />
                        </td>
                      </tr>
                    )}
                  </Fragment>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

/** The ideas nothing can be said of yet, and why. */
export function WaitingBlock({ ideas }: { ideas: readonly ModelIdea[] }) {
  const waiting = waitingIdeas(ideas)
  if (waiting.length === 0) return null
  return (
    <Block title="Not tried yet" count={waiting.length}>
      <ul className={i.waiting}>
        {waiting.map((idea) => (
          <li key={idea.id}>
            <span className={i.waitingName}>{idea.name}</span>
            <span className={i.waitingText}>{idea.why}</span>
            <span className={i.waitingNeeds}>{idea.needs ? `First: ${idea.needs}` : "Listed, and not run yet."}</span>
          </li>
        ))}
      </ul>
    </Block>
  )
}

type Which = "helped" | "all"

/** What was measured before the scoreboard, on the next game alone. */
export function EarlierBlock({ earlier }: { earlier: readonly ModelIdeaEarlier[] }) {
  const [which, setWhich] = useState<Which>("helped")
  const options = [
    { key: "helped", label: `Helped (${earlierIdeas(earlier, false).length})` },
    { key: "all", label: `All (${earlier.length})` },
  ] as const
  return (
    <Block
      title="Before the scoreboard"
      count={earlier.length}
      text="Tested one at a time on nine seasons on December 20, as a correction to the next game's points alone. Many of them say the same thing, so the gains do not add up."
      right={<Choice label="Show" options={options} value={which} onChange={setWhich} />}
    >
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">What was added to the line</th>
              <th scope="col">About</th>
              <th scope="col" className={s.num}>
                Typical miss, smaller by
              </th>
              <th scope="col" className={s.num}>
                Give or take luck
              </th>
            </tr>
          </thead>
          <tbody>
            {earlierIdeas(earlier, which === "all").map((idea) => (
              <tr key={`${idea.group} ${idea.name}`}>
                <th scope="row">{idea.name}</th>
                <td>{idea.group}</td>
                <td className={s.num}>
                  <span className={i.change} data-tone={idea.helps ? "up" : undefined} data-same={!idea.helps || undefined}>
                    {formatGain(idea.gain)}
                  </span>
                </td>
                <td className={s.num}>
                  {formatGain(idea.low)} to {formatGain(idea.high)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}
