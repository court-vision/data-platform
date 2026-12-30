import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"

export type NewsClaimsScorecard = Schemas["NewsClaimsScorecard"]
export type NewsClaimsSummary = Schemas["NewsClaimsSummary"]
export type NewsClaimCall = Schemas["NewsClaimCall"]
export type NewsClaimTally = Schemas["NewsClaimTally"]
export type Agreement = NewsClaimCall["agreement"]
export type Grade = NonNullable<NewsClaimCall["grade"]>

/** What each way the two readers can stand is called on the page, and what it means. */
export const AGREEMENTS: Record<Agreement, { label: string; note: string }> = {
  same: { label: "Same word", note: "both read a status, and the same one" },
  differ: { label: "Different words", note: "both read a status, and not the same one" },
  jev_only: { label: "Jev only", note: "Jev read a status where our reader read none" },
  resolver_only: { label: "Our reader only", note: "our reader read a status where Jev claimed none" },
  neither: { label: "Neither", note: "no status from either: a recap, a stat line, a note about another game" },
}

export const GRADES: Record<Grade, { label: string; note: string; tone?: Tone }> = {
  right: { label: "Right", note: "he did what the word leans toward", tone: "up" },
  wrong: { label: "Wrong", note: "he did the opposite of what the word leans toward", tone: "down" },
  open: { label: "Open", note: "questionable leans neither way", tone: "quiet" },
  pending: { label: "Pending", note: "the game has not tipped, or its stats are not in", tone: "live" },
}

const NEWS_SOURCES: Record<string, string> = {
  espn_injuries: "ESPN injuries",
  espn_player_news: "ESPN player news",
  rotowire_rss: "Rotowire",
  realgm_rss: "RealGM",
}

export function newsSourceLabel(source: string): string {
  return NEWS_SOURCES[source] ?? source
}

export type ReadingsShow = "look" | "claims" | "all"

export const READINGS_SHOWS: readonly { key: ReadingsShow; label: string }[] = [
  { key: "look", label: "Worth a look" },
  { key: "claims", label: "Claims" },
  { key: "all", label: "All" },
]

export function parseReadingsShow(raw: string | null): ReadingsShow {
  return READINGS_SHOWS.some((option) => option.key === raw) ? (raw as ReadingsShow) : "look"
}

/**
 * Worth a look: a reading either reader got wrong, or one where the two did not
 * read the same thing. Those are the ones that say whether the model earns its place.
 */
export function worthALook(call: NewsClaimCall): boolean {
  return (
    call.grade === "wrong" ||
    call.resolver_grade === "wrong" ||
    call.agreement === "differ" ||
    call.agreement === "jev_only" ||
    call.agreement === "resolver_only"
  )
}

export function shownReadings(calls: readonly NewsClaimCall[], show: ReadingsShow): NewsClaimCall[] {
  if (show === "all") return [...calls]
  return calls.filter(show === "claims" ? (call) => call.claim != null : worthALook)
}

/** "12 of 13": a tally's right answers over the ones that could be right or wrong. */
export function decided(tally: NewsClaimTally): string {
  return tally.right + " of " + (tally.right + tally.wrong)
}

/** "$0.0013": request costs are fractions of a cent, so four places; "$2.00" from a dollar up. */
export function formatUsd(value: number | null | undefined): string {
  if (value == null) return "—"
  return "$" + value.toFixed(value >= 1 || value === 0 ? 2 : 4)
}

/** "0.97": a claim's chance and its status's, to the two places they are set in. */
export function formatChance(chance: number | null | undefined): string {
  return chance == null ? "—" : chance.toFixed(2)
}
