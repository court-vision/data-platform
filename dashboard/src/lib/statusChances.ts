import type { Schemas } from "@/lib/api"

export type StatusChances = Schemas["StatusChances"]
export type StatusChanceRead = Schemas["StatusChanceRead"]
export type StatusChance = Schemas["StatusChance"]
export type StatusGroup = Schemas["StatusGroup"]
export type StatusChanceCheck = Schemas["StatusChanceCheck"]

/** The window the fit reads: the route's default, longer than any of the page's own windows. */
export const STATUS_CHANCE_DAYS = 60

export const READ_LABELS: Record<StatusChanceRead["read"], string> = {
  morning: "At 10 AM ET",
  tip: "At the tip",
}

/** The same reads inside a sentence or a title. */
export const READ_PHRASES: Record<StatusChanceRead["read"], string> = {
  morning: "at 10 AM ET",
  tip: "at the tip",
}

const STATUS_LABELS: Record<string, string> = {
  out: "Out",
  doubtful: "Doubtful",
  questionable: "Questionable",
  day_to_day: "Day-to-day",
  probable: "Probable",
  available: "Available",
  unknown: "Unknown",
}

export function statusLabel(status: string): string {
  return STATUS_LABELS[status] ?? status
}

/** "0.15", or "—" for a status that sets no cap. Chances read as the table writes them. */
export function formatChance(chance: number | null | undefined): string {
  return chance == null ? "—" : chance.toFixed(2)
}

/** "0.078": a Brier score's gaps are in the third decimal. */
export function formatBrier(score: number | null | undefined): string {
  return score == null ? "—" : score.toFixed(3)
}

/** "111 of 194", or "—" when no player had the status. */
export function formatPlayed(group: StatusGroup): string {
  return group.players === 0 ? "—" : `${group.played.toLocaleString()} of ${group.players.toLocaleString()}`
}
