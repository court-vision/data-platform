import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"
import { formatCentral, formatDay } from "@/lib/time"

export type ModelVersions = Schemas["ModelVersions"]
export type ModelVersion = Schemas["ModelVersionEntry"]
export type ModelVersionMoved = Schemas["ModelVersionMoved"]
export type ModelVersionTrial = Schemas["ModelVersionTrial"]

/** What a version is called in a sentence: none is the numbers the engine was built with. */
export function versionName(id: number | null): string {
  return id === null ? "the engine's own numbers" : `version ${id}`
}

export interface VersionState {
  label: string
  tone: Tone
  /** Why it stands where it does, for a reader who points at it. */
  why: string
  adoptable: boolean
}

/** Where a version stands, and whether it can be put in force from here. */
export function versionState(version: ModelVersion): VersionState {
  const { trial } = version
  if (version.in_force)
    return { label: "In force", tone: "up", why: "The engine prices from it", adoptable: false }
  if (!version.of_this_file)
    return { label: "Older model", tone: "quiet", why: "The model has gained a part since, which this refit does not have", adoptable: false }
  if (!version.passes)
    return { label: "Does not pass", tone: "quiet", why: "No better on past seasons, or worse at something", adoptable: false }
  if (version.dropped_at)
    return { label: "Went back", tone: "warn", why: `In force until ${formatCentral(version.dropped_at)}`, adoptable: true }
  if (version.adopted_at)
    return { label: "Replaced", tone: "quiet", why: `Adopted ${formatCentral(version.adopted_at)}, and another one after it`, adoptable: true }
  if (trial?.outcome === "harmed")
    return { label: "Did harm", tone: "warn", why: "Worse than the live numbers on new games, so it never goes live", adoptable: false }
  if (version.on_trial) {
    const why = "Priced beside the live numbers each new night. It goes live by itself after a week of them, unless it does harm"
    return { label: trial ? `On trial, ${trial.nights.length} of ${trial.takes}` : "On trial", tone: "live", why, adoptable: true }
  }
  return { label: "Passes", tone: "up", why: "Better on past seasons, but not on trial any more: a newer refit was made since, or other numbers went live", adoptable: true }
}

/** The nights of a trial: "Dec 26 to Jan 1". */
export function trialNights({ nights }: Pick<ModelVersionTrial, "nights">): string {
  const [first, last] = [nights[0], nights.at(-1)]
  return first === last ? formatDay(first) : `${formatDay(first)} to ${formatDay(last)}`
}

/** A weight as it is read: four figures of it, whatever its size. */
export function weightText(value: number): string {
  return value.toLocaleString("en-US", { maximumSignificantDigits: 4 })
}

/** "minutes.near_rates.half_life_days" is "near rates, half life days" under Minutes. */
export function weightName(name: string): string {
  return name.replaceAll(".", ", ").replaceAll("_", " ")
}
