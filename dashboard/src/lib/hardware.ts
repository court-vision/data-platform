import type { Schemas } from "@/lib/api"
import { formatSlice } from "@/lib/latency"
import { formatCpu, formatMemory, type Reading } from "@/lib/services"
import { formatClockCentral, formatDay } from "@/lib/time"

export type Hardware = Schemas["Hardware"]
export type HardwareSlice = Schemas["HardwareSlice"]
export type HardwareWindow = Hardware["window"]

export const WINDOWS: readonly { key: HardwareWindow; label: string }[] = [
  { key: "24h", label: "24h" },
  { key: "7d", label: "7d" },
  { key: "30d", label: "30d" },
  { key: "90d", label: "90d" },
]

export function parseWindow(value: string | null): HardwareWindow {
  return WINDOWS.find((window) => window.key === value)?.key ?? "24h"
}

const DAY_S = 86_400

/** 1.64 GB: added up over every service, a tenth of a GB is too much to round away. */
export function formatTotalMemory(mb: number): string {
  return mb < 999.5 ? formatMemory(mb) : `${(mb / 1000).toFixed(2)} GB`
}

/** One of the two lines: what it is of, and how its numbers are written. */
export interface Measure {
  key: "memory" | "cpu"
  label: string
  format: (value: number) => string
  tick: (value: number) => string
}

export const MEASURES: readonly Measure[] = [
  { key: "memory", label: "Memory", format: formatTotalMemory, tick: (mb) => (mb === 0 ? "0" : formatMemory(mb).replace(".0 ", " ")) },
  { key: "cpu", label: "Processor", format: (percent) => `${formatCpu(percent)} of a core`, tick: (percent) => (percent === 0 ? "0" : `${percent}%`) },
]

/** A round top for an axis from zero, whose half is round too. */
export function roundTop(most: number): number {
  if (!(most > 0)) return 1
  const power = 10 ** Math.floor(Math.log10(most))
  const top = ([1, 2, 3, 4, 5, 6, 8].find((step) => step * power >= most) ?? 10) * power
  return Number(top.toPrecision(1)) // 3 * 0.1 is 0.30000000000000004
}

/** The line, 100 wide and 100 high, each slice at its middle. It breaks where nobody said anything, and a slice on its own is a dot. */
export function linePath(values: readonly (number | null | undefined)[], top: number): string {
  let drawing = false
  return values
    .map((value, nth) => {
      if (value == null) {
        drawing = false
        return ""
      }
      const to = `${drawing ? "L" : "M"}${place(nth, values.length).toFixed(2)} ${(100 - (value / top) * 100).toFixed(2)}${drawing ? "" : "h0"}`
      drawing = true
      return to
    })
    .filter(Boolean)
    .join(" ")
}

/** Where the middle of a slice is, in percent of the width. */
export function place(nth: number, count: number): number {
  return ((nth + 0.5) / count) * 100
}

export interface TimeTick {
  /** In percent of the width. */
  at: number
  label: string
}

const ON_THE_AXIS = /^(12|4|8):00 /
const MOST_DAYS = 6

/** The times under the chart: every four hours by the clock in Central, or up to six days counted back from today. */
export function timeTicks({ slices, slice_seconds }: Pick<Hardware, "slices" | "slice_seconds">): TimeTick[] {
  const count = slices.length
  if (count === 0) return []
  if (slice_seconds >= DAY_S) {
    const every = Math.ceil(count / MOST_DAYS)
    return slices.flatMap(({ at }, nth) => ((count - 1 - nth) % every === 0 ? [{ at: place(nth, count), label: formatDay(at.slice(0, 10)) }] : []))
  }
  const [from, length] = [Date.parse(slices[0].at), count * slice_seconds * 1000]
  const found: TimeTick[] = []
  for (let hour = Math.ceil(from / 3_600_000) * 3_600_000; hour < from + length; hour += 3_600_000) {
    const clock = formatClockCentral(hour)
    if (ON_THE_AXIS.test(clock)) found.push({ at: ((hour - from) / length) * 100, label: clock.replace(":00", "") })
  }
  return found
}

/** The newest slice that somebody said something in, or -1. */
export function newest(slices: readonly HardwareSlice[]): number {
  let nth = slices.length - 1
  while (nth >= 0 && slices[nth].memory == null && slices[nth].cpu == null) nth -= 1
  return nth
}

/** The time in the middle of a slice. What is picked is kept as this and not as the slice's number, since the slices move on with every read. */
export function timeOf({ slices, slice_seconds }: Pick<Hardware, "slices" | "slice_seconds">, nth: number): number {
  return Date.parse(slices[nth].at) + slice_seconds * 500
}

/** The slice that a time is in, or null once it has left the window. */
export function sliceAt({ slices, slice_seconds }: Pick<Hardware, "slices" | "slice_seconds">, time: number | null): number | null {
  if (time === null || slices.length === 0) return null
  const nth = Math.floor((time - Date.parse(slices[0].at)) / (slice_seconds * 1000))
  return nth >= 0 && nth < slices.length ? nth : null
}

/** What the numbers beside the lines are of: when, and how many services they add up. */
export function describeSlice({ slices, slice_seconds }: Pick<Hardware, "slices" | "slice_seconds">, nth: number): string {
  const { at, services } = slices[nth]
  const last = nth === slices.length - 1
  const when = !last ? formatSlice(at, slice_seconds) : slice_seconds >= DAY_S ? "Today so far, UTC" : `The last ${slice_seconds / 60} minutes`
  return `${when} · ${services === 0 ? "nobody said" : `${services} ${services === 1 ? "service" : "services"} added up`}`
}

/** Who runs on Railway and said nothing of what it takes in the last 24 hours, so that the newest sum is without it. The website runs at Vercel, and one asleep takes nothing. */
export function notIn(readings: Iterable<Reading>): string[] {
  return [...readings]
    .filter(({ service, state, memory, cpu }) => service.key !== "website" && state !== "asleep" && memory === null && cpu === null)
    .map(({ service }) => service.label)
}
