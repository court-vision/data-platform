import { afterEach, expect, test } from "bun:test"
import type { AskTotals, Total } from "typestry/metrics"

import { askWebsite } from "@/lib/website"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const TODAY = new Date().toISOString().slice(0, 10)
const total = (ok: number, more: Partial<Total>): Total => ({ ok, refused: 0, failed: 0, last_day: TODAY, ...more })
const of = (metric: string, subject: string, ok: number) => total(ok, { metric, subject })
const today = (ok: number, more: Partial<Total>) => total(ok, { ...more, at: `${TODAY}T00:00:00Z` })

const COUNTS = [
  of("page.view", "/", 20), of("page.view", "/week?demo", 24),
  of("visitor.seen", "chrome web store phone", 5), of("visitor.seen", "google phone", 2), of("visitor.seen", "google computer", 4),
  of("desk.used", "week", 2), of("desk.used", "week guest", 1), of("desk.used", "scout", 4),
  of("signup.step", "added a team", 2), of("signup.step", "a new step", 1),
]

function answers({ metrics, by, by_labels = [], slice }: AskTotals) {
  const said = ({ since, totals }: { since?: string; totals: Total[] }) => ({ since: since ?? "2026-12-01T00:00:00Z", until: new Date().toISOString(), read: "points" as const, totals })
  if (slice && metrics?.includes("person.seen")) return said({ totals: [today(3, { subject: "user" }), today(1, { subject: "guest" })] })
  if (slice) return said({ totals: [today(44, { metric: "page.view" }), today(11, { metric: "visitor.seen" })] })
  if (metrics?.includes("page.view")) return said({ totals: COUNTS })
  if (by_labels.includes("country")) return said({ totals: [total(7, { labels: { country: "US" } }), total(4, { labels: { country: "" } })] })
  if (by_labels.includes("device")) return said({ totals: [total(3, { metric: "page.speed", labels: { of: "lcp", device: "phone" }, p75: 4400 }), total(9, { metric: "page.speed", labels: { of: "", device: "phone" }, p75: 1 }), total(2, { metric: "page.shift", labels: { of: "", device: "phone" }, p75: 0.2 })] })
  if (by_labels.includes("page")) return said({ since: `${TODAY}T00:00:00Z`, totals: [total(3, { labels: { of: "lcp", page: "/" }, p75: 1900 }), total(3, { labels: { of: "fcp", page: "/" }, p75: 9 })] })
  if (by?.includes("subject")) return said({ totals: [total(3, { subject: "/week?demo", p75: 0.3 })] })
  return said({ totals: [total(12, { metric: "page.speed", labels: { of: "lcp" }, p75: 2000 }), total(3, { metric: "page.shift", labels: { of: "" }, p75: 0.1 })] })
}

test("the website's visits, from how often each thing was counted", async () => {
  const asked = playMoxie({ totals: answers })
  const data = await askWebsite("7d")
  expect(data.days).toHaveLength(7)
  expect(data.days.at(-1)).toEqual({ day: TODAY, visitors: 11, views: 44, users: 3, guests: 1 })
  expect(data.days[0].visitors).toBe(0)
  expect(data.sources).toEqual([{ name: "google", count: 6 }, { name: "chrome web store", count: 5 }])
  expect(data.devices).toEqual([{ name: "phone", count: 7 }, { name: "computer", count: 4 }])
  expect(data.countries.map(({ name }) => name)).toEqual(["US", ""])
  expect(data.pages).toEqual([{ page: "/week?demo", views: 24, lcp: undefined, cls: 0.3 }, { page: "/", views: 20, lcp: 1900, cls: undefined }])
  expect(data.desks).toEqual([{ desk: "scout", users: 4, guests: 0 }, { desk: "week", users: 2, guests: 1 }])
  // The steps we know in their order, whether anybody took them, then any other
  expect(data.steps.map(({ count }) => count)).toEqual([0, 0, 0, 2, 0, 0, 1])
  // The one that reaches back the least says how far
  expect(data.points_since).toBe(TODAY)
  expect(asked.every(({ body }) => (body as AskTotals).services?.join() === "backend")).toBe(true)
  // Every name on each of 90 days would be more totals than moxie answers with
  expect(asked.some(({ body }) => (body as AskTotals).slice && (body as AskTotals).metrics?.includes("page.view") && (body as AskTotals).by?.includes("subject"))).toBe(false)
})

test("each vital is there, measured or not, with how it is on each device", async () => {
  playMoxie({ totals: answers })
  const { vitals } = await askWebsite("90d")
  expect(vitals.map(({ vital, measured }) => [vital, measured])).toEqual([["ttfb", 0], ["fcp", 0], ["lcp", 12], ["inp", 0], ["cls", 3]])
  expect(vitals.find(({ vital }) => vital === "lcp")).toEqual({ vital: "lcp", measured: 12, p75: 2000, phone: 4400 })
  expect(vitals.find(({ vital }) => vital === "cls")).toEqual({ vital: "cls", measured: 3, p75: 0.1, phone: 0.2 })
})
