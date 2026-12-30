/**
 * What our services measured, asked of moxie, which keeps it. The browser has no way to moxie: our own API hands a question on
 * and gives the answer back as it came (api/v1/measured.py). What each number means on a page is that page's own.
 */
import type { AskMetrics, AskPoints, AskTotals, MetricsMeasured, Now, PointsKept, Totals } from "typestry/metrics"

import { apiFetch } from "@/lib/api"

function ask<Answer>(route: `POST /v1/read/${string}`, what: object = {}): Promise<Answer> {
  return apiFetch<Answer>(route.replace("POST /v1/", "/v1/dashboard/"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(what),
  })
}

/** The last 24 hours of everything, and what is wrong at this moment. */
export const readNow = () => ask<Now>("POST /v1/read/now")

/** What is measured, how it went over whole days, and what was wrong in them. */
export const readMetrics = (what: AskMetrics) => ask<MetricsMeasured>("POST /v1/read/metrics", what)

/** Points added up, by what they are asked to be told apart by. */
export const readTotals = (what: AskTotals) => ask<Totals>("POST /v1/read/totals", what)

/** The points themselves. */
export const readPoints = (what: AskPoints) => ask<PointsKept>("POST /v1/read/points", what)

const A_DAY_MS = 86_400_000

/** Midnight in UTC, as moxie counts its days, of the first of so many, today's included. */
export function firstOf(days: number, now = Date.now()): string {
  return new Date((Math.floor(now / A_DAY_MS) - days + 1) * A_DAY_MS).toISOString()
}

export function hoursAgo(hours: number, now = Date.now()): string {
  return new Date(now - hours * 3_600_000).toISOString()
}

/** How many points there were, however they went. */
export function pointsOf({ ok, refused, failed }: { ok: number; refused: number; failed: number }): number {
  return ok + refused + failed
}
