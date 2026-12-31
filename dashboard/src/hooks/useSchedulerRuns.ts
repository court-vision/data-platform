import { queryOptions, useQuery, type QueryClient } from "@tanstack/react-query"
import type { AskPoints, Total } from "typestry/metrics"

import { every, retryRead } from "@/lib/api"
import { firstOf, hoursAgo, readPoints, readTotals } from "@/lib/moxie"
import { useSignedIn } from "@/lib/session"
import { columnsOf, jobRunOf, SLOTS, type Column, type JobRun, type Mark, type TimelineRange } from "@/lib/timeline"

const KEY = ["dashboard", "scheduler"] as const
const HOUR_MS = 3_600_000
const DAY_MS = 24 * HOUR_MS

/** gofer's clock and flows both send it, and until December 29, 2026 the data platform did for them: so of everybody. */
const JOB_RUNS = { metrics: ["job.run"] }

/** The runs of a window by job and column. */
export interface SchedulerRuns {
  hours: number
  columnMs: number
  columns: Column[]
}

/** A day is watched like the page's other panels; several days are more to read and change less. */
export function schedulerRefetchMs(hours: number): number {
  return hours <= 24 ? 60_000 : 5 * 60_000
}

/** The runs from one moment to another, counted by job and slice of time, so many seconds each. */
async function count(slice: number, since: string, until?: string): Promise<Total[]> {
  return (await readTotals({ ...JOB_RUNS, by: ["subject"], by_labels: ["retried"], slice, since, until })).totals
}

/** One day's, in UTC. A run is told of when it is over, so a day's last ones can come some time after it: an answer is kept for good only
 *  when it was asked for an hour past the day's end. */
function dayQuery(slice: number, day: number) {
  return queryOptions({
    queryKey: [...KEY, "day", slice, day] as const,
    queryFn: () => count(slice, new Date(day).toISOString(), new Date(day + DAY_MS).toISOString()),
    staleTime: ({ state }) => (state.dataUpdatedAt > day + DAY_MS + HOUR_MS ? Infinity : 0),
    gcTime: HOUR_MS,
  })
}

/**
 * The timeline's runs. moxie reads the points of a day at most when it is asked for slices of less than a day, so several days are
 * asked for one by one, and a day that is over only once.
 */
export async function askScheduler(client: QueryClient, hours: number): Promise<SchedulerRuns> {
  const now = Date.now()
  const slice = (hours * 3600) / SLOTS
  const totals: Total[] = []
  if (hours <= 24) {
    totals.push(...(await count(slice, hoursAgo(hours, now))))
  } else {
    for (let day = Date.parse(firstOf(1, now)); day + DAY_MS > now - hours * HOUR_MS; day -= DAY_MS) {
      totals.push(...(await client.fetchQuery(dayQuery(slice, day))))
    }
  }
  return { hours, columnMs: slice * 1000, columns: columnsOf(totals) }
}

export function schedulerRunsQuery(hours: number) {
  return queryOptions({
    queryKey: [...KEY, hours] as const,
    queryFn: ({ client }): Promise<SchedulerRuns> => askScheduler(client, hours),
    refetchInterval: every(schedulerRefetchMs(hours), 5 * 60_000),
    // A new range is a new key. The last range's answer stays in hand while
    // the next one loads; `schedulerWindow` says whether it may be drawn.
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** gofer's runs over the last so many hours. */
export function useSchedulerRuns(hours: number) {
  const signedIn = useSignedIn()
  return useQuery({ ...schedulerRunsQuery(hours), enabled: signedIn })
}

/** What the timeline draws. */
export interface SchedulerWindow {
  columns: readonly Column[]
  columnMs: number
  loading: boolean
  error: string | null
}

/**
 * The query as the timeline draws it.
 *
 * While a new range loads, the query still holds the last range's answer. A
 * wider one covers the window asked for and is drawn until the range's own
 * lands. A narrower one is not: the axis is already the new range's, so its
 * runs would fill the right-hand end and leave the rest reading as days in
 * which nothing ran. Either way the timeline is told it is loading.
 */
export function schedulerWindow(
  range: TimelineRange,
  { data, error, isPlaceholderData }: { data: SchedulerRuns | undefined; error: Error | null; isPlaceholderData: boolean },
): SchedulerWindow {
  const drawn = data && data.hours >= range.hours ? data : undefined
  return {
    columns: drawn?.columns ?? [],
    columnMs: drawn?.columnMs ?? 0,
    loading: !error && (isPlaceholderData || !data),
    error: error?.message ?? null,
  }
}

/** How many of a mark's failed and retried runs are listed. */
export const LISTED = 5

/** What a mark opens onto: its newest run, and the newest few that failed, then those that were retried. */
export interface MarkRuns {
  latest: JobRun | null
  troubled: JobRun[]
}

export function markRunsQuery({ job, first, last, failed, retried }: Mark) {
  return queryOptions({
    queryKey: [...KEY, "mark", job, first, last, failed, retried] as const,
    queryFn: async (): Promise<MarkRuns> => {
      // moxie looks up to a moment and not including it
      const its = { ...JOB_RUNS, subject: job, since: first, until: new Date(Date.parse(last) + 1).toISOString() }
      const ask = async (more: Pick<AskPoints, "limit" | "outcomes" | "labels">) => (await readPoints({ ...its, ...more })).points.map(jobRunOf)
      const [[latest = null], failures, retries] = await Promise.all([
        ask({ limit: 1 }),
        failed > 0 ? ask({ limit: LISTED, outcomes: ["failed"] }) : [],
        retried > 0 ? ask({ limit: LISTED, outcomes: ["ok"], labels: { retried: "yes" } }) : [],
      ])
      return { latest, troubled: [...failures, ...retries].slice(0, LISTED) }
    },
    staleTime: Infinity,
    retry: retryRead,
  })
}

/** Asked when the mark is opened. */
export function useMarkRuns(mark: Mark) {
  return useQuery(markRunsQuery(mark))
}
