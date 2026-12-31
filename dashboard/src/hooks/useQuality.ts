import { queryOptions, useQuery } from "@tanstack/react-query"

import { every, retryRead, retryUnlessMissing } from "@/lib/api"
import { askQualityOverview, askQualityRun } from "@/lib/quality"
import { useSignedIn } from "@/lib/session"

export const QUALITY_REFETCH_MS = 60_000

/** After a read that was cut off: the database is busy, and the page asks again by itself, later. */
const AFTER_CUT_OFF_MS = 5 * 60_000

/** Every quality query: what a finished run of the checks invalidates. */
export const QUALITY_KEY = ["dashboard", "quality"] as const

export function qualityOverviewQuery(limit: number) {
  return queryOptions({
    queryKey: [...QUALITY_KEY, "overview", limit] as const,
    queryFn: () => askQualityOverview(limit),
    refetchInterval: every(QUALITY_REFETCH_MS, AFTER_CUT_OFF_MS),
    // A new limit is a new key; the window on screen stays while it loads.
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

export function qualityRunQuery(runId: string) {
  return queryOptions({
    queryKey: [...QUALITY_KEY, "run", runId] as const,
    queryFn: () => askQualityRun(runId),
    // A run never changes, but it may gain a newer neighbour.
    refetchInterval: every(QUALITY_REFETCH_MS, AFTER_CUT_OFF_MS),
    retry: retryUnlessMissing,
  })
}

/** Every check's definition and its result in the newest runs. */
export function useQualityOverview(limit: number) {
  const signedIn = useSignedIn()
  return useQuery({ ...qualityOverviewQuery(limit), enabled: signedIn })
}

/** One run: how every check went. Nothing is asked for while there is none to ask about. */
export function useQualityRun(runId: string | undefined) {
  const signedIn = useSignedIn()
  return useQuery({ ...qualityRunQuery(runId ?? ""), enabled: signedIn && runId !== undefined })
}
