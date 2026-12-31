import { queryOptions, useQuery } from "@tanstack/react-query"

import { every, retryRead } from "@/lib/api"
import { askPipelineRuns, askStandings } from "@/lib/runs"
import { useSignedIn } from "@/lib/session"

export const RUNS_REFETCH_MS = 30_000

/** After a read that was cut off: the database is busy, and the page asks again by itself, later. */
const AFTER_CUT_OFF_MS = 5 * 60_000

/** Every pipeline's runs, at any limit, and how each stands: what a finished run invalidates. */
export const RUNS_KEY = ["dashboard", "runs"] as const

export function pipelineRunsQuery(name: string, limit: number) {
  return queryOptions({
    queryKey: [...RUNS_KEY, name, limit] as const,
    queryFn: () => askPipelineRuns(name, limit),
    refetchInterval: every(RUNS_REFETCH_MS, AFTER_CUT_OFF_MS),
    // Changing the limit is a new key. The window already on screen stays
    // there while the next one loads: a skeleton would take the limit buttons,
    // and the keyboard focus on them, away with it. Another pipeline's runs
    // are never a stand-in.
    placeholderData: (previous, previousQuery) => (previousQuery?.queryKey[2] === name ? previous : undefined),
    retry: retryRead,
  })
}

/** One pipeline's newest runs. */
export function usePipelineRuns(name: string, limit: number) {
  const signedIn = useSignedIn()
  return useQuery({ ...pipelineRunsQuery(name, limit), enabled: signedIn })
}

export const standingsQuery = queryOptions({
  queryKey: [...RUNS_KEY, "standings"] as const,
  queryFn: askStandings,
  refetchInterval: every(RUNS_REFETCH_MS, AFTER_CUT_OFF_MS),
  retry: retryRead,
})

/** How every pipeline stands: its newest run, when it last went well, and how often it failed since. */
export function useStandings() {
  const signedIn = useSignedIn()
  return useQuery({ ...standingsQuery, enabled: signedIn })
}
