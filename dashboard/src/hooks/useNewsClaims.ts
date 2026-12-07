import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, type Schemas } from "@/lib/api"
import type { Days } from "@/lib/availability"
import { useToken } from "@/lib/token"

/** The news feed ticks every 5 minutes, and the reader runs after it. */
export const NEWS_CLAIMS_REFETCH_MS = 300_000

const KEY = ["dashboard", "news-claims"] as const

const giveUpOn = (error: unknown, failures: number) =>
  !(error instanceof Error && "unauthorized" in error && error.unauthorized) && failures < 2

export function newsClaimsQuery(days: Days) {
  return queryOptions({
    queryKey: [...KEY, days] as const,
    queryFn: async () =>
      (await apiFetch<Schemas["NewsClaimsResponse"]>("/v1/dashboard/availability/news-claims?days=" + days)).data,
    refetchInterval: NEWS_CLAIMS_REFETCH_MS,
    // Another window's scorecard stays on screen while this one loads; the block says whose it is (its `days`).
    placeholderData: (previous) => previous,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** The shadow news reader's answers about the last `days` game dates, graded. */
export function useNewsClaims(days: Days) {
  const token = useToken()
  return useQuery({ ...newsClaimsQuery(days), enabled: token !== null })
}
