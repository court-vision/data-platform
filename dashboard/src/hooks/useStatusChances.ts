import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, retryRead, type Schemas } from "@/lib/api"
import { STATUS_CHANCE_DAYS } from "@/lib/statusChances"
import { useSignedIn } from "@/lib/session"

/** A night's lines move it; nothing within the hour does. */
export const STATUS_CHANCES_REFETCH_MS = 1_800_000

const KEY = ["dashboard", "status-chances"] as const

export function statusChancesQuery() {
  return queryOptions({
    queryKey: [...KEY, STATUS_CHANCE_DAYS] as const,
    queryFn: async () =>
      (
        await apiFetch<Schemas["StatusChancesResponse"]>(
          "/v1/dashboard/availability/status-chances?days=" + STATUS_CHANCE_DAYS,
        )
      ).data,
    refetchInterval: STATUS_CHANCES_REFETCH_MS,
    retry: retryRead,
  })
}

/** How often each injury status played, fitted and checked against the fixed table (pricing step 8a, shadow). */
export function useStatusChances() {
  const signedIn = useSignedIn()
  return useQuery({ ...statusChancesQuery(), enabled: signedIn })
}
