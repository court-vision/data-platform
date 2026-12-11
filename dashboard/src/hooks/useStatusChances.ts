import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, type Schemas } from "@/lib/api"
import { STATUS_CHANCE_DAYS } from "@/lib/statusChances"
import { useToken } from "@/lib/token"

/** A night's lines move it; nothing within the hour does. */
export const STATUS_CHANCES_REFETCH_MS = 1_800_000

const KEY = ["dashboard", "status-chances"] as const

const giveUpOn = (error: unknown, failures: number) =>
  !(error instanceof Error && "unauthorized" in error && error.unauthorized) && failures < 2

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
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** How often each injury status played, fitted and checked against the fixed table (pricing step 8a, shadow). */
export function useStatusChances() {
  const token = useToken()
  return useQuery({ ...statusChancesQuery(), enabled: token !== null })
}
