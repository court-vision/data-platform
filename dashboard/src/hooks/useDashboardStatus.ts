import { useQuery } from "@tanstack/react-query"

import { apiFetch, retryRead, type Schemas } from "@/lib/api"
import { useSignedIn } from "@/lib/session"

export const STATUS_REFETCH_MS = 30_000

export type DashboardStatus = Schemas["DashboardStatusData"]

/** Every pipeline as registered and whether it runs right now, and the jobs in the background. How they went: useStandings. */
export function useDashboardStatus() {
  const signedIn = useSignedIn()
  return useQuery({
    queryKey: ["dashboard", "status"],
    queryFn: async () =>
      (await apiFetch<Schemas["DashboardStatusResponse"]>("/v1/dashboard/status")).data,
    enabled: signedIn,
    refetchInterval: STATUS_REFETCH_MS,
    // A failed poll keeps the last good payload on screen (the page shows a banner)
    retry: retryRead,
  })
}
