import { useQuery } from "@tanstack/react-query"

import { apiFetch, retryRead, type Schemas } from "@/lib/api"
import { useSignedIn } from "@/lib/session"

export const FRESHNESS_REFETCH_MS = 60_000

/** What date each pipeline's table runs through. Its own route, its own poll. */
export function useFreshness() {
  const signedIn = useSignedIn()
  return useQuery({
    queryKey: ["dashboard", "freshness"],
    queryFn: async () => (await apiFetch<Schemas["FreshnessResponse"]>("/v1/dashboard/freshness")).data,
    enabled: signedIn,
    refetchInterval: FRESHNESS_REFETCH_MS,
    retry: retryRead,
  })
}
