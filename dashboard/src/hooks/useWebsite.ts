import { queryOptions, useQuery } from "@tanstack/react-query"

import { every, retryRead } from "@/lib/api"
import type { MetricsWindow } from "@/lib/metrics"
import { useSignedIn } from "@/lib/session"
import { askWebsite } from "@/lib/website"

export const WEBSITE_REFETCH_MS = 60_000

export function websiteQuery(window: MetricsWindow) {
  return queryOptions({
    queryKey: ["dashboard", "website", window] as const,
    queryFn: () => askWebsite(window),
    refetchInterval: every(WEBSITE_REFETCH_MS),
    // The last window stays on screen while another loads
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** Who opens the website, what they open, how fast it is for them and how far they get. */
export function useWebsite(window: MetricsWindow) {
  const signedIn = useSignedIn()
  return useQuery({ ...websiteQuery(window), enabled: signedIn })
}
