import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, every, retryRead, type Schemas } from "@/lib/api"
import type { HardwareWindow } from "@/lib/hardware"
import type { MetricsWindow, OutcomeChoice } from "@/lib/metrics"
import { useSignedIn } from "@/lib/session"

/** A service sends what it measured a few seconds after it happened; a failure at once. */
export const METRICS_REFETCH_MS = 60_000

/** The overview never reads much, so when the server cuts it off the database is busy: it comes back by itself, later. */
const AFTER_CUT_OFF_MS = 5 * 60_000

const KEY = ["dashboard", "metrics"] as const
const BASE = "/v1/dashboard/metrics"

export function metricsQuery(window: MetricsWindow) {
  return queryOptions({
    queryKey: [...KEY, window] as const,
    queryFn: async () => (await apiFetch<Schemas["MetricsResponse"]>(`${BASE}?window=${window}`)).data,
    refetchInterval: every(METRICS_REFETCH_MS, AFTER_CUT_OFF_MS),
    // The last window stays on screen while another loads
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** Everything that is measured, and the alerts that were open in the window. */
export function useMetrics(window: MetricsWindow) {
  const signedIn = useSignedIn()
  return useQuery({ ...metricsQuery(window), enabled: signedIn })
}

/** The map of the services is watched, not read once: what a service sends is there within seconds. */
export const NOW_REFETCH_MS = 15_000

export const metricsNowQuery = queryOptions({
  queryKey: [...KEY, "now"] as const,
  queryFn: async () => (await apiFetch<Schemas["MetricsNowResponse"]>(`${BASE}/now`)).data,
  refetchInterval: every(NOW_REFETCH_MS, AFTER_CUT_OFF_MS),
  retry: retryRead,
})

/** The last 24 hours of every service: whether it is up, what it measured, and the open alerts. */
export function useMetricsNow() {
  const signedIn = useSignedIn()
  return useQuery({ ...metricsNowQuery, enabled: signedIn })
}

export function hardwareQuery(window: HardwareWindow) {
  return queryOptions({
    queryKey: [...KEY, "hardware", window] as const,
    queryFn: async () => (await apiFetch<Schemas["HardwareResponse"]>(`${BASE}/hardware?window=${window}`)).data,
    refetchInterval: every(METRICS_REFETCH_MS, AFTER_CUT_OFF_MS),
    // The last window stays on screen while another loads
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** The memory and processor of all services together, over the window. */
export function useHardware(window: HardwareWindow) {
  const signedIn = useSignedIn()
  return useQuery({ ...hardwareQuery(window), enabled: signedIn })
}

export function metricQuery(service: string, name: string, window: MetricsWindow, outcome: OutcomeChoice) {
  return queryOptions({
    queryKey: [...KEY, "one", service, name, window, outcome] as const,
    queryFn: async () => {
      const params = new URLSearchParams({ service, name, window })
      if (outcome !== "all") params.set("outcome", outcome)
      return (await apiFetch<Schemas["MetricResponse"]>(`${BASE}/one?${params.toString()}`)).data
    },
    refetchInterval: every(METRICS_REFETCH_MS),
    // Only the same metric's other window or filter stands in while one loads
    placeholderData: (previous, before) => (before?.queryKey[3] === service && before?.queryKey[4] === name ? previous : undefined),
    retry: retryRead,
  })
}

/** One metric: by day and by subject, why it went wrong, and its latest points. */
export function useMetric(service: string, name: string, window: MetricsWindow, outcome: OutcomeChoice) {
  const signedIn = useSignedIn()
  return useQuery({ ...metricQuery(service, name, window, outcome), enabled: signedIn })
}
