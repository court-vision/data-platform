import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, retryRead, type Schemas } from "@/lib/api"
import type { LatencyWindow } from "@/lib/latency"
import { useToken } from "@/lib/token"

/** A minute is fresh enough for a page read by eye. A week or a month takes seconds to add up, and changes less. */
export function latencyRefetchMs(window: LatencyWindow): number {
  return window === "1h" || window === "24h" ? 60_000 : 5 * 60_000
}

const KEY = ["dashboard", "latency"] as const
const BASE = "/v1/dashboard/latency"

export function latencyQuery(window: LatencyWindow, service: string) {
  return queryOptions({
    queryKey: [...KEY, "routes", service, window] as const,
    queryFn: async () => (await apiFetch<Schemas["LatencyResponse"]>(`${BASE}?${new URLSearchParams({ window, service }).toString()}`)).data,
    refetchInterval: latencyRefetchMs(window),
    // What was on screen stays while another window or service loads, so the
    // buttons (and the focus on them) do not drop out under a skeleton.
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** Every route of a service over the window, the costliest first. */
export function useLatency(window: LatencyWindow, service: string) {
  const token = useToken()
  return useQuery({ ...latencyQuery(window, service), enabled: token !== null })
}

export function routeLatencyQuery(method: string, route: string, window: LatencyWindow, service: string) {
  return queryOptions({
    queryKey: [...KEY, "route", service, method, route, window] as const,
    queryFn: async () => {
      const params = new URLSearchParams({ method, route, window, service })
      return (await apiFetch<Schemas["RouteLatencyResponse"]>(`${BASE}/route?${params.toString()}`)).data
    },
    refetchInterval: latencyRefetchMs(window),
    // Only the same route's other window stands in while a window loads.
    placeholderData: (previous, previousQuery) =>
      previousQuery && [service, method, route].every((part, i) => previousQuery.queryKey[3 + i] === part) ? previous : undefined,
    retry: retryRead,
  })
}

/** One route: its times over the window and its slowest requests. */
export function useRouteLatency(method: string, route: string, window: LatencyWindow, service: string) {
  const token = useToken()
  return useQuery({ ...routeLatencyQuery(method, route, window, service), enabled: token !== null && route !== "" })
}

export function questionsQuery(window: LatencyWindow) {
  return queryOptions({
    queryKey: [...KEY, "questions", window] as const,
    queryFn: async () => (await apiFetch<Schemas["QuestionsResponse"]>(`${BASE}/questions?window=${window}`)).data,
    refetchInterval: latencyRefetchMs(window),
    placeholderData: (previous) => previous,
    retry: retryRead,
  })
}

/** What the backend asked the features service over the window. */
export function useQuestions(window: LatencyWindow, wanted: boolean) {
  const token = useToken()
  return useQuery({ ...questionsQuery(window), enabled: token !== null && wanted })
}
