import { queryOptions, useQuery } from "@tanstack/react-query"

import { MODEL_KEY, MODEL_REFETCH_MS } from "@/hooks/useModel"
import { apiFetch, retryUnlessMissing, type Schemas } from "@/lib/api"
import { useToken } from "@/lib/token"

const lines = [...MODEL_KEY, "lines"] as const

export function lineSeasonQuery() {
  return queryOptions({
    queryKey: [...lines, "season"] as const,
    queryFn: async () => (await apiFetch<Schemas["LineSeasonResponse"]>("/v1/dashboard/model/lines")).data,
    refetchInterval: MODEL_REFETCH_MS,
    retry: retryUnlessMissing,
  })
}

/** Every night of the season added up, stat by stat, with the steps of the projections. */
export function useLineSeason() {
  const token = useToken()
  return useQuery({ ...lineSeasonQuery(), enabled: token !== null })
}

export function lineNightQuery(night: string) {
  return queryOptions({
    queryKey: [...lines, "night", night] as const,
    queryFn: async () => (await apiFetch<Schemas["LineNightResponse"]>(`/v1/dashboard/model/lines/nights/${night}`)).data,
    refetchInterval: MODEL_REFETCH_MS,
    placeholderData: (previous) => previous,
    retry: retryUnlessMissing,
  })
}

/** One night's players. */
export function useLineNight(night: string | null) {
  const token = useToken()
  return useQuery({ ...lineNightQuery(night ?? ""), enabled: token !== null && night !== null })
}

export function linePlayerQuery(player: number) {
  return queryOptions({
    queryKey: [...lines, "player", player] as const,
    queryFn: async () => (await apiFetch<Schemas["LinePlayerResponse"]>(`/v1/dashboard/model/lines/players/${player}`)).data,
    refetchInterval: MODEL_REFETCH_MS,
    retry: retryUnlessMissing,
  })
}

/** One player's nights. */
export function useLinePlayer(player: number | null) {
  const token = useToken()
  return useQuery({ ...linePlayerQuery(player ?? 0), enabled: token !== null && player !== null })
}
