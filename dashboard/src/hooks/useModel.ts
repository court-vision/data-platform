import { queryOptions, useQuery } from "@tanstack/react-query"

import { apiFetch, type Schemas } from "@/lib/api"
import type { Ahead, Window } from "@/lib/model"
import { useToken } from "@/lib/token"

/** Scored once a morning; nothing within the hour moves it. */
export const MODEL_REFETCH_MS = 1_800_000

const KEY = ["dashboard", "model"] as const

const giveUpOn = (error: unknown, failures: number) =>
  !(error instanceof Error && "unauthorized" in error && error.unauthorized) && failures < 2

export function modelScorecardPath(days: Window, ahead: Ahead): string {
  return `/v1/dashboard/model?${days === "season" ? "" : `days=${days}&`}ahead=${ahead}`
}

export function modelScorecardQuery(days: Window, ahead: Ahead) {
  return queryOptions({
    queryKey: [...KEY, "scorecard", days, ahead] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelScorecardResponse"]>(modelScorecardPath(days, ahead))).data,
    refetchInterval: MODEL_REFETCH_MS,
    // Another window's numbers stay on screen while these load.
    placeholderData: (previous) => previous,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** How the pricing model's lines did over a stretch of nights. */
export function useModelScorecard(days: Window, ahead: Ahead) {
  const token = useToken()
  return useQuery({ ...modelScorecardQuery(days, ahead), enabled: token !== null })
}

export function modelNightQuery(night: string) {
  return queryOptions({
    queryKey: [...KEY, "night", night] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelNightResponse"]>(`/v1/dashboard/model/nights/${night}`)).data,
    // With the scorecard: a morning's run scores a night again, and gives the newest one a later neighbour.
    refetchInterval: MODEL_REFETCH_MS,
    placeholderData: (previous) => previous,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** One night, player by player. Nothing is asked until there is a night to ask about. */
export function useModelNight(night: string | null) {
  const token = useToken()
  return useQuery({ ...modelNightQuery(night ?? ""), enabled: token !== null && night !== null })
}

export function modelIdeasQuery() {
  return queryOptions({
    queryKey: [...KEY, "ideas"] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelIdeasResponse"]>("/v1/dashboard/model/ideas")).data,
    // The engine's build carries the list: it changes with a deploy.
    refetchInterval: MODEL_REFETCH_MS,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** Every idea for the model, and how each did on past seasons. */
export function useModelIdeas() {
  const token = useToken()
  return useQuery({ ...modelIdeasQuery(), enabled: token !== null })
}
