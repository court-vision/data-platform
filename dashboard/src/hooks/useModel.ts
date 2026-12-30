import { mutationOptions, queryOptions, useMutation, useQuery, useQueryClient, type QueryClient } from "@tanstack/react-query"
import { toast } from "sonner"

import { apiFetch, type Schemas } from "@/lib/api"
import type { Ahead, Window } from "@/lib/model"
import { useSignedIn } from "@/lib/session"

/** Scored once a morning; nothing within the hour moves it. */
export const MODEL_REFETCH_MS = 1_800_000

export const MODEL_KEY = ["dashboard", "model"] as const

const giveUpOn = (error: unknown, failures: number) =>
  !(error instanceof Error && "unauthorized" in error && error.unauthorized) && failures < 2

export function modelScorecardPath(days: Window, ahead: Ahead): string {
  return `/v1/dashboard/model?${days === "season" ? "" : `days=${days}&`}ahead=${ahead}`
}

export function modelScorecardQuery(days: Window, ahead: Ahead) {
  return queryOptions({
    queryKey: [...MODEL_KEY, "scorecard", days, ahead] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelScorecardResponse"]>(modelScorecardPath(days, ahead))).data,
    refetchInterval: MODEL_REFETCH_MS,
    // Another window's numbers stay on screen while these load.
    placeholderData: (previous) => previous,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** How the pricing model's lines did over a stretch of nights. */
export function useModelScorecard(days: Window, ahead: Ahead) {
  const signedIn = useSignedIn()
  return useQuery({ ...modelScorecardQuery(days, ahead), enabled: signedIn })
}

export function modelNightQuery(night: string) {
  return queryOptions({
    queryKey: [...MODEL_KEY, "night", night] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelNightResponse"]>(`/v1/dashboard/model/nights/${night}`)).data,
    // With the scorecard: a morning's run scores a night again, and gives the newest one a later neighbour.
    refetchInterval: MODEL_REFETCH_MS,
    placeholderData: (previous) => previous,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** One night, player by player. Nothing is asked until there is a night to ask about. */
export function useModelNight(night: string | null) {
  const signedIn = useSignedIn()
  return useQuery({ ...modelNightQuery(night ?? ""), enabled: signedIn && night !== null })
}

export function modelStatusChancesQuery() {
  return queryOptions({
    queryKey: [...MODEL_KEY, "status-chances"] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelStatusChancesResponse"]>("/v1/dashboard/model/status-chances")).data,
    refetchInterval: MODEL_REFETCH_MS,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** The chance to play that prices use for each injury status. */
export function useModelStatusChances() {
  const signedIn = useSignedIn()
  return useQuery({ ...modelStatusChancesQuery(), enabled: signedIn })
}

export function modelIdeasQuery() {
  return queryOptions({
    queryKey: [...MODEL_KEY, "ideas"] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelIdeasResponse"]>("/v1/dashboard/model/ideas")).data,
    // The engine's build carries the list: it changes with a deploy.
    refetchInterval: MODEL_REFETCH_MS,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** Every idea for the model, and how each did on past seasons. */
export function useModelIdeas() {
  const signedIn = useSignedIn()
  return useQuery({ ...modelIdeasQuery(), enabled: signedIn })
}

export function modelVersionsQuery() {
  return queryOptions({
    queryKey: [...MODEL_KEY, "versions"] as const,
    queryFn: async () => (await apiFetch<Schemas["ModelVersionsResponse"]>("/v1/dashboard/model/versions")).data,
    refetchInterval: MODEL_REFETCH_MS,
    retry: (failures, error) => giveUpOn(error, failures),
  })
}

/** The model's numbers fitted again: every refit stored, and which one the engine prices from. */
export function useModelVersions() {
  const signedIn = useSignedIn()
  return useQuery({ ...modelVersionsQuery(), enabled: signedIn })
}

export type VersionMove = "adopt" | "drop"

export function versionMovePath(id: number, move: VersionMove): string {
  return `/v1/dashboard/model/versions/${id}/${move}`
}

/** Put a version in force, or go back from it. The answer is the list as it stands after, and the engine
 * has been told by then. */
export function moveVersionOptions(queryClient: QueryClient) {
  const { queryKey } = modelVersionsQuery()
  return mutationOptions({
    mutationFn: ({ id, move }: { id: number; move: VersionMove }) =>
      apiFetch<Schemas["ModelVersionsResponse"]>(versionMovePath(id, move), { method: "POST" }),
    onSuccess: async (response, { id, move }) => {
      // A read that set out before this press would land after it, with the list as it was
      await queryClient.cancelQueries({ queryKey })
      queryClient.setQueryData(queryKey, response.data)
      toast.success(move === "adopt" ? `Version ${id} is in force` : `Went back from version ${id}`, { description: response.message })
    },
    onError: (error, { id }) => {
      // Someone else's press may have come first, or only the answer was lost: show how it stands now
      toast.error(`Could not confirm the change to version ${id}`, { description: error.message })
      return queryClient.invalidateQueries({ queryKey })
    },
  })
}

export function useMoveVersion() {
  return useMutation(moveVersionOptions(useQueryClient()))
}
