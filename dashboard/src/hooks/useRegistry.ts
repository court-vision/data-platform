import { queryOptions, useQuery } from "@tanstack/react-query"
import { useMemo } from "react"

import { buildPage } from "@/lib/messages"
import { loadRegistry } from "@/lib/registry"

/** GitHub keeps a file's last answer for five minutes, so asking sooner would find the same one. */
const FRESH_MS = 300_000

/** The registry changes when a contract is merged: read on opening the page, or with R. Never on a timer. */
export const registryQuery = queryOptions({
  queryKey: ["registry"] as const,
  queryFn: loadRegistry,
  staleTime: FRESH_MS,
  refetchOnWindowFocus: false,
  retry: 1,
})

/** Every contract, who sends what in it, and who reads it. */
export function useRegistry() {
  const query = useQuery(registryQuery)
  const page = useMemo(() => query.data && buildPage(query.data), [query.data])
  return { ...query, page }
}
