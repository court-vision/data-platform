import { useMutation, useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"

import { refreshAfterRun } from "@/hooks/useTriggerPipeline"
import { apiFetch, type Schemas } from "@/lib/api"

/**
 * Have a past night (YYYY-MM-DD) run again. It is answered as soon as the durable flows have it: how its pipelines go
 * shows in their rows, like any other run.
 */
export function useRunNight() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (night: string) => apiFetch<Schemas["PipelineResponse"]>(`/v1/dashboard/nights/${night}/run`, { method: "POST" }),
    onSuccess: (response) => toast.success("Started", { description: response.message }),
    onError: (error) => toast.error("The night wasn't started", { description: error.message }),
    onSettled: () => refreshAfterRun(queryClient),
  })
}
