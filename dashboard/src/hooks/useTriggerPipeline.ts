import { useMutation, useQueryClient, type QueryClient } from "@tanstack/react-query"
import { toast } from "sonner"

import { MODEL_KEY } from "@/hooks/useModel"
import { RUNS_KEY } from "@/hooks/usePipelineRuns"
import { apiFetch, type Schemas } from "@/lib/api"
import { runUrl, type Runnable } from "@/lib/pipelines"

interface TriggerArgs {
  pipeline: Runnable
  /** YYYY-MM-DD backfill date; only for pipelines whose route accepts one. */
  date?: string
}

/**
 * Refetch what a run changes: which pipelines are running, how they went (the
 * Data page's rows and the pipeline's own page, which holds a Run button too and
 * would otherwise show the state from before the run until its next poll), and
 * the model's pages, whose scores and refits are what two of the pipelines make.
 */
export function refreshAfterRun(queryClient: QueryClient) {
  return Promise.all([
    queryClient.invalidateQueries({ queryKey: ["dashboard", "status"] }),
    queryClient.invalidateQueries({ queryKey: RUNS_KEY }),
    queryClient.invalidateQueries({ queryKey: MODEL_KEY }),
  ])
}

/** Run the pipeline, with `?date=` / `?force=true` as `runUrl` adds them. */
export function triggerPipeline({ pipeline, date }: TriggerArgs) {
  return apiFetch<Schemas["PipelineResponse"]>(runUrl(pipeline, date), { method: "POST" })
}

/**
 * Run one pipeline. A run is synchronous — the request returns
 * when the pipeline has finished — so `isPending` is "running", and the toast
 * reports the outcome rather than the start. One instance per row, so rows
 * run independently.
 */
export function useTriggerPipeline() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: triggerPipeline,
    onSuccess: (response, { pipeline, date }) => {
      const label = date ? `${pipeline.display_name} for ${date}` : pipeline.display_name
      if (response.status === "success") toast.success(label, { description: response.message })
      else toast.warning(label, { description: response.message })
    },
    onError: (error, { pipeline }) => {
      toast.error(`${pipeline.display_name} failed`, { description: error.message })
    },
    onSettled: () => refreshAfterRun(queryClient),
  })
}
