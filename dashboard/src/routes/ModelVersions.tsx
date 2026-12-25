import { useSearchParams } from "react-router"

import { Head, Notice, Page, RefreshNote, SheetSkeleton } from "@/components/blocks"
import { RunPipelineButton } from "@/components/RunPipelineButton"
import { usePageContext } from "@/components/shell/pageContext"
import { InForceBlock, RefitsBlock } from "@/components/VersionBlocks"
import { useDashboardStatus } from "@/hooks/useDashboardStatus"
import { MODEL_REFETCH_MS, useModelVersions, useMoveVersion } from "@/hooks/useModel"
import { useNow } from "@/hooks/useNow"

const REFIT = "model_refit"

/**
 * The pricing model's numbers fitted again. A refit is one run of a pipeline:
 * the engine fits them on every season stored and holds them to the ones in
 * force. One that passes is tried on new games and goes live by itself; Adopt
 * puts it live without the wait, and going back is here too. The open version
 * lives in the URL.
 */
export function ModelVersions() {
  usePageContext("Model refits")
  const [params, setParams] = useSearchParams()
  const query = useModelVersions()
  const move = useMoveVersion()
  const status = useDashboardStatus()
  const data = query.data
  const now = useNow()
  const open = Number(params.get("version")) || null
  const refit = status.data?.pipelines.find((pipeline) => pipeline.name === REFIT)
  const onMove = (id: number, what: "adopt" | "drop") => move.mutate({ id, move: what })

  return (
    <Page>
      <Head
        back={{ to: "/model", label: "Model" }}
        title="Refits"
        sub="The model's rules stay as they are; its 140 or so numbers are fitted again on every season stored. That happens by itself every four weeks of games, or after two when something has been off for weeks, and so does going live."
        actions={
          <>
            {refit && (
              <RunPipelineButton
                pipeline={refit}
                label="Refit"
                text="Fits every number again on every season stored and scores the result. It takes a few minutes and changes no price: one that passes goes on trial first."
              />
            )}
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={MODEL_REFETCH_MS} />
          </>
        }
      />

      {query.error && (
        <Notice>
          Could not load the refits: {query.error.message}
          {data && " Showing the last good list."}
        </Notice>
      )}

      {status.error && !refit && <Notice>Could not load the pipelines, so Refit can't be pressed: {status.error.message}</Notice>}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the refits" tiles={false} />
      ) : (
        <>
          <InForceBlock data={data} busy={move.isPending} onMove={onMove} />
          <RefitsBlock
            data={data}
            open={open}
            busy={move.isPending}
            onOpen={(id) => setParams(id ? { version: String(id) } : {}, { replace: true })}
            onMove={onMove}
          />
        </>
      )}
    </Page>
  )
}
