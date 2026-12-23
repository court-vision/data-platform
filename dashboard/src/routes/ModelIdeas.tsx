import { useSearchParams } from "react-router"

import { Head, Notice, Page, RefreshNote, SheetSkeleton } from "@/components/blocks"
import { EarlierBlock, IdeasBlock, WaitingBlock } from "@/components/IdeaBlocks"
import { usePageContext } from "@/components/shell/pageContext"
import { MODEL_REFETCH_MS, useModelIdeas } from "@/hooks/useModel"
import { useNow } from "@/hooks/useNow"

const HOW_IT_READS =
  "How much smaller the typical miss is with the idea, on past seasons priced again: green or red when it is three times what luck moves it and holds in three seasons of four, a question mark when it is twice. The verdict is the whole scoreboard's, and allows a loss under 0.2% beside a larger gain."

/**
 * What has been tried on the pricing model. Every idea is priced over the same
 * past seasons and held to the live model on one scoreboard; the parts already
 * live are on it too, each taken away in turn. The open idea lives in the URL.
 */
export function ModelIdeas() {
  usePageContext("Model ideas")
  const [params, setParams] = useSearchParams()
  const query = useModelIdeas()
  const data = query.data
  const now = useNow()
  const open = params.get("idea")
  const onOpen = (id: string | null) => setParams(id ? { idea: id } : {}, { replace: true })

  return (
    <Page>
      <Head
        back={{ to: "/model", label: "Model" }}
        title="Ideas"
        sub="Everything tried on the pricing model, the ones that lost too. Nothing here changes a price: an idea that wins goes live only as a change of its own."
        actions={<RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={MODEL_REFETCH_MS} />}
      />

      {query.error && (
        <Notice>
          Could not load the ideas: {query.error.message}
          {data && " Showing the last good list."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the ideas" tiles={false} />
      ) : (
        <>
          <IdeasBlock title="New ideas" text={HOW_IT_READS} kind="new" ideas={data.ideas} open={open} onOpen={onOpen} />
          <IdeasBlock
            title="What is live now"
            text="Each part of the model taken away in turn. The numbers are what the model gains by having it."
            kind="live"
            ideas={data.ideas}
            open={open}
            onOpen={onOpen}
          />
          <WaitingBlock ideas={data.ideas} />
          <EarlierBlock earlier={data.earlier} />
        </>
      )}
    </Page>
  )
}
