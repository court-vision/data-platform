import { Link } from "react-router"

import { Head, Notice, Page, RefreshNote, Sep, SheetSkeleton } from "@/components/blocks"
import { LinesView } from "@/components/lines/LinesView"
import { Findings } from "@/components/ModelBlocks"
import { RepriceButton } from "@/components/RepriceButton"
import { usePageContext } from "@/components/shell/pageContext"
import { useLineSeason } from "@/hooks/useLines"
import { MODEL_REFETCH_MS } from "@/hooks/useModel"
import { useNow } from "@/hooks/useNow"
import { ApiError } from "@/lib/api"
import s from "@/components/sheet.module.css"

/** What the pricing model projected each morning against what happened that night, in one view (`LinesView`). */
export function Model() {
  usePageContext("Model")
  const query = useLineSeason()
  const { data, error } = query
  const now = useNow()
  const none = error instanceof ApiError && error.status === 404

  return (
    <Page>
      <Head
        title="Model"
        sub="What the pricing model projected each morning, against what happened that night. Pick a stat, a night or a player: the rest follows."
        meta={
          <>
            <Link to="/model/chance" className={s.textLink}>
              Chance to play
            </Link>
            <Sep />
            <Link to="/model/ideas" className={s.textLink}>
              Ideas and how they scored
            </Link>
            <Sep />
            <Link to="/model/versions" className={s.textLink}>
              Refits
            </Link>
          </>
        }
        actions={
          <>
            <RepriceButton />
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={MODEL_REFETCH_MS} />
          </>
        }
      />

      {error && !none && (
        <Notice>
          Could not load the nights: {error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}
      {none && <p className={s.empty}>No night has been scored yet. The next morning run scores every night the season has stored lines for.</p>}

      {data ? (
        <>
          <Findings findings={data.findings} days={data.finding_days} />
          <LinesView season={data} />
        </>
      ) : (
        !error && <SheetSkeleton label="Loading the nights" />
      )}
    </Page>
  )
}
