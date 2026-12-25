import { Link, useSearchParams } from "react-router"

import { Block, Choice, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton } from "@/components/blocks"
import { ChanceBlock, FindingsBlock, GroupsBlock, ModelTiles, NightBlock, NightsBlock, StatsBlock } from "@/components/ModelBlocks"
import { RepriceButton } from "@/components/RepriceButton"
import { usePageContext } from "@/components/shell/pageContext"
import { MODEL_REFETCH_MS, useModelNight, useModelScorecard } from "@/hooks/useModel"
import { useNow } from "@/hooks/useNow"
import { AHEADS, parseAhead, parseNight, parseNightOrder, parseWindow, WINDOWS, type Ahead, type Window } from "@/lib/model"
import { formatCentral, formatDay } from "@/lib/time"
import s from "@/components/sheet.module.css"

/**
 * How the pricing model did against what happened: every morning's stored
 * lines, scored once the night's box scores are in. What has been wrong for
 * weeks comes first, then the misses over the window, the chance to play, who
 * and what it misses on, and one night player by player. The window, how old
 * the lines were, the night and how its players are searched and ordered
 * live in the URL.
 */
export function Model() {
  usePageContext("Model")
  const [params, setParams] = useSearchParams()
  const days = parseWindow(params.get("days"))
  const ahead = parseAhead(params.get("ahead"))
  const query = useModelScorecard(days, ahead)
  const data = query.data
  const picked = parseNight(params.get("night")) ?? data?.by_night.at(-1)?.game_date ?? null
  const night = useModelNight(picked)
  const now = useNow()

  function update(name: string, value: string, fallback: string | null) {
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (value === fallback) next.delete(name)
        else next.set(name, value)
        return next
      },
      { replace: true },
    )
  }

  const choices = (
    <>
      <Choice label="Over" options={WINDOWS} value={days} onChange={(value: Window) => update("days", value, "28")} />
      <Choice label="Lines' age" options={AHEADS} value={ahead} onChange={(value: Ahead) => update("ahead", value, "0")} />
    </>
  )
  const openNight = (value: string) => update("night", value, null)

  return (
    <Page>
      <Head
        title="Model"
        sub="How far off the pricing model was: each morning's lines and chances to play against what happened, scored once the night's box scores are in. Points are Court Vision's standard fantasy points."
        meta={
          <>
            {data?.available && (
              <>
                <span>
                  {data.played.toLocaleString()} lines over {data.nights} {data.nights === 1 ? "night" : "nights"}
                </span>
                <Sep />
                <span>
                  {formatDay(data.since)} to {formatDay(data.until)}
                </span>
                <Sep />
                <span>scored {formatCentral(data.scored_at)}</span>
                <Sep />
              </>
            )}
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

      {query.error && (
        <Notice>
          Could not load the scores: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the scores" />
      ) : (
        <>
          {(data.available || data.findings.length > 0) && <FindingsBlock data={data} />}
          <Block title="The misses" right={choices} note={AHEADS.find((option) => option.key === String(data.days_ahead))?.lines}>
            {!data.available && (
              <p className={s.empty}>
                {data.days_ahead === 0
                  ? "No night has been scored yet. The next morning run scores every night the season has stored lines for."
                  : `No night yet has lines stored ${data.days_ahead} days before it.`}
              </p>
            )}
          </Block>
          {data.available && (
            <>
              <ModelTiles data={data} />
              <NightsBlock data={data} open={picked} onOpen={openNight} />
              <ChanceBlock data={data} />
              <GroupsBlock data={data} />
              <StatsBlock data={data} />
            </>
          )}
          {picked && (
            <NightBlock
              data={night.data}
              error={night.error}
              stale={night.isPlaceholderData}
              search={params.get("q") ?? ""}
              order={parseNightOrder(params.get("order"))}
              onOpen={openNight}
              onSearch={(value) => update("q", value, "")}
              onOrder={(value) => update("order", value, "miss")}
            />
          )}
        </>
      )}
    </Page>
  )
}
