import { Link, useSearchParams } from "react-router"

import { AnatomyBar, AnatomyKey } from "@/components/Anatomy"
import { Block, Choice, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton, SortHead, Tiles, type Tone } from "@/components/blocks"
import { QuestionBlocks } from "@/components/QuestionBlocks"
import { usePageContext } from "@/components/shell/pageContext"
import { useNow } from "@/hooks/useNow"
import { LATENCY_REFETCH_MS, useLatency, useQuestions } from "@/hooks/useLatency"
import { useViewParams } from "@/hooks/useViewParams"
import {
  DEFAULT_SERVICE,
  defaultDirection,
  drawnParts,
  externalShare,
  formatMs,
  formatShare,
  formatTotal,
  groupsUsed,
  hasSplit,
  parseDirection,
  parseSort,
  parseWindow,
  routeHref,
  routeTag,
  routeTagTitle,
  sortRoutes,
  totalTime,
  WINDOWS,
  type Direction,
  type LatencyOverview,
  type LatencyStats,
  type LatencyWindow,
  type Sort,
} from "@/lib/latency"
import { formatCentral } from "@/lib/time"
import s from "@/components/sheet.module.css"
import l from "@/components/latency.module.css"

/**
 * How fast each route of a service answers, and where the backend's time goes:
 * ESPN, the NBA, Postgres, our own code. The service, the window and the order
 * (the column and its direction, set from the table's heads) live in the URL;
 * the text names the window of the data on screen, which lags the URL while
 * another loads.
 */
export function Latency() {
  usePageContext("Latency")
  const [, setParams] = useSearchParams()
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const service = params.get("service") || DEFAULT_SERVICE
  const sort = parseSort(params.get("sort"))
  const direction = parseDirection(params.get("dir"), sort)
  const query = useLatency(window, service)
  const asks = service === DEFAULT_SERVICE    // the backend alone asks the features service
  const questions = useQuestions(window, asks)
  const now = useNow()
  const data = query.data

  /** A head's click: its column, biggest first (routes A to Z); the column in use turns round. */
  function orderBy(column: Sort) {
    const nextDirection: Direction =
      column === sort ? (direction === "asc" ? "desc" : "asc") : defaultDirection(column)
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (column === "time") next.delete("sort")
        else next.set("sort", column)
        if (nextDirection === defaultDirection(column)) next.delete("dir")
        else next.set("dir", nextDirection)
        return next
      },
      { replace: true },
    )
  }

  return (
    <Page>
      <Head
        title="Latency"
        sub="Every request that a service answered, and how long it took. The backend's are split into where the time went: ESPN, Yahoo, the NBA, Claude, Postgres, our own services, waiting for a free slot, and our own code. The app map crawler's are left out there."
        meta={
          data && (
            <>
              <span>{data.service}</span>
              <Sep />
              <span>since {formatCentral(data.since)}</span>
            </>
          )
        }
        actions={
          <>
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={LATENCY_REFETCH_MS} />
            <ServiceChoice services={data?.services ?? []} service={service} onChange={(value) => update("service", value, DEFAULT_SERVICE)} />
          </>
        }
      />

      {query.error && (
        <Notice>
          Could not load the timings: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading latency" />
      ) : (
        data.available && <TotalsTiles totals={data.totals} window={data.window} />
      )}

      {/* The questions have their own query, so they show whatever the timings' state. */}
      {asks && (
        <QuestionBlocks
          data={questions.data}
          error={questions.error}
          now={now}
          right={<WindowChoice window={window} onChange={(value) => update("window", value, "24h")} />}
        />
      )}

      {/* A long window can take long, or be too much to answer: a shorter one stays a click away. The questions have the
          same choice above, for as long as nothing has failed. */}
      {!data && (query.error || !asks) && (
        <Block title="Routes" right={<WindowChoice window={window} onChange={(value) => update("window", value, "24h")} />}>
          <p className={s.empty}>{query.error ? "Nothing loaded. A shorter window may be answered." : "Loading. A shorter window is answered sooner."}</p>
        </Block>
      )}

      {data &&
        (data.available ? (
          <RoutesBlock
            data={data}
            window={window}
            sort={sort}
            direction={direction}
            onWindow={(value) => update("window", value, "24h")}
            onSort={orderBy}
          />
        ) : (
          <Block title="Routes" right={<WindowChoice window={window} onChange={(value) => update("window", value, "24h")} />}>
            <p className={s.empty}>No request timings yet. They start once the backend has made the metrics tables.</p>
          </Block>
        ))}
    </Page>
  )
}

function WindowChoice({ window, onChange }: { window: LatencyWindow; onChange: (value: LatencyWindow) => void }) {
  return <Choice label="Over" options={WINDOWS} value={window} onChange={onChange} />
}

/**
 * Which service's routes are on screen. Nothing to pick while the backend alone times its requests; the way back to it
 * stays whichever services do.
 */
function ServiceChoice({ services, service, onChange }: { services: string[]; service: string; onChange: (value: string) => void }) {
  const names = [...new Set([...services, DEFAULT_SERVICE, service])]
  if (names.length < 2) return null
  return <Choice label="Service" options={names.map((name) => ({ key: name, label: name }))} value={service} onChange={onChange} />
}

/** A route's tag (AI, ESPN, NBA, SVC, DB, Other) as a chip in its anatomy colour; the hover text says what it waits on. */
export function RouteTagChip({ parts }: { parts: Record<string, number> }) {
  const tag = routeTag(parts)
  return (
    <span className={`${l.viz} ${l.tag}`} data-group={tag.group} title={routeTagTitle(parts)}>
      {tag.label}
    </span>
  )
}

export function errorTone(stats: LatencyStats): Tone | undefined {
  if (stats.requests === 0 || stats.errors === 0) return undefined
  return stats.errors / stats.requests >= 0.01 ? "down" : "warn"
}

export function StatsTiles({ stats, note }: { stats: LatencyStats; note: string }) {
  return (
    <Tiles
      tiles={[
        { label: "Requests", value: stats.requests.toLocaleString(), note },
        { label: "p50", value: formatMs(stats.p50_ms), note: `mean ${formatMs(stats.mean_ms)}` },
        { label: "p95", value: formatMs(stats.p95_ms), note: `p99 ${formatMs(stats.p99_ms)} · max ${formatMs(stats.max_ms)}` },
        {
          label: "5xx",
          value: stats.errors.toLocaleString(),
          tone: errorTone(stats),
          note: stats.requests > 0 ? `${formatShare(stats.errors / stats.requests)} of requests` : "",
        },
      ]}
    />
  )
}

function TotalsTiles({ totals, window }: { totals: LatencyStats; window: LatencyWindow }) {
  return <StatsTiles stats={totals} note={`in the last ${window}`} />
}

const SPLIT_TEXT =
  " A route's tag is what it calls: AI (Claude), ESPN, NBA, Other (Yahoo or another outside service), SVC (our own services: features, sqlmate, fantasy-writer), or DB when it only touches Postgres and Redis. The bar splits the route's average request into where its time went, as shares of it: point at it for each part's time and share, and, for ESPN, the NBA's CDN and Claude, the call's time on the wire (connecting, TLS, sending, waiting for the reply, receiving). A colour that holds several services, such as Our services, lists each one's time: a route's own page splits those on the wire too. Network (ours) is time the data spent in transit between our own pieces: the trip between the browser and the api, which the browser times and sends back, and the api's hops to Postgres, Redis and our services, taken out of their colours. Outside our code is the share of the api's own time spent waiting on ESPN, Yahoo, the NBA, Claude, Postgres, Redis, Clerk or our other services."

function RoutesBlock({
  data,
  window,
  sort,
  direction,
  onWindow,
  onSort,
}: {
  data: LatencyOverview
  window: LatencyWindow
  sort: Sort
  direction: Direction
  onWindow: (value: LatencyWindow) => void
  onSort: (column: Sort) => void
}) {
  const routes = sortRoutes(data.routes, sort, direction)
  const split = hasSplit(routes)
  const people = routes.some((route) => route.people > 0)
  const head = (column: Sort, label: string, num = true, title?: string) => (
    <SortHead
      column={column}
      label={label}
      sort={sort}
      direction={direction}
      firstDirection={defaultDirection(column)}
      onSort={onSort}
      num={num}
      title={title}
    />
  )
  return (
    <Block
      title="Routes"
      count={routes.length}
      right={<WindowChoice window={window} onChange={onWindow} />}
      text={`Press a column's head to order by it, and again to turn it round. Total time is every request's time added up: what the route cost the service over the window.${split ? SPLIT_TEXT : ""}`}
    >
      {split && (
        <div className={l.controls}>
          <AnatomyKey groups={groupsUsed(routes.map((route) => drawnParts(route.parts, route.wire, route.browser)))} />
        </div>
      )}
      {routes.length === 0 ? (
        <p className={s.empty}>No requests in the last {data.window}.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: split ? "70rem" : "48rem" }}>
            <thead>
              <tr>
                {split && head("tag", "Tag", false, "What the route calls: AI, then ESPN, then NBA, then Other, then SVC (our services); DB when it only touches Postgres and Redis")}
                {head("route", "Route", false)}
                {head("requests", "Requests")}
                {people && head("people", "People", true, "How many different people asked, guests included")}
                {head("time", "Total time", true, "Every request's time added up: requests × the average request")}
                {head("p50", "p50")}
                {head("p95", "p95")}
                {head("p99", "p99")}
                {head("errors", "5xx")}
                {split && <th scope="col">Where the time goes</th>}
                {split && head("outside", "Outside our code")}
              </tr>
            </thead>
            <tbody>
              {routes.map((route) => (
                <tr key={`${route.method} ${route.route}`}>
                  {split && (
                    <td className={l.tagCell}>
                      <RouteTagChip parts={route.parts} />
                    </td>
                  )}
                  <th scope="row" className={l.routeCell}>
                    <span className={l.routeName}>
                      <span className={l.method}>{route.method}</span>
                      <Link to={routeHref(route, window, data.service)} className={`${s.nameLink} ${l.path}`}>
                        {route.route}
                      </Link>
                    </span>
                  </th>
                  <td className={s.num}>{route.requests.toLocaleString()}</td>
                  {people && <td className={s.num}>{route.people > 0 ? route.people.toLocaleString() : "—"}</td>}
                  <td className={s.num}>{formatTotal(totalTime(route))}</td>
                  <td className={s.num}>{formatMs(route.p50_ms)}</td>
                  <td className={s.num}>{formatMs(route.p95_ms)}</td>
                  <td className={s.num}>{formatMs(route.p99_ms)}</td>
                  <td className={`${s.num} ${route.errors > 0 ? l.bad : ""}`}>{route.errors > 0 ? route.errors.toLocaleString() : "—"}</td>
                  {split && (
                    <td className={l.anatomyCell}>
                      <AnatomyBar
                        parts={drawnParts(route.parts, route.wire, route.browser)}
                        network={route.network}
                        label="Average request"
                      />
                    </td>
                  )}
                  {split && <td className={s.num}>{formatShare(externalShare(route.parts))}</td>}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}
