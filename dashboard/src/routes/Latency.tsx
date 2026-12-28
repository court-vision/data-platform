import { useState, type ReactNode } from "react"
import { Link, useSearchParams } from "react-router"

import { AnatomyBar, AnatomyKey } from "@/components/Anatomy"
import { Block, Choice, Head, Notice, Page, Pop, RefreshNote, Sep, SheetSkeleton, SortHead, Tiles, type Tone } from "@/components/blocks"
import { QuestionBlocks } from "@/components/QuestionBlocks"
import { usePageContext } from "@/components/shell/pageContext"
import { useNow } from "@/hooks/useNow"
import { latencyRefetchMs, useLatency, useQuestions } from "@/hooks/useLatency"
import { useViewParams } from "@/hooks/useViewParams"
import {
  ALL,
  BACKEND,
  defaultDirection,
  drawnParts,
  externalShare,
  formatMs,
  formatShare,
  formatTotal,
  groupsUsed,
  hasSplit,
  latencyHref,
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
  type ServiceLatency,
  type Sort,
} from "@/lib/latency"
import { metricHref } from "@/lib/metrics"
import { homeOf, labelOf } from "@/lib/services"
import { formatCentral } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "@/components/sheet.module.css"
import l from "@/components/latency.module.css"

/**
 * How fast our services answer: all of them side by side, or one of them, with
 * where the backend's time goes (ESPN, the NBA, Postgres, our own code) and
 * whatever else is timed. The service, the window and the order
 * (the column and its direction, set from the table's heads) live in the URL;
 * the text names the window of the data on screen, which lags the URL while
 * another loads.
 */
export function Latency() {
  usePageContext("Latency")
  const [, setParams] = useSearchParams()
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const service = params.get("service") || ALL
  const sort = parseSort(params.get("sort"))
  const direction = parseDirection(params.get("dir"), sort)
  const query = useLatency(window, service)
  const asks = service === BACKEND    // it alone asks the features service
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
        sub="Every request that our services answered, and how long it took. The backend's also say where the time went. The app map crawler's are left out of those."
        meta={
          data && (
            <>
              <span>{data.service === ALL ? "all services" : labelOf(data.service)}</span>
              <Sep />
              <span>since {formatCentral(data.since)}</span>
            </>
          )
        }
        actions={
          <>
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={latencyRefetchMs(window)} />
            <ServiceChoice services={data?.services ?? []} service={service} onChange={(value) => update("service", value, ALL)} />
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

      {data?.available && data.service === ALL && (
        <ServicesBlock services={data.by_service} window={window} right={<WindowChoice window={window} onChange={(value) => update("window", value, "24h")} />} />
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

      {/* A window can be too much to answer: a shorter one stays a click away. The questions have the same choice above, for as
          long as nothing has failed. */}
      {!data && (query.error || !asks) && (
        <Block title="Routes" right={<WindowChoice window={window} onChange={(value) => update("window", value, "24h")} />}>
          <p className={s.empty}>{query.error ? "Nothing loaded. A shorter window may be answered." : "Loading. A shorter window is answered sooner."}</p>
        </Block>
      )}

      {data &&
        (data.available ? (
          <>
            <RoutesBlock
              data={data}
              window={window}
              sort={sort}
              direction={direction}
              onWindow={(value) => update("window", value, "24h")}
              onSort={orderBy}
            />
            {data.timed.length > 0 && <TimedBlock data={data} />}
          </>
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

/** Whose requests are on screen: everybody's, or one service's. The one in the URL is there whatever it says of itself. */
function ServiceChoice({ services, service, onChange }: { services: string[]; service: string; onChange: (value: string) => void }) {
  const names = [...new Set([...services, service])].filter((name) => name !== ALL).sort((a, b) => labelOf(a).localeCompare(labelOf(b)))
  return (
    <Choice
      label="Service"
      options={[{ key: ALL, label: "All" }, ...names.map((name) => ({ key: name, label: labelOf(name) }))]}
      value={service}
      onChange={onChange}
    />
  )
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

const SPLIT_TEXT: readonly string[] = [
  "A route's tag is what it calls: AI (Claude), ESPN, NBA, Other (Yahoo or another outside service), SVC (our own services: features, sqlmate, fantasy-writer), or DB when it only touches Postgres and Redis.",
  "The bar splits the route's average request into where its time went, as shares of it. Point at it for each part's time and share, and, for ESPN, the NBA's CDN and Claude, the call's time on the wire: connecting, TLS, sending, waiting for the reply, receiving. A colour that holds several services, such as Our services, lists each one's time, and a route's own page splits those on the wire too.",
  "Network (ours) is time the data spent in transit between our own pieces: the trip between the browser and the api, which the browser times and sends back, and the api's hops to Postgres, Redis and our services, taken out of their colours.",
  "Outside our code is the share of the api's own time spent waiting on ESPN, Yahoo, the NBA, Claude, Postgres, Redis, Clerk or our other services.",
]

/** A week or a month is read from the daily totals, which know less than the requests do. */
const BY_DAY = "A week or a month is added up from the totals of each day (in UTC), so its p50, p95 and p99 are within 5%. Pick 24h to see who asked, and where the backend's time went."

/** What the tags, the bars and the last column mean, for who asks. */
function HowToRead() {
  return (
    <Pop wide align="start" trigger={<button type="button" className={l.how}>How to read the bars</button>}>
      {SPLIT_TEXT.map((line) => (
        <p key={line} className={l.howLine}>
          {line}
        </p>
      ))}
    </Pop>
  )
}

/** Each service's own requests side by side, the busiest first. Its name leads to its routes. */
function ServicesBlock({ services, window, right }: { services: ServiceLatency[]; window: LatencyWindow; right: ReactNode }) {
  return (
    <Block
      title="Services"
      count={services.length}
      right={right}
      text="One service's request is often part of another's: the backend asks features while a page waits for the backend."
    >
      {services.length === 0 ? (
        <p className={s.empty}>No requests in this window.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "36rem" }}>
            <thead>
              <tr>
                <th scope="col">Service</th>
                <th scope="col" className={s.num}>Requests</th>
                <th scope="col" className={s.num}>p50</th>
                <th scope="col" className={s.num}>p95</th>
                <th scope="col" className={s.num}>p99</th>
                <th scope="col" className={s.num}>Longest</th>
                <th scope="col" className={s.num}>5xx</th>
              </tr>
            </thead>
            <tbody>
              {services.map((one) => (
                <tr key={one.service}>
                  <th scope="row">
                    <Link to={latencyHref(window, one.service)} className={s.nameLink}>
                      {labelOf(one.service)}
                    </Link>
                  </th>
                  <td className={s.num}>{one.requests.toLocaleString()}</td>
                  <td className={s.num}>{formatMs(one.p50_ms)}</td>
                  <td className={s.num}>{formatMs(one.p95_ms)}</td>
                  <td className={s.num}>{formatMs(one.p99_ms)}</td>
                  <td className={s.num}>{formatMs(one.max_ms)}</td>
                  <td className={`${s.num} ${one.errors > 0 ? l.bad : ""}`}>{one.errors > 0 ? one.errors.toLocaleString() : "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

/** What a service times besides its requests: a call to another, a job, a model's answer. */
function TimedBlock({ data }: { data: LatencyOverview }) {
  const every = data.service === ALL
  return (
    <Block title="Everything else we time" count={data.timed.length} note={`in the last ${data.window}`} text="Jobs, calls to others and a model's answers, the slowest first. The name leads to its days and its newest points.">
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "44rem" }}>
          <thead>
            <tr>
              <th scope="col">Metric</th>
              {every && <th scope="col">Service</th>}
              <th scope="col" className={s.num}>Times</th>
              <th scope="col" className={s.num}>p50</th>
              <th scope="col" className={s.num}>p95</th>
              <th scope="col" className={s.num}>Longest</th>
              <th scope="col" className={s.num}>Failed</th>
            </tr>
          </thead>
          <tbody>
            {data.timed.map((one) => (
              <tr key={`${one.service} ${one.name}`}>
                <th scope="row">
                  <Link to={metricHref(one, "30d")} className={`${s.nameLink} ${s.mono}`}>
                    {one.name}
                  </Link>
                  <span className={l.about}>{one.about}</span>
                </th>
                {every && <td className={l.service}>{labelOf(homeOf(one))}</td>}
                <td className={s.num}>{one.points.toLocaleString()}</td>
                <td className={s.num}>{formatMs(one.p50_ms)}</td>
                <td className={s.num}>{formatMs(one.p95_ms)}</td>
                <td className={s.num}>{formatMs(one.max_ms)}</td>
                <td className={`${s.num} ${one.failed > 0 ? l.bad : ""}`}>{one.failed > 0 ? one.failed.toLocaleString() : "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/** How many routes all services at once start with: the costliest are the ones worth a look. */
const FIRST = 25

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
  const [whole, setWhole] = useState(false)
  const every = data.service === ALL
  const sorted = sortRoutes(data.routes, sort, direction)
  const long = every && sorted.length > FIRST
  const routes = long && !whole ? sorted.slice(0, FIRST) : sorted
  const split = hasSplit(data.routes)
  const people = data.routes.some((route) => route.people > 0)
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
      count={sorted.length}
      right={!every && <WindowChoice window={window} onChange={onWindow} />}
      text={
        <>
          Press a column's head to order by it, and again to turn it round. Total time is every request's time added up: what the route cost over
          the window.{data.by_day && ` ${BY_DAY}`}{split && <> {every && "Only the backend says where its time goes. "}<HowToRead /></>}
        </>
      }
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
                {every && head("service", "Service", false)}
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
                <tr key={`${route.service} ${route.method} ${route.route}`}>
                  {split && (
                    <td className={l.tagCell}>
                      {hasSplit([route]) && <RouteTagChip parts={route.parts} />}
                    </td>
                  )}
                  {every && <td className={l.service}>{labelOf(route.service)}</td>}
                  <th scope="row" className={l.routeCell}>
                    <span className={l.routeName}>
                      <span className={l.method}>{route.method}</span>
                      <Link to={routeHref(route, window)} className={`${s.nameLink} ${l.path}`}>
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
      {long && (
        <button type="button" className={`${dk.btn} ${dk.btnSmall} ${l.more}`} aria-expanded={whole} onClick={() => setWhole(!whole)}>
          {whole ? `Show the first ${FIRST}` : `Show all ${sorted.length}`}
        </button>
      )}
    </Block>
  )
}
