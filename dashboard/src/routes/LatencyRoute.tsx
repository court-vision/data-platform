import { AnatomyBar, AnatomyKey } from "@/components/Anatomy"
import { Block, Choice, Head, Lost, Notice, Page, RefreshNote, Sep, SheetSkeleton, Tag } from "@/components/blocks"
import { AnatomyColumns, PercentileChart } from "@/components/LatencyCharts"
import { usePageContext } from "@/components/shell/pageContext"
import { useNow } from "@/hooks/useNow"
import { latencyRefetchMs, useRouteLatency } from "@/hooks/useLatency"
import { useViewParams } from "@/hooks/useViewParams"
import {
  BACKEND,
  bucketLabel,
  bucketRows,
  drawnParts,
  formatCalls,
  formatMs,
  formatPerRequest,
  formatShare,
  groupsUsed,
  hasSplit,
  latencyHref,
  networkRows,
  oursRows,
  parseWindow,
  PHASES,
  WINDOWS,
  type LatencyBin,
  type LatencyWindow,
  type RouteLatency,
  type SlowRequest,
} from "@/lib/latency"
import { labelOf } from "@/lib/services"
import { formatCentral, formatCentralLong, relativeTime } from "@/lib/time"
import { RouteTagChip, StatsTiles } from "@/routes/Latency"
import s from "@/components/sheet.module.css"
import l from "@/components/latency.module.css"

/** One route of a service: its times over the window, where the backend's went, and its slowest requests. */
export function LatencyRoute() {
  const [params, update] = useViewParams()
  const route = params.get("route") ?? ""
  const method = (params.get("method") ?? "GET").toUpperCase()
  const window = parseWindow(params.get("window"))
  const service = params.get("service") || BACKEND
  const query = useRouteLatency(method, route, window, service)
  const now = useNow()
  const data = query.data
  usePageContext(route || "Not found")

  if (!route) {
    return <Lost title="No route given" back={{ to: "/latency", label: "Back to latency" }} />
  }

  const back = { to: latencyHref(window, service), label: `Latency of ${labelOf(service)}` }
  const split = !!data?.route && hasSplit([data.route])
  const windowChoice = (
    <Choice
      label="Over"
      options={WINDOWS}
      value={window}
      onChange={(value: LatencyWindow) => update("window", value, "24h")}
    />
  )

  return (
    <Page>
      <Head
        back={back}
        title={route}
        chips={
          <>
            <Tag>{method}</Tag>
            {data?.route && split && <RouteTagChip parts={data.route.parts} />}
          </>
        }
        meta={
          data && (
            <>
              <span>{labelOf(data.service)}</span>
              <Sep />
              <span>since {formatCentral(data.since)}</span>
            </>
          )
        }
        actions={<RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={latencyRefetchMs(window)} />}
      />

      {query.error && (
        <Notice>
          Could not load this route: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the route" />
      ) : !data.available || !data.route ? (
        <Block title="Response time" right={windowChoice}>
          <p className={s.empty}>
            {data.available ? `No ${method} requests to this route in the last ${data.window}.` : "No request timings yet."}
          </p>
        </Block>
      ) : (
        <>
          <StatsTiles stats={data.route} note={`in the last ${data.window}`} />

          <Block title="Response time" note="p50 and p95 per slice · Central time" right={windowChoice}>
            <PercentileChart series={data.series} binSeconds={data.bin_seconds} />
          </Block>

          {split && (
            <>
              <Block title="Where the time went" note="the average request of each slice">
                <AnatomyColumns series={drawnSeries(data.series)} binSeconds={data.bin_seconds} />
                <AnatomyKey groups={groupsUsed(drawnSeries(data.series).map((bin) => bin.parts))} />
              </Block>

              <BucketsTable route={data.route} window={data.window} />

              <OursTable route={data.route} window={data.window} tripsLeftOut={data.trips_left_out} />

              <NetworkTable route={data.route} window={data.window} />
            </>
          )}

          {data.by_day ? (
            <Block title="Slowest requests">
              <p className={s.empty}>
                This route had too many requests in the last {data.window} to read each of them, so the numbers above are added up from the
                totals of each day (in UTC): p50 and p95 are within 5%. Pick 24h to see its slowest requests{service === BACKEND && " and where the time went"}.
              </p>
            </Block>
          ) : (
            <SlowestTable slowest={data.slowest} split={split} now={now} />
          )}
        </>
      )}
    </Page>
  )
}

/** Each slice's parts as the page draws them, with Network (ours). */
function drawnSeries(series: LatencyBin[]): LatencyBin[] {
  return series.map((bin) => ({ ...bin, parts: drawnParts(bin.parts, bin.wire, bin.browser) }))
}

/** The route's average request, a row per bucket: the chart's numbers in text, finer than its colours. */
function BucketsTable({ route, window }: { route: RouteLatency; window: LatencyWindow }) {
  const parts = drawnParts(route.parts, route.wire, route.browser)
  const rows = bucketRows(parts, route.calls)
  const total = Object.values(parts).reduce((sum, ms) => sum + ms, 0)
  const trip = (route.browser.setup ?? 0) + (route.browser.transit ?? 0)
  return (
    <Block
      title="Average request"
      count={formatMs(trip > 0 ? total : route.mean_ms)}
      note={
        trip > 0
          ? `over the last ${window} · ${formatMs(route.mean_ms)} in the api, ${formatMs(trip)} between it and the browser`
          : `over the last ${window}`
      }
    >
      <div className={s.bleed}>
        <table className={`${s.table} ${l.viz}`}>
          <thead>
            <tr>
              <th scope="col">Where</th>
              <th scope="col" className={s.num}>Time</th>
              <th scope="col" className={s.num}>Share</th>
              <th scope="col" className={s.num}>Calls per request</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.bucket}>
                <th scope="row">
                  <span className={l.routeName}>
                    <span className={l.swatch} data-group={row.group.key} aria-hidden />
                    <span title={row.group.note}>{bucketLabel(row.bucket)}</span>
                  </span>
                </th>
                <td className={s.num}>{formatMs(row.ms)}</td>
                <td className={s.num}>{formatShare(row.share)}</td>
                <td className={s.num}>{formatCalls(row.calls)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/**
 * The route's time on our own network, hop by hop: the trip between the
 * browser and the api (measured by the browser, over the requests a page sent
 * a timing for), and the api's hops to Postgres, Redis and our services
 * (Postgres and Redis estimated from a measured round trip).
 */
function OursTable({ route, window, tripsLeftOut }: { route: RouteLatency; window: LatencyWindow; tripsLeftOut: boolean }) {
  const rows = oursRows(route.wire, route.browser)
  const timed = route.browser_requests
  const empty =
    route.wire_requests === 0 && timed === 0
      ? "Nothing recorded for this route yet: the backend records it on requests from its next deploy on, and a page sends its own timing once the frontend's next deploy is live."
      : "No time on our own network in the requests covered."
  return (
    <Block
      title="Network (ours)"
      note={
        timed > 0 && timed < route.requests
          ? `per request · the browser's rows over the ${timed.toLocaleString()} of ${route.requests.toLocaleString()} requests a page timed`
          : `per request, over the last ${window}${tripsLeftOut ? " · without the trip to the browser, which 24h has" : ""}`
      }
      text={
        <>
          Time the data spent in transit between our own pieces, which the bar draws as Network (ours). The trip between
          the browser and the api is timed by the browser itself, from the request leaving to the reply&apos;s last byte,
          less the api&apos;s own time: it runs through Railway&apos;s edge both ways. A call from a script, a cron job
          or another service sends no timing, so those rows count only the requests a page made. The api&apos;s hops
          come out of their own colours: Postgres and Redis are estimated from a round trip each worker measures every
          minute, one per query or command (a large result&apos;s transfer beyond it is not counted), and features is
          the call less the time it reports for its own work.
        </>
      }
    >
      {rows.length === 0 ? (
        <p className={s.empty}>{empty}</p>
      ) : (
        <div className={s.bleed}>
          <table className={`${s.table} ${l.viz}`}>
            <thead>
              <tr>
                <th scope="col">Hop</th>
                <th scope="col" className={s.num}>Time</th>
                <th scope="col">How it is measured</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.key}>
                  <th scope="row">
                    <span className={l.routeName}>
                      {row.inBar ? (
                        <span className={l.swatch} data-group="network" aria-hidden />
                      ) : (
                        // Not in the bar: an empty swatch, so it reads as none of the colours.
                        <span
                          className={l.swatch}
                          style={{ background: "transparent", boxShadow: "inset 0 0 0 1px var(--text-3)" }}
                          aria-hidden
                        />
                      )}
                      <span>{row.label}</span>
                    </span>
                  </th>
                  <td className={s.num}>{formatMs(row.ms)}</td>
                  <td>{row.note}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

/**
 * The route's outside calls on the wire: a row per call's bucket, its time per
 * request split by phase, and the connections it opens. Averaged over the
 * requests that recorded phases, which is all of them once the window starts
 * after the backend began recording.
 */
function NetworkTable({ route, window }: { route: RouteLatency; window: LatencyWindow }) {
  const rows = networkRows(route.network, route.new_connections, route.open_ms)
  const partial = route.network_requests > 0 && route.network_requests < route.requests
  return (
    <Block
      title="Calls on the wire"
      note={
        partial
          ? `over the ${route.network_requests.toLocaleString()} of ${route.requests.toLocaleString()} requests that recorded phases`
          : `per request, over the last ${window}`
      }
      text={
        <>
          Each outside HTTP call&apos;s time on the wire, split into phases. Connect (the DNS lookup and TCP handshake)
          and TLS come only when a call opens a new connection: the last column counts those per request, with what
          opening one cost. Wait for reply runs from the request sent to the first byte back: one round trip plus the
          other side&apos;s own time. Receive is the rest of the reply
          arriving, which for Claude&apos;s streamed replies is Claude writing. Shared is a read that joined an identical one
          already in flight. Other is the rest of the call: the HTTP client&apos;s own work, or a retry&apos;s pause. Postgres
          and Redis are not split into phases (Network (ours) has their round trips), nor are Clerk and the NBA&apos;s
          stats library; the trip between the browser and the api is in Network (ours).
        </>
      }
    >
      {rows.length === 0 ? (
        <p className={s.empty}>
          {route.network_requests === 0
            ? "No phases recorded for this route yet: the backend records them on requests from its next deploy on."
            : "No outside call was split on the wire in the requests covered (Postgres, Redis, Clerk and the NBA stats library never are)."}
        </p>
      ) : (
        <div className={s.bleed}>
          <table className={`${s.table} ${l.viz}`} style={{ minWidth: "60rem" }}>
            <thead>
              <tr>
                <th scope="col">Call</th>
                <th scope="col" className={s.num}>Time</th>
                {PHASES.map((phase) => (
                  <th key={phase.key} scope="col" className={s.num} title={phase.note}>
                    {phase.label}
                  </th>
                ))}
                <th scope="col" className={s.num} title="New connections per request, and what opening one cost (Connect + TLS)">
                  New connections
                </th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.bucket}>
                  <th scope="row">
                    <span className={l.routeName}>
                      <span className={l.swatch} data-group={row.group.key} aria-hidden />
                      <span title={row.group.note}>{bucketLabel(row.bucket)}</span>
                    </span>
                  </th>
                  <td className={s.num}>{formatMs(row.ms)}</td>
                  {PHASES.map((phase) => {
                    const ms = row.phases[phase.key] ?? 0
                    return (
                      <td key={phase.key} className={s.num}>
                        {ms > 0 ? formatMs(ms) : "—"}
                        {ms > 0 && <span className={s.under}>{formatShare(ms / row.ms)}</span>}
                      </td>
                    )
                  })}
                  <td className={s.num}>
                    {formatPerRequest(row.newConnections)}
                    {row.openMs != null && <span className={s.under}>{formatMs(row.openMs)} to open</span>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

function SlowestTable({ slowest, split, now }: { slowest: SlowRequest[]; split: boolean; now: number }) {
  const drawn = slowest.map((request) => drawnParts(request.parts, request.wire, request.browser))
  const scale = Math.max(0, ...drawn.map((parts) => Object.values(parts).reduce((sum, ms) => sum + ms, 0)))
  return (
    <Block
      title="Slowest requests"
      count={slowest.length}
      note="slowest first · Central time"
      text={split ? "A trace id means Railway traced the request: search for it on the api service's Traces page for the full timeline." : undefined}
    >
      {slowest.length === 0 ? (
        <p className={s.empty}>No requests.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={split ? { minWidth: "48rem" } : undefined}>
            <thead>
              <tr>
                <th scope="col">Started</th>
                <th scope="col" className={s.num}>Duration</th>
                <th scope="col" className={s.num}>Status</th>
                {split && <th scope="col">Where the time went</th>}
                {split && <th scope="col">Trace</th>}
              </tr>
            </thead>
            <tbody>
              {slowest.map((request, index) => (
                <tr key={`${request.started_at}-${index}`}>
                  <td className={`${s.mono} ${s.nowrap}`}>
                    {formatCentralLong(request.started_at)}
                    <span className={s.under}>{relativeTime(request.started_at, now)}</span>
                  </td>
                  <td className={s.num}>{formatMs(request.duration_ms)}</td>
                  <td className={`${s.num} ${request.status_code >= 500 ? l.bad : ""}`}>{request.status_code}</td>
                  {split && (
                    <td className={l.anatomyCell}>
                      <AnatomyBar
                        parts={drawn[index]}
                        network={request.network}
                        newConnections={request.new_connections}
                        scale={scale}
                      />
                    </td>
                  )}
                  {split && (
                    <td className={l.trace}>
                      {request.trace_id ?? "—"}
                      {request.version && <span className={s.under}>{request.version.slice(0, 7)}</span>}
                    </td>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}
