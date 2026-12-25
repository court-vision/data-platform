import { Link } from "react-router"

import { Block, Choice, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton, Tag, Tiles } from "@/components/blocks"
import { Alerts, DayStrip } from "@/components/MetricBlocks"
import { usePageContext } from "@/components/shell/pageContext"
import { METRICS_REFETCH_MS, useMetrics } from "@/hooks/useMetrics"
import { useNow } from "@/hooks/useNow"
import { useViewParams } from "@/hooks/useViewParams"
import {
  formatValue,
  metricHref,
  openAlerts,
  parseWindow,
  pointsOf,
  WINDOWS,
  type MetricsOverview,
  type MetricSummary,
  type MetricsWindow,
} from "@/lib/metrics"
import { formatDay } from "@/lib/time"
import s from "@/components/sheet.module.css"
import m from "@/components/metrics.module.css"

/** What our services measure about themselves, how it went, and what is wrong now. The window lives in the URL. */
export function Metrics() {
  usePageContext("Metrics")
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const query = useMetrics(window)
  const now = useNow()
  const data = query.data

  return (
    <Page>
      <Head
        title="Metrics"
        sub="What our services measure about themselves. Each one is declared in the code it is about, with when it is a problem and what to do then."
        meta={
          data && (
            <>
              <span>
                {formatDay(data.since)} to {formatDay(data.until)}
              </span>
              <Sep />
              <span>days in UTC, so a game night is on two</span>
            </>
          )
        }
        actions={<RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={METRICS_REFETCH_MS} />}
      />

      {query.error && (
        <Notice>
          Could not load the metrics: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading metrics" />
      ) : !data.available ? (
        <Block title="Metrics">
          <p className={s.empty}>No metrics yet. The backend makes their tables with its next deploy.</p>
        </Block>
      ) : (
        <>
          <Totals data={data} />
          <Alerts alerts={data.alerts} now={now} window={data.window} />
          <MetricsBlock data={data} window={window} onWindow={(value) => update("window", value, "30d")} />
        </>
      )}
    </Page>
  )
}

function Totals({ data }: { data: MetricsOverview }) {
  const open = openAlerts(data.alerts)
  const measured = data.metrics.filter((metric) => metric.gone_at == null)
  const sum = (of: (metric: MetricSummary) => number) => data.metrics.reduce((total, metric) => total + of(metric), 0)
  const failed = sum((metric) => metric.failed)
  const services = new Set(measured.map((metric) => metric.service)).size
  return (
    <Tiles
      tiles={[
        { label: "Open alerts", value: open.length, tone: open.length > 0 ? "down" : "up", note: `${data.alerts.length - open.length} closed in ${data.window}` },
        { label: "Metrics", value: measured.length, note: `from ${services} ${services === 1 ? "service" : "services"}` },
        { label: "Points", value: sum(pointsOf).toLocaleString("en-US"), note: `in the last ${data.window}` },
        { label: "Failed", value: failed.toLocaleString("en-US"), tone: failed > 0 ? "warn" : undefined, note: `${sum((metric) => metric.refused).toLocaleString("en-US")} refused, a normal no` },
      ]}
    />
  )
}

function MetricsBlock({ data, window, onWindow }: { data: MetricsOverview; window: MetricsWindow; onWindow: (value: MetricsWindow) => void }) {
  return (
    <Block
      title="What we measure"
      count={data.metrics.length}
      right={<Choice label="Over" options={WINDOWS} value={window} onChange={onWindow} />}
      text="One row for each metric. A refusal is a normal no, such as ESPN not moving a locked player, and no rule counts it. The strip has a column for each day, with failures in red."
    >
      {data.metrics.length === 0 ? (
        <p className={s.empty}>No service has said what it measures yet.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "58rem" }}>
            <thead>
              <tr>
                <th scope="col">Metric</th>
                <th scope="col">Service</th>
                <th scope="col">Days</th>
                <th scope="col" className={s.num}>Ok</th>
                <th scope="col" className={s.num}>Refused</th>
                <th scope="col" className={s.num}>Failed</th>
                <th scope="col" className={s.num}>p50</th>
                <th scope="col" className={s.num}>p95</th>
                <th scope="col" className={s.num}>Last on</th>
              </tr>
            </thead>
            <tbody>
              {data.metrics.map((metric) => (
                <tr key={`${metric.service} ${metric.name}`}>
                  <th scope="row">
                    <Link to={metricHref(metric, data.window)} className={`${s.nameLink} ${s.mono}`}>
                      {metric.name}
                    </Link>{" "}
                    {metric.gone_at && <Tag title="Its service no longer measures it">gone</Tag>}
                    <span className={m.about}>{metric.about}</span>
                  </th>
                  <td>{metric.service}</td>
                  <td>
                    <DayStrip days={metric.days} />
                  </td>
                  <td className={s.num}>{metric.ok.toLocaleString("en-US")}</td>
                  <td className={s.num}>{metric.refused > 0 ? metric.refused.toLocaleString("en-US") : "—"}</td>
                  <td className={`${s.num} ${metric.failed > 0 ? s.bad : ""}`}>{metric.failed > 0 ? metric.failed.toLocaleString("en-US") : "—"}</td>
                  <td className={s.num}>{formatValue(metric.p50, metric.unit)}</td>
                  <td className={s.num}>{formatValue(metric.p95, metric.unit)}</td>
                  <td className={s.num}>{metric.last_day ? formatDay(metric.last_day) : "never"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}
