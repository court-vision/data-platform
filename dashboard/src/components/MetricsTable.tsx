import { useState } from "react"
import { Link } from "react-router"

import { Block, Choice, Tag } from "@/components/blocks"
import { DayStrip } from "@/components/MetricBlocks"
import { formatValue, metricHref, pointsOf, WINDOWS, type MetricsOverview, type MetricSummary, type MetricsWindow } from "@/lib/metrics"
import { homeOf, labelOf } from "@/lib/services"
import { formatDay } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "@/components/sheet.module.css"
import m from "@/components/metrics.module.css"

interface Props {
  data: MetricsOverview
  window: MetricsWindow
  onWindow: (value: MetricsWindow) => void
  /** Only this service's, or null for every one. */
  service: string | null
  onEvery: () => void
}

/** What our services measure about themselves, a row a metric. The ones that had nothing in the window are folded away. */
export function MetricsTable({ data, window, onWindow, service, onEvery }: Props) {
  const [quietToo, setQuietToo] = useState(false)
  const measured = data.metrics.filter((metric) => service === null || homeOf(metric) === service)
  const busy = measured.filter((metric) => pointsOf(metric) > 0)
  const quiet = measured.length - busy.length
  const shown = quietToo || busy.length === 0 ? measured : busy
  return (
    <Block
      title={service === null ? "What we measure" : `What we measure of ${labelOf(service)}`}
      count={shown.length}
      note={`${formatDay(data.since)} to ${formatDay(data.until)}, days in UTC`}
      right={
        <>
          {service !== null && (
            <button type="button" className={`${dk.btn} ${dk.btnSmall}`} onClick={onEvery}>
              Every service
            </button>
          )}
          <Choice label="Over" options={WINDOWS} value={window} onChange={onWindow} />
        </>
      }
      text="One row for each metric. A refusal is a normal no, such as ESPN not moving a locked player, and no rule counts it. The strip has a column for each day, with failures in red."
    >
      {measured.length === 0 ? (
        <p className={s.empty}>{service === null ? "No service has said what it measures yet." : `${labelOf(service)} measures nothing itself.`}</p>
      ) : (
        <>
          <Rows metrics={shown} window={data.window} />
          {quiet > 0 && busy.length > 0 && (
            <button type="button" className={`${dk.btn} ${dk.btnSmall} ${m.quiet}`} aria-expanded={quietToo} onClick={() => setQuietToo(!quietToo)}>
              {quietToo ? "Hide" : "Show"} {quiet} with nothing in {data.window}
            </button>
          )}
        </>
      )}
    </Block>
  )
}

function Rows({ metrics, window }: { metrics: readonly MetricSummary[]; window: MetricsWindow }) {
  return (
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
          {metrics.map((metric) => (
            <tr key={`${metric.service} ${metric.name}`}>
              <th scope="row">
                <Link to={metricHref(metric, window)} className={`${s.nameLink} ${s.mono}`}>
                  {metric.name}
                </Link>{" "}
                {metric.gone_at && <Tag title="Its service no longer measures it">gone</Tag>}
                <span className={m.about}>{metric.about}</span>
              </th>
              <td>{labelOf(metric.service)}</td>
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
  )
}
