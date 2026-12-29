import { useParams } from "react-router"

import { Block, Choice, Head, Lost, Notice, Page, RefreshNote, Sep, SheetSkeleton, Tag, Tiles } from "@/components/blocks"
import { Alerts, NoneYet, OutcomeChip } from "@/components/MetricBlocks"
import { StackedDays } from "@/components/StackedDays"
import { usePageContext } from "@/components/shell/pageContext"
import { METRICS_REFETCH_MS, useMetric } from "@/hooks/useMetrics"
import { useNow } from "@/hooks/useNow"
import { useViewParams } from "@/hooks/useViewParams"
import {
  countTop,
  describeDay,
  describeRules,
  formatValue,
  OUTCOME_CHOICES,
  OUTCOMES,
  parseOutcome,
  parseWindow,
  pointsOf,
  stacked,
  WINDOWS,
  type MetricDetail,
  type MetricPoint,
  type MetricSummary,
  type OutcomeChoice,
} from "@/lib/metrics"
import { formatCentral, formatCentralLong, formatDay, relativeTime } from "@/lib/time"
import s from "@/components/sheet.module.css"
import m from "@/components/metrics.module.css"

/** One metric: by day, by subject, why it went wrong, and its latest points. The window and the filter live in the URL. */
export function Metric() {
  const { service = "", name = "" } = useParams()
  usePageContext(name)
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const outcome = parseOutcome(params.get("show"))
  const query = useMetric(service, name, window, outcome)
  const now = useNow()
  const data = query.data
  const metric = data?.metric
  const back = { to: window === "30d" ? "/" : `/?window=${window}`, label: "Overview" }

  if (data?.available && !metric) return <Lost title={`No metric ${name} from ${service}`} back={{ ...back, label: "Back to the overview" }} />

  return (
    <Page>
      <Head
        back={back}
        title={name}
        chips={metric?.gone_at ? <Tag title="Its service no longer measures it">gone</Tag> : undefined}
        sub={metric?.about}
        meta={
          metric && (
            <>
              <span>{service}</span>
              <Sep />
              <span>{describeRules(metric.rules, metric.subject, metric.unit)}</span>
            </>
          )
        }
        actions={<RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={METRICS_REFETCH_MS} />}
      />

      {query.error && (
        <Notice>
          Could not load this metric: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the metric" />
      ) : !metric ? (
        <NoneYet />
      ) : (
        <>
          <Totals metric={metric} window={data.window} />
          {data.alerts.length > 0 && <Alerts alerts={data.alerts} closedInAll={data.closed_alerts} now={now} window={data.window} named={false} />}
          <Block
            title="By day"
            note="days in UTC"
            right={<Choice label="Over" options={WINDOWS} value={window} onChange={(value) => update("window", value, "30d")} />}
          >
            {pointsOf(metric) === 0 ? (
              <p className={s.empty}>Nothing in the last {data.window}.</p>
            ) : (
              <StackedDays
                days={stacked(metric.days)}
                parts={OUTCOMES}
                top={countTop(Math.max(...metric.days.map(pointsOf)))}
                tick={(value) => value.toLocaleString("en-US")}
                label="Points"
                describe={describeDay}
                inAll={`${pointsOf(metric).toLocaleString("en-US")} in all`}
                least={3}
              />
            )}
          </Block>
          {metric.subject && data.subjects.length > 0 && <Subjects data={data} metric={metric} />}
          {data.reasons.length > 0 && <Reasons data={data} now={now} />}
          <Points
            points={data.points}
            note={sinceNote(data.points_since, data.since)}
            metric={metric}
            outcome={outcome}
            loading={query.isPlaceholderData}
            onOutcome={(value) => update("show", value, "all")}
          />
        </>
      )}
    </Page>
  )
}

function Totals({ metric, window }: { metric: MetricSummary; window: string }) {
  const points = pointsOf(metric)
  const share = (count: number) => (points > 0 ? `${((count / points) * 100).toFixed(1)}% of them` : undefined)
  return (
    <Tiles
      tiles={[
        { label: "Points", value: points.toLocaleString("en-US"), note: `in the last ${window}` },
        { label: "Failed", value: metric.failed.toLocaleString("en-US"), tone: metric.failed > 0 ? "down" : undefined, note: share(metric.failed) },
        { label: "Refused", value: metric.refused.toLocaleString("en-US"), note: "a normal no" },
        {
          label: "Typical value",
          value: formatValue(metric.p50, metric.unit),
          note: metric.p50 == null ? "it has none" : `p95 ${formatValue(metric.p95, metric.unit)} · most ${formatValue(metric.longest, metric.unit)}`,
        },
      ]}
    />
  )
}

function Subjects({ data, metric }: { data: MetricDetail; metric: MetricSummary }) {
  return (
    <Block title={`By ${metric.subject}`} count={data.subjects.length} note={`over the last ${data.window}`}>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "40rem" }}>
          <thead>
            <tr>
              <th scope="col">{metric.subject}</th>
              <th scope="col" className={s.num}>Ok</th>
              <th scope="col" className={s.num}>Refused</th>
              <th scope="col" className={s.num}>Failed</th>
              <th scope="col" className={s.num}>p50</th>
              <th scope="col" className={s.num}>p95</th>
              <th scope="col" className={s.num}>Last on</th>
            </tr>
          </thead>
          <tbody>
            {data.subjects.map((row) => (
              <tr key={row.subject}>
                <th scope="row">{row.subject || "—"}</th>
                <td className={s.num}>{row.ok.toLocaleString("en-US")}</td>
                <td className={s.num}>{row.refused > 0 ? row.refused.toLocaleString("en-US") : "—"}</td>
                <td className={`${s.num} ${row.failed > 0 ? s.bad : ""}`}>{row.failed > 0 ? row.failed.toLocaleString("en-US") : "—"}</td>
                <td className={s.num}>{formatValue(row.p50, metric.unit)}</td>
                <td className={s.num}>{formatValue(row.p95, metric.unit)}</td>
                <td className={s.num}>{formatDay(row.last_day)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/** Says so when they were looked for on the newest days only, because the whole window holds too many points to read. */
function sinceNote(first: string | null, since: string): string {
  return first && first > since ? `, since ${formatDay(first)} (more is too much to read at once)` : ""
}

function Reasons({ data, now }: { data: MetricDetail; now: number }) {
  return (
    <Block title="Why not" count={data.reasons.length} note={`the most common first${sinceNote(data.reasons_since, data.since)}`}>
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">Reason</th>
              <th scope="col">How it ended</th>
              <th scope="col" className={s.num}>Times</th>
              <th scope="col" className={s.num}>Last</th>
            </tr>
          </thead>
          <tbody>
            {data.reasons.map((reason) => (
              <tr key={`${reason.outcome} ${reason.why}`}>
                <th scope="row" className={m.why}>{reason.why}</th>
                <td>
                  <OutcomeChip outcome={reason.outcome} />
                </td>
                <td className={s.num}>{reason.points.toLocaleString("en-US")}</td>
                <td className={s.num} title={formatCentral(reason.last_at)}>{relativeTime(reason.last_at, now)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

export function Points({
  points,
  note = "",
  metric,
  outcome,
  loading,
  onOutcome,
}: {
  points: MetricPoint[]
  /** What there is to say about how far back they were looked for. */
  note?: string
  metric: MetricSummary
  outcome: OutcomeChoice
  /** `points` are the last window's or filter's, there until this one's answer comes. */
  loading: boolean
  onOutcome: (value: OutcomeChoice) => void
}) {
  return (
    <Block
      title="Latest points"
      count={loading ? undefined : points.length}
      note={`Central time${loading ? "" : note}`}
      right={<Choice label="Show" options={OUTCOME_CHOICES} value={outcome} onChange={onOutcome} />}
    >
      {points.length === 0 ? (
        <p className={s.empty}>{loading ? "Loading the points." : outcome === "all" ? "None kept from this window." : `None in this window that ended ${outcome}.`}</p>
      ) : (
        <div className={`${s.bleed} ${loading ? m.stale : ""}`} aria-busy={loading}>
          <table className={s.table} style={{ minWidth: "48rem" }}>
            <thead>
              <tr>
                <th scope="col">When</th>
                {metric.subject && <th scope="col">{metric.subject}</th>}
                <th scope="col">How it ended</th>
                <th scope="col" className={s.num}>Value</th>
                <th scope="col">Labels</th>
                <th scope="col">Why</th>
              </tr>
            </thead>
            <tbody>
              {points.map((point) => (
                <tr key={point.id}>
                  <td className={`${s.mono} ${s.nowrap}`}>{formatCentralLong(point.at)}</td>
                  {metric.subject && <td>{point.subject || "—"}</td>}
                  <td>
                    <OutcomeChip outcome={point.outcome} />
                    {point.stands_for > 1 && <span className={s.mono}> ×{point.stands_for}</span>}
                  </td>
                  <td className={s.num}>{formatValue(point.value, metric.unit)}</td>
                  <td className={`${s.mono} ${s.nowrap}`}>
                    {Object.entries(point.labels)
                      .map(([label, value]) => `${label} ${value}`)
                      .join(" · ") || "—"}
                  </td>
                  <td className={m.why}>
                    {point.why ?? "—"}
                    {point.detail != null && <code className={m.detail}>{JSON.stringify(point.detail)}</code>}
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
