import { Link } from "react-router"

import { Block, Chip, Sep, Tag, type Tone } from "@/components/blocks"
import { describeCount, metricHref, openAlerts, OUTCOMES, pointsOf, type MetricAlert, type MetricDay, type MetricsWindow, type Outcome } from "@/lib/metrics"
import { formatCentral, formatUptime, parseUtc, relativeTime } from "@/lib/time"
import s from "./sheet.module.css"
import m from "./metrics.module.css"

const TONES: Record<Outcome, Tone> = { ok: "up", refused: "quiet", failed: "down" }

export function OutcomeChip({ outcome }: { outcome: Outcome }) {
  return <Chip tone={TONES[outcome]}>{outcome}</Chip>
}

/** What stands in for every block until the backend has made the metrics' tables. */
export function NoneYet() {
  return (
    <Block title="Metrics">
      <p className={s.empty}>No metrics yet. The backend makes their tables with its next deploy.</p>
    </Block>
  )
}

const levelTone = (level: string): Tone => (level === "critical" ? "down" : "warn")

interface OpenProps {
  alerts: MetricAlert[]
  now: number
  window: MetricsWindow
  named?: boolean
}

interface AlertsProps extends OpenProps {
  /** How many closed in the window, which can be more than `alerts` holds. */
  closedInAll: number
}

/** The problems there are now, each with what to do about it, then those that ended in the window. */
export function Alerts({ alerts, closedInAll, now, window, named = true }: AlertsProps) {
  const closed = alerts.filter((alert) => alert.closed_at != null)
  return (
    <>
      <OpenAlerts alerts={alerts} now={now} window={window} named={named} />
      {closed.length > 0 && <Closed alerts={closed} inAll={closedInAll} window={window} named={named} />}
    </>
  )
}

/** The problems there are now, each with what to do about it. */
export function OpenAlerts({ alerts, now, window, named = true }: OpenProps) {
  const open = openAlerts(alerts)
  return (
    <Block title="Open alerts" count={open.length} countTone={open.length > 0 ? "down" : undefined}>
      {open.length === 0 ? (
        <p className={s.empty}>Nothing is wrong right now.</p>
      ) : (
        <ul className={m.alerts}>
          {open.map((alert) => (
            <li key={alert.id} className={m.alert} data-tone={levelTone(alert.level)}>
              <div className={m.alertHead}>
                <span className={m.alertTitle}>{alert.title}</span>
                <Tag tone={levelTone(alert.level)}>{alert.level}</Tag>
              </div>
              <p className={m.alertDo}>{alert.what_to_do}</p>
              <div className={m.alertFacts}>
                {named && (
                  <>
                    <Link to={metricHref({ service: alert.service, name: alert.metric }, window)} className={s.textLink}>
                      {alert.metric}
                    </Link>
                    <Sep />
                  </>
                )}
                {alert.subject && (
                  <>
                    <span>{alert.subject}</span>
                    <Sep />
                  </>
                )}
                <span>since {formatCentral(alert.opened_at)}</span>
                {describeCount(alert) && (
                  <>
                    <Sep />
                    <span>
                      {describeCount(alert)}, the last {relativeTime(alert.last_at, now)}
                    </span>
                  </>
                )}
                {alert.why && (
                  <>
                    <Sep />
                    <span>{alert.why}</span>
                  </>
                )}
              </div>
            </li>
          ))}
        </ul>
      )}
    </Block>
  )
}

function Closed({ alerts, inAll, window, named }: { alerts: MetricAlert[]; inAll: number; window: MetricsWindow; named: boolean }) {
  const cut = inAll > alerts.length ? `, the latest ${alerts.length} shown` : ""
  return (
    <Block title="Closed" count={inAll} note={`in the last ${window}${cut}`}>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "44rem" }}>
          <thead>
            <tr>
              <th scope="col">Alert</th>
              {named && <th scope="col">Metric</th>}
              <th scope="col">Level</th>
              <th scope="col">Opened</th>
              <th scope="col" className={s.num}>Lasted</th>
              <th scope="col" className={s.num}>Counted</th>
              <th scope="col">Last reason</th>
            </tr>
          </thead>
          <tbody>
            {alerts.map((alert) => (
              <tr key={alert.id}>
                <th scope="row">
                  {alert.title}
                  {alert.subject && ` (${alert.subject})`}
                </th>
                {named && (
                  <td className={s.mono}>
                    <Link to={metricHref({ service: alert.service, name: alert.metric }, window)} className={s.textLink}>
                      {alert.metric}
                    </Link>
                  </td>
                )}
                <td>
                  <Tag tone={levelTone(alert.level)}>{alert.level}</Tag>
                </td>
                <td className={`${s.mono} ${s.nowrap}`}>{formatCentral(alert.opened_at)}</td>
                <td className={s.num}>{lasted(alert)}</td>
                <td className={`${s.num} ${s.nowrap}`}>{describeCount(alert) ?? "—"}</td>
                <td className={m.why}>{alert.closed_by === "rule gone" ? "No longer measured" : (alert.why ?? "—")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function lasted({ opened_at, closed_at }: MetricAlert): string {
  const [from, to] = [parseUtc(opened_at), parseUtc(closed_at)]
  return from && to ? formatUptime(Math.max(0, (to.getTime() - from.getTime()) / 1000)) : "—"
}

/** A metric's days at a glance, in its row: the counts are in the row's own cells and on its page. */
export function DayStrip({ days }: { days: readonly MetricDay[] }) {
  const most = Math.max(1, ...days.map(pointsOf))
  const bad = days.filter((day) => day.failed > 0).length
  return (
    <div className={m.strip} role="img" aria-label={`${days.length} days, ${bad === 0 ? "none" : bad} with a failure`}>
      {days.map((day) => (
        <span key={day.day} className={m.stripDay}>
          {[...OUTCOMES].reverse().map(({ key, fill }) =>
            day[key] > 0 ? <span key={key} className={m.stripPart} style={{ height: `${(day[key] / most) * 20}px`, background: fill }} /> : null,
          )}
        </span>
      ))}
    </div>
  )
}
