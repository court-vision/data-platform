import { ChevronRight } from "lucide-react"
import { useState } from "react"
import { Link } from "react-router"

import { Block, Rail } from "@/components/blocks"
import { QualityMatrix, QualityMatrixKey } from "@/components/QualityMatrix"
import { StatusBadge } from "@/components/StateBadge"
import type { DashboardStatus } from "@/hooks/useDashboardStatus"
import { latestResult, passedThroughout, QUALITY_LIMITS, type QualityLimit, type QualityOverview, type QualityRun } from "@/lib/quality"
import { formatCentral, formatCentralLong, formatDuration, relativeTime } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./sheet.module.css"
import q from "./quality.module.css"
import d from "./data.module.css"

interface Props {
  data: QualityOverview
  /** The latest run's failures, each with what it found. */
  failed: DashboardStatus["quality_failed_checks"]
  limit: QualityLimit
  onLimit: (limit: QualityLimit) => void
  now: number
}

/** What the checks found in the tables: the latest run's failures, then every check by run. One that never failed in the runs shown is folded away. */
export function Checks({ data, failed, limit, onLimit, now }: Props) {
  const [everyOne, setEveryOne] = useState(false)
  const { runs, checks } = data
  const steady = checks.filter((check) => passedThroughout(check.results))
  const shown = everyOne || runs.length === 0 ? checks : checks.filter((check) => !passedThroughout(check.results))
  const passing = checks.filter((check) => latestResult(check.results) === "passed").length

  return (
    <Block
      title="Checks on the data"
      count={runs.length > 0 ? `${passing} of ${checks.length} pass` : checks.length}
      note={runs.length > 0 ? `the last ${runs.length === 1 ? "run" : `${runs.length} runs`}, the oldest on the left` : undefined}
      right={runs.length > 0 && <Rail label="How many runs" options={QUALITY_LIMITS.map((size) => ({ key: size, label: String(size) }))} value={limit} onChange={onLimit} />}
      text="Each is one query that counts the rows that are wrong. A name says what it asserts, and a square opens that run."
    >
      {runs.length === 0 && <p className={s.empty}>They have never run. Run them to start a history.</p>}
      {failed.length > 0 && (
        <ul className={`${d.rows} ${q.failures}`} aria-label="Failed in the latest run">
          {failed.map((check) => (
            <li key={check.check_name}>
              <div className={d.rowLine}>
                <span className={d.checkName}>{check.check_name}</span>
                <StatusBadge status={check.status} />
                <span className={s.muted}>
                  {check.severity} · {check.failures.toLocaleString("en-US")} {check.failures === 1 ? "row" : "rows"}
                </span>
              </div>
              {check.message && <p className={d.rowNote}>{check.message}</p>}
            </li>
          ))}
        </ul>
      )}
      {shown.length > 0 && <QualityMatrix checks={shown} runs={runs} limit={data.limit} />}
      <div className={q.matrixFoot}>
        {steady.length > 0 && runs.length > 0 && (
          <button type="button" className={`${dk.btn} ${dk.btnSmall}`} aria-expanded={everyOne} onClick={() => setEveryOne(!everyOne)}>
            {everyOne ? "Hide" : "Show"} {steady.length} that passed every time
          </button>
        )}
        {shown.length > 0 && runs.length > 0 && (
          <>
            <span className={`${s.mono} ${s.muted}`}>
              {formatCentral(runs[runs.length - 1].started_at)} → {formatCentral(runs[0].started_at)}
            </span>
            <QualityMatrixKey />
          </>
        )}
      </div>
      <RunsTable runs={runs} now={now} />
    </Block>
  )
}

/** The same runs as a table: the squares are no tab stops, and these are. */
function RunsTable({ runs, now }: { runs: QualityRun[]; now: number }) {
  if (runs.length === 0) return null
  return (
    <details className={q.runs}>
      <summary className={q.runsHead}>
        <ChevronRight size={12} className={q.chevron} aria-hidden />
        The {runs.length === 1 ? "run" : `${runs.length} runs`} one by one
      </summary>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "40rem" }}>
          <thead>
            <tr>
              <th scope="col">Started</th>
              <th scope="col">Status</th>
              <th scope="col" className={s.num}>Passed</th>
              <th scope="col" className={s.num}>Failed</th>
              <th scope="col" className={s.num}>Duration</th>
              <th scope="col">Triggered by</th>
            </tr>
          </thead>
          <tbody>
            {runs.map((entry) => (
              <tr key={entry.run_id}>
                <td className={`${s.mono} ${s.nowrap}`}>
                  <Link to={`/quality/runs/${entry.run_id}`} className={s.nameLink}>
                    {formatCentralLong(entry.started_at)}
                  </Link>
                  <span className={s.under}>{relativeTime(entry.started_at, now)}</span>
                </td>
                <td>
                  <StatusBadge status={entry.status} />
                </td>
                <td className={s.num}>
                  {entry.passed_checks}/{entry.total_checks}
                </td>
                <td className={`${s.num} ${entry.failed_checks > 0 ? s.bad : ""}`}>{entry.failed_checks}</td>
                <td className={s.num}>{formatDuration(entry.duration_seconds)}</td>
                <td className={s.muted}>{entry.triggered_by ?? "unknown"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  )
}
