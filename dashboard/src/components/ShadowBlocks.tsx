import type { ReactNode } from "react"

import { Block, Chip, Notice, SheetSkeleton } from "@/components/blocks"
import { formatMs } from "@/lib/latency"
import {
  answeredLabel,
  formatPair,
  formatSpeedup,
  issueWhat,
  issueWhere,
  questionLabel,
  questionWhere,
  shadowTotals,
  type ShadowEndpoint,
  type ShadowIssue,
  type ShadowOverview,
} from "@/lib/shadow"
import { formatCentralLong, relativeTime } from "@/lib/time"
import s from "@/components/sheet.module.css"
import l from "@/components/latency.module.css"

/** A count that only matters when it isn't 0: "—" for none, in its tone otherwise. */
function Count({ value, tone }: { value: number; tone?: "bad" | "warn" }) {
  return (
    <td className={`${s.num} ${value > 0 && tone ? l[tone] : ""}`}>{value > 0 ? value.toLocaleString() : "—"}</td>
  )
}

/**
 * The Rust optimizer shadow (the "Rust stream planner and trade finder" plan):
 * each question Python answers is asked of the Rust service on the side, and
 * the two answers compared. One row per question with its verdicts and both
 * sides' times, then the newest mismatches and failures.
 */
export function ShadowBlocks({
  data,
  error,
  window,
  right,
  now,
}: {
  data: ShadowOverview | undefined
  error: Error | null
  window: string
  right: ReactNode
  now: number
}) {
  const text =
    "While the Rust stream planner and trade finder run in shadow, Python answers every question and the Rust service on features is asked the same one on the side, after the reply. Same means the same answer; a tie (the stream planner only) is other players equal on every level the planner ranks plans by; a mismatch is a different answer. Failed is a Rust call that errored or timed out; skipped is one not asked because four were already waiting. Times are over the compared runs: Rust's includes the trip from the api to features. Speedup is Python's time over Rust's for the same question, at the median."
  if (!data) {
    return (
      <Block title="Rust shadow" right={right} text={text}>
        {error ? <Notice>Could not load the shadow: {error.message}</Notice> : <SheetSkeleton label="Loading the shadow" tiles={false} rows={3} />}
      </Block>
    )
  }
  if (!data.available) {
    return (
      <Block title="Rust shadow" right={right} text={text}>
        {error && <Notice>Could not refresh the shadow: {error.message}</Notice>}
        <p className={s.empty}>No shadow comparisons yet. The api starts keeping them once its migration 0060 is deployed.</p>
      </Block>
    )
  }
  const totals = shadowTotals(data.endpoints)
  return (
    <>
      <Block
        title="Rust shadow"
        count={totals.runs > 0 ? `${totals.mismatch.toLocaleString()} mismatched` : undefined}
        countTone={totals.mismatch > 0 ? "down" : totals.compared > 0 ? "up" : undefined}
        note={totals.runs > 0 ? `${totals.compared.toLocaleString()} compared in the last ${data.window}` : undefined}
        right={right}
        text={text}
      >
        {error && <Notice>Could not refresh the shadow: {error.message} Showing the last good data.</Notice>}
        {totals.runs === 0 ? (
          <p className={s.empty}>No shadow comparisons in the last {data.window}.</p>
        ) : (
          <div className={s.bleed}>
            <table className={s.table} style={{ minWidth: "62rem" }}>
              <thead>
                <tr>
                  <th scope="col">Question</th>
                  <th scope="col" className={s.num}>Runs</th>
                  <th scope="col" className={s.num}>Same</th>
                  <th scope="col" className={s.num} title="Other players, equal on every level the planner ranks plans by">Tie</th>
                  <th scope="col" className={s.num}>Mismatch</th>
                  <th scope="col" className={s.num}>Failed</th>
                  <th scope="col" className={s.num} title="Not asked: four comparisons were already waiting">Skipped</th>
                  <th scope="col" className={s.num} title="Over the compared runs">p50 Python → Rust</th>
                  <th scope="col" className={s.num} title="Over the compared runs">p95 Python → Rust</th>
                  <th scope="col" className={s.num} title="Python's time over Rust's for the same question, at the median">Speedup</th>
                  <th scope="col" title="Whose answer the user got">Answers</th>
                  <th scope="col">Last run</th>
                </tr>
              </thead>
              <tbody>
                {data.endpoints.map((row) => (
                  <EndpointRow key={row.endpoint} row={row} now={now} />
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Block>
      <IssuesBlock issues={data.issues} window={window} now={now} />
    </>
  )
}

function EndpointRow({ row, now }: { row: ShadowEndpoint; now: number }) {
  return (
    <tr>
      <th scope="row" title={questionWhere(row.endpoint)}>
        {questionLabel(row.endpoint)}
        <span className={s.under}>{row.endpoint}</span>
      </th>
      <td className={s.num}>{row.runs.toLocaleString()}</td>
      <td className={s.num}>{row.runs > 0 ? row.same.toLocaleString() : "—"}</td>
      <Count value={row.tie} />
      <Count value={row.mismatch} tone="bad" />
      <Count value={row.failed} tone="warn" />
      <Count value={row.skipped} />
      <td
        className={`${s.num} ${s.nowrap}`}
        title={row.service.p50_ms != null ? `The service's own time: ${formatMs(row.service.p50_ms)} at p50` : undefined}
      >
        {formatPair(row.python.p50_ms, row.rust.p50_ms)}
      </td>
      <td className={`${s.num} ${s.nowrap}`}>{formatPair(row.python.p95_ms, row.rust.p95_ms)}</td>
      <td className={s.num}>{formatSpeedup(row.speedup)}</td>
      <td>{answeredLabel(row.answered)}</td>
      <td className={`${s.mono} ${s.nowrap}`}>{row.last_at ? relativeTime(row.last_at, now) : "—"}</td>
    </tr>
  )
}

function IssuesBlock({ issues, window, now }: { issues: ShadowIssue[]; window: string; now: number }) {
  return (
    <Block
      title="Shadow mismatches and failures"
      count={issues.length}
      countTone={issues.some((issue) => issue.outcome === "mismatch") ? "down" : undefined}
      note="newest first · Central time"
      text="The newest 20 comparisons that came out different, or whose Rust call failed. The api's logs have the full line (optimizer_parity or optimizer_shadow_failed)."
    >
      {issues.length === 0 ? (
        <p className={s.empty}>None in the last {window}.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "56rem" }}>
            <thead>
              <tr>
                <th scope="col">When</th>
                <th scope="col">Question</th>
                <th scope="col">Outcome</th>
                <th scope="col">What</th>
                <th scope="col" className={s.num}>Python → Rust</th>
                <th scope="col">Where</th>
              </tr>
            </thead>
            <tbody>
              {issues.map((issue, index) => (
                <tr key={`${issue.at}-${index}`}>
                  <td className={`${s.mono} ${s.nowrap}`}>
                    {formatCentralLong(issue.at)}
                    <span className={s.under}>{relativeTime(issue.at, now)}</span>
                  </td>
                  <td className={s.nowrap}>{questionLabel(issue.endpoint)}</td>
                  <td>
                    <Chip tone={issue.outcome === "mismatch" ? "down" : "warn"}>
                      {issue.outcome === "mismatch" ? "Mismatch" : "Failed"}
                    </Chip>
                  </td>
                  <td>{issueWhat(issue)}</td>
                  <td className={`${s.num} ${s.nowrap}`}>{formatPair(issue.python_ms, issue.rust_ms)}</td>
                  <td className={s.mono}>
                    {issueWhere(issue)}
                    {issue.version && <span className={s.under}>{issue.version.slice(0, 7)}</span>}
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
