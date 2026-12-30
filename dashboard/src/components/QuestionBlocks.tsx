import type { ReactNode } from "react"
import type { Kept } from "typestry/metrics"

import { Block, Notice, SheetSkeleton } from "@/components/blocks"
import { formatMs, type LatencyWindow } from "@/lib/latency"
import { askedFor, questionLabel, questionTotals, type QuestionsOverview } from "@/lib/questions"
import { startOf } from "@/lib/timings"
import { formatCentral, formatCentralLong, relativeTime } from "@/lib/time"
import s from "@/components/sheet.module.css"
import l from "@/components/latency.module.css"

const TITLE = "Questions to features"
const TEXT =
  "Every price, lineup, stream, trade and draft board is worked out by the features service, and the backend asks it for them. The times are as the backend saw them, the way there and back included and the wait for one that failed too, and under them the service's own part. A question that isn't asked is one that came in the minute after a timeout, when the backend leaves the service alone."

/** Whether the service's own times are of the newest part of the window only. */
const cutShort = ({ own_since, window }: QuestionsOverview) => Date.parse(own_since) - Date.parse(startOf(window)) > 60 * 60_000

/** What the backend asks the features service, a row per question, and the newest that failed when there are any. */
export function QuestionBlocks({
  data,
  error,
  right,
  now,
}: {
  data: QuestionsOverview | undefined
  error: Error | null
  right: ReactNode
  now: number
}) {
  if (!data) {
    return (
      <Block title={TITLE} right={right} text={TEXT}>
        {error ? <Notice>Could not load the questions: {error.message}</Notice> : <SheetSkeleton label="Loading the questions" tiles={false} rows={3} />}
      </Block>
    )
  }
  const totals = questionTotals(data.questions)
  return (
    <>
      <Block
        title={TITLE}
        count={totals.failed > 0 ? `${totals.failed.toLocaleString()} failed` : undefined}
        countTone="down"
        note={`${totals.answered.toLocaleString()} answered in the last ${data.window}${cutShort(data) ? ` · the service's own times since ${formatCentral(data.own_since)}` : ""}`}
        right={right}
        text={TEXT}
      >
        {error && <Notice>Could not refresh the questions: {error.message} Showing the last good data.</Notice>}
        {data.questions.length === 0 ? (
          <p className={s.empty}>Nothing was asked in the last {data.window}.</p>
        ) : (
          <div className={s.bleed}>
            <table className={s.table} style={{ minWidth: "48rem" }}>
              <thead>
                <tr>
                  <th scope="col">Question</th>
                  <th scope="col" className={s.num}>Answered</th>
                  <th scope="col" className={s.num} title="Asked, and got no answer that could be used">Failed</th>
                  <th scope="col" className={s.num} title="The service had timed out within the last minute">Not asked</th>
                  <th scope="col" className={s.num}>p50</th>
                  <th scope="col" className={s.num}>p95</th>
                  <th scope="col">Last</th>
                </tr>
              </thead>
              <tbody>
                {data.questions.map((question) => (
                  <tr key={question.question}>
                    <th scope="row">{questionLabel(question.question)}</th>
                    <td className={s.num}>{question.answered.toLocaleString()}</td>
                    <td className={`${s.num} ${question.failed > 0 ? l.bad : ""}`}>{question.failed > 0 ? question.failed.toLocaleString() : "—"}</td>
                    <td className={s.num}>{question.not_asked > 0 ? question.not_asked.toLocaleString() : "—"}</td>
                    <Time trip={question.trip.p50_ms} own={question.service.p50_ms} />
                    <Time trip={question.trip.p95_ms} own={question.service.p95_ms} />
                    <td className={`${s.mono} ${s.nowrap}`}>{relativeTime(question.last_at, now)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Block>
      {data.failures.length > 0 && <FailuresBlock failures={data.failures} window={data.window} now={now} />}
    </>
  )
}

function Time({ trip, own }: { trip: number | null; own: number | null }) {
  return (
    <td className={s.num}>
      {formatMs(trip)}
      {own != null && <span className={s.under}>{formatMs(own)} its own</span>}
    </td>
  )
}

function FailuresBlock({ failures, window, now }: { failures: Kept[]; window: LatencyWindow; now: number }) {
  return (
    <Block
      title="Questions that failed"
      count={failures.length}
      note={`newest first · over the last ${window} · Central time`}
      text="The newest 20. The api's log has each one's whole message (optimizer_answer_failed)."
    >
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "44rem" }}>
          <thead>
            <tr>
              <th scope="col">When</th>
              <th scope="col">Question</th>
              <th scope="col">Why</th>
              <th scope="col" className={s.num}>Waited</th>
              <th scope="col">Asked for</th>
            </tr>
          </thead>
          <tbody>
            {failures.map((failure, index) => (
              <tr key={`${failure.at}-${index}`}>
                <td className={`${s.mono} ${s.nowrap}`}>
                  {formatCentralLong(failure.at)}
                  <span className={s.under}>{relativeTime(failure.at, now)}</span>
                </td>
                <td className={s.nowrap}>{questionLabel(failure.subject)}</td>
                <td>{failure.why ?? "—"}</td>
                <td className={s.num}>{formatMs(failure.value)}</td>
                <td className={s.mono}>{askedFor(failure.detail)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}
