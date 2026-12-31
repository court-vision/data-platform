import { Block, Pop, Rail } from "@/components/blocks"
import { useMarkRuns, type MarkRuns } from "@/hooks/useSchedulerRuns"
import { formatCentralLong, formatClockCentral, formatDayClockCentral, formatDuration } from "@/lib/time"
import { axisTicks, buildLanes, DEFAULT_RANGE, parseRange, rangeMs, RANGES, runTone, type Column, type JobRun, type Mark, type TimelineRange } from "@/lib/timeline"
import s from "./sheet.module.css"
import o from "./data.module.css"

interface Props {
  columns: readonly Column[]
  /** How wide a column is. */
  columnMs: number
  now: number
  range?: TimelineRange
  onRangeChange?: (range: TimelineRange) => void
  /** The range has not answered yet. */
  loading?: boolean
  error?: string | null
}

/** gofer activity over the chosen window, one lane per job. */
export function SchedulerTimeline({ columns, columnMs, now, range = DEFAULT_RANGE, onRangeChange, loading = false, error = null }: Props) {
  const windowMs = rangeMs(range)
  const lanes = buildLanes(columns, columnMs, now, windowMs)
  const ticks = axisTicks(now, windowMs, range.tickMs)
  const shown = lanes.reduce((count, lane) => count + lane.count, 0)

  return (
    <Block
      title="Scheduler"
      count={loading ? "…" : shown.toLocaleString()}
      note={`gofer job runs · last ${range.words} · Central time · click a mark for details`}
      right={
        onRangeChange && (
          <Rail
            label="How far back"
            options={RANGES.map((option) => ({ key: option.key, label: option.key }))}
            value={range.key}
            onChange={(key) => onRangeChange(parseRange(key))}
          />
        )
      }
    >
      {error && (
        <p role="alert" className={`${s.empty} ${s.bad}`}>
          Could not load this range: {error}
        </p>
      )}
      <div className={o.scroller}>
        <div className={o.timeline} aria-busy={loading}>
          <div className={o.axisRow}>
            <div />
            <div className={o.axis}>
              {ticks.map((tick, index) => (
                <span
                  key={tick}
                  className={o.tick}
                  data-edge={index === 0 ? "start" : index === ticks.length - 1 ? "end" : undefined}
                  data-minor={(ticks.length - 1 - index) % 2 === 1 ? "true" : undefined}
                  style={{ left: `${(index / (ticks.length - 1)) * 100}%` }}
                >
                  {range.dayTicks ? formatDayClockCentral(tick) : formatClockCentral(tick)}
                </span>
              ))}
            </div>
          </div>

          <ol className={o.lanes}>
            {lanes.map((lane) => (
              <li key={lane.job} className={o.lane}>
                <span className={o.laneName} title={lane.job}>
                  {lane.job}
                </span>
                <div className={o.laneTrack}>
                  {lane.marks.map((mark) => (
                    <TimelineMark key={mark.at} mark={mark} />
                  ))}
                  {lane.count === 0 && <span className={o.laneEmpty}>{loading ? "loading…" : "no runs in window"}</span>}
                </div>
              </li>
            ))}
          </ol>
        </div>
      </div>

      {/* Outside the scroller: on a phone the key wraps rather than sliding away with the lanes. */}
      <ul className={`${s.legend} ${o.legendWrap}`} aria-label="Key">
        <li>
          <span className={`${s.swatch} ${s.swatchRound}`} data-tone="success" aria-hidden /> succeeded
        </li>
        <li>
          <span className={`${s.swatch} ${s.swatchRound}`} data-tone="retried" aria-hidden /> succeeded after a retry
        </li>
        <li>
          <span className={`${s.swatch} ${s.swatchRound}`} data-tone="failure" aria-hidden /> failed
        </li>
        <li>
          <span className={`${s.swatch} ${o.legendBar}`} aria-hidden /> several runs, in the worst colour among them
        </li>
      </ul>
    </Block>
  )
}

function TimelineMark({ mark }: { mark: Mark }) {
  const alone = mark.runs === 1
  const when = alone ? `at ${formatCentralLong(mark.first)}` : `from ${formatCentralLong(mark.first)} to ${formatCentralLong(mark.last)}`
  return (
    <Pop
      align="center"
      trigger={
        <button
          type="button"
          aria-label={`${mark.job}: ${markSummary(mark)}, ${when}`}
          data-runs={mark.runs}
          data-tone={mark.tone}
          className={alone ? o.mark : `${o.mark} ${o.cluster}`}
          style={{ left: `${mark.position}%`, width: alone ? undefined : `${mark.width}%` }}
        />
      }
    >
      <OpenedMark mark={mark} />
    </Pop>
  )
}

/** What a mark holds, in words: its colour is never the only way to know. */
export function markSummary({ runs, failed, retried }: Pick<Mark, "runs" | "failed" | "retried">): string {
  const parts = [runs === 1 ? "1 run" : `${runs} runs`]
  if (failed > 0) parts.push(`${failed} failed`)
  if (retried > 0) parts.push(`${retried} retried`)
  if (failed === 0 && retried === 0) parts.push(runs === 1 ? "succeeded" : "all succeeded")
  return parts.join(", ")
}

/** Its runs are asked for when it is opened. */
function OpenedMark({ mark }: { mark: Mark }) {
  const { data, error } = useMarkRuns(mark)
  return <MarkDetail mark={mark} runs={data} error={error?.message} />
}

/** What a mark opens onto: what it holds, its newest run, and the ones that failed or were retried. */
export function MarkDetail({ mark, runs, error }: { mark: Mark; runs?: MarkRuns; error?: string }) {
  const { latest, troubled = [] } = runs ?? {}
  const more = mark.failed + mark.retried - troubled.length
  return (
    <>
      <dl className={s.dl}>
        <Row label="Job" value={mark.job} />
        {mark.runs > 1 && (
          <>
            <Row label="Runs" value={markSummary(mark)} tone={mark.tone} />
            <Row label="From" value={formatCentralLong(mark.first)} />
            <Row label="To" value={formatCentralLong(mark.last)} />
          </>
        )}
      </dl>
      <div className={s.popRule}>
        {latest ? (
          <dl className={s.dl}>
            <Row label={mark.runs > 1 ? "Latest run" : "Time"} value={formatCentralLong(latest.started_at)} />
            <Row label="Result" value={resultWords(latest)} tone={runTone(latest)} />
            <Row label="Duration" value={formatDuration(latest.duration_seconds)} />
            <Row label="HTTP" value={latest.http_status ?? "—"} />
            {latest.why && <Row label="Why" value={latest.why} tone="failure" />}
            {latest.request && <Row label="Request" value={latest.request} />}
          </dl>
        ) : (
          <p className={error ? s.bad : s.muted}>{error ? `Could not load its runs: ${error}` : runs ? "Its runs are gone." : "Loading its runs…"}</p>
        )}
      </div>
      {mark.runs > 1 && troubled.length > 0 && (
        <div className={s.popRule}>
          <ul className={o.runList}>
            {troubled.map((run) => (
              <li key={run.id}>
                <span className={s.muted}>{formatCentralLong(run.started_at)}</span>{" "}
                <span data-tone={runTone(run)} className={s.toned}>
                  {resultWords(run)}
                </span>{" "}
                <span className={s.muted}>
                  · {formatDuration(run.duration_seconds)} · HTTP {run.http_status ?? "—"}
                </span>
                {run.why && <span className={o.runError}>{run.why}</span>}
              </li>
            ))}
            {more > 0 && <li className={s.muted}>and {more} more</li>}
          </ul>
        </div>
      )}
    </>
  )
}

function resultWords(run: JobRun): string {
  return run.result + (run.attempts > 1 ? ` after ${run.attempts} attempts` : "")
}

function Row({ label, value, tone }: { label: string; value: string; tone?: string }) {
  return (
    <>
      <dt>{label}</dt>
      <dd data-tone={tone}>{value}</dd>
    </>
  )
}
