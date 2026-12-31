import { useParams, useSearchParams } from "react-router"

import { Block, Head, Lost, Notice, Page, Rail, RefreshNote, SheetSkeleton, Tag, Tiles, type Tone } from "@/components/blocks"
import { DurationChart } from "@/components/DurationChart"
import { PipelineChecks } from "@/components/PipelineChecks"
import { RunPipelineButton } from "@/components/RunPipelineButton"
import { usePageContext } from "@/components/shell/pageContext"
import { StatusBadge } from "@/components/StateBadge"
import { useDashboardStatus } from "@/hooks/useDashboardStatus"
import { useNow } from "@/hooks/useNow"
import { RUNS_REFETCH_MS, usePipelineRuns } from "@/hooks/usePipelineRuns"
import { CATEGORIES, type PipelineInfo } from "@/lib/pipelines"
import { CUT_OFF, formatRate, LIMITS, parseLimit, sentryHref, statusWord, summarizeRuns, type Limit, type PipelineRun, type PipelineRuns } from "@/lib/runs"
import { formatCentral, formatCentralLong, formatDuration, relativeTime } from "@/lib/time"
import s from "@/components/sheet.module.css"

/** One pipeline: what the registry says about it, and its runs, which moxie keeps. Either shows without the other. */
export function PipelineDetail() {
  const { name = "" } = useParams()
  const [params, setParams] = useSearchParams()
  const limit = parseLimit(params.get("limit"))
  const now = useNow()
  const status = useDashboardStatus()
  const query = usePipelineRuns(name, limit)
  const pipeline = status.data?.pipelines.find((one) => one.name === name)
  const missing = status.data !== undefined && !pipeline
  usePageContext(missing ? "Not found" : name)
  const limitRail = <LimitRail limit={limit} onChange={(size) => setParams(size === 50 ? {} : { limit: String(size) })} />

  if (missing) {
    return <Lost title={`No pipeline called ${name}`} back={{ to: "/data", label: "Back to the data" }} />
  }

  const parts = [
    ["the pipeline", status],
    ["its runs", query],
  ] as const
  return (
    <Page>
      <Head
        back={{ to: "/data", label: "Data" }}
        title={pipeline?.display_name ?? name}
        chips={
          pipeline && (
            <>
              <Tag>{categoryLabel(pipeline.category)}</Tag>
              {pipeline.is_running && <StatusBadge status="running" />}
            </>
          )
        }
        meta={<span>{name}</span>}
        sub={pipeline?.description}
        actions={
          <>
            {pipeline && <RunPipelineButton pipeline={pipeline} />}
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={RUNS_REFETCH_MS} />
          </>
        }
      />

      {parts.map(
        ([what, { data, error }]) =>
          error && (
            <Notice key={what}>
              Could not refresh {what}: {error.message}
              {data && " Showing the last good data."}
            </Notice>
          ),
      )}

      {query.data && <SummaryTiles data={query.data} now={now} />}
      {pipeline && <Facts pipeline={pipeline} />}
      {query.data ? (
        <Block title="Duration" note={`the last ${query.data.runs.length} runs, oldest on the left`} right={limitRail}>
          <DurationChart runs={query.data.runs} />
        </Block>
      ) : query.error ? (
        // Another limit may still be cached, and these are the way back to it.
        <Block title="Runs" right={limitRail} />
      ) : (
        <SheetSkeleton label="Loading the runs" />
      )}
      <PipelineChecks pipeline={name} />
      {query.data && <RunsTable runs={query.data.runs} now={now} />}
    </Page>
  )
}

function LimitRail({ limit, onChange }: { limit: Limit; onChange: (size: Limit) => void }) {
  return <Rail label="How many runs" options={LIMITS.map((size) => ({ key: size, label: String(size) }))} value={limit} onChange={onChange} />
}

function categoryLabel(key: string): string {
  return CATEGORIES.find((category) => category.key === key)?.label ?? key
}

/** What the registry says: where it writes, what fires it, what gates it. */
function Facts({ pipeline }: { pipeline: PipelineInfo }) {
  const gates: string[] = []
  if (pipeline.espn_gated) gates.push("waits for ESPN's scoring period to advance")
  if (pipeline.earliest_run_time_cst) gates.push(`not before ${pipeline.earliest_run_time_cst} CT`)
  // The API sends the window the gate uses, default resolved, for pre-game pipelines only.
  if (pipeline.pre_game_window_minutes != null) {
    gates.push(`${pipeline.pre_game_window_minutes} min before first tip-off`)
  }
  if (pipeline.allow_concurrent) gates.push("may run concurrently")

  const rows: Array<[string, string]> = [
    ["Writes", pipeline.target_table],
    ["Trigger", `POST ${pipeline.trigger_endpoint}${pipeline.accepts_date ? " · ?date=YYYY-MM-DD to backfill" : ""}`],
    ["Cron job", pipeline.cron_job ?? "none (manual)"],
    ["Depends on", pipeline.depends_on.length > 0 ? pipeline.depends_on.join(", ") : "—"],
    ["Gates", gates.length > 0 ? gates.join(" · ") : "—"],
  ]

  return (
    <Block title="Registry" note="what the pipeline registry says about it">
      <dl className={s.facts}>
        {rows.map(([label, value]) => (
          <div key={label} className={s.fact}>
            <dt className={s.factKey}>{label}</dt>
            <dd className={s.factVal}>{value}</dd>
          </div>
        ))}
      </dl>
    </Block>
  )
}

function SummaryTiles({ data: { runs, last_success_at: lastSuccessAt }, now }: { data: PipelineRuns; now: number }) {
  const summary = summarizeRuns(runs)
  const rate = summary.success_rate
  const rateTone: Tone = rate == null ? "quiet" : rate >= 0.9 ? "up" : rate >= 0.5 ? "warn" : "down"
  return (
    <Tiles
      tiles={[
        { label: "Runs", value: String(summary.total), note: summary.oldest_started_at ? `since ${formatCentral(summary.oldest_started_at)}` : "" },
        { label: "Success rate", value: formatRate(rate), tone: rateTone, note: `${summary.failed} failed${summary.not_ready > 0 ? ` · ${summary.not_ready} not ready` : ""}` },
        { label: "Median duration", value: formatDuration(summary.median_duration_seconds), note: summary.max_duration_seconds != null ? `max ${formatDuration(summary.max_duration_seconds)}` : "" },
        {
          label: "Last success",
          value: lastSuccessAt ? relativeTime(lastSuccessAt, now) : "never",
          tone: lastSuccessAt ? undefined : "down",
          note: lastSuccessAt ? formatCentral(lastSuccessAt) : "",
        },
      ]}
    />
  )
}

function RunsTable({ runs, now }: { runs: PipelineRun[]; now: number }) {
  return (
    <Block title="Runs" count={runs.length} note="newest first · Central time">
      {runs.length === 0 ? (
        <p className={s.empty}>No runs in the last 30 days.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "44rem" }}>
            <thead>
              <tr>
                <th scope="col">Started</th>
                <th scope="col">Status</th>
                <th scope="col" className={s.num}>Duration</th>
                <th scope="col" className={s.num}>Records</th>
                <th scope="col">Why</th>
              </tr>
            </thead>
            <tbody>
              {runs.map((run) => (
                <tr key={run.id}>
                  <td className={`${s.mono} ${s.nowrap} ${s.top}`}>
                    <span className={s.strong}>{formatCentralLong(run.started_at)}</span>
                    <span className={s.under}>{relativeTime(run.started_at, now)}</span>
                  </td>
                  <td className={s.top}>
                    <StatusBadge status={run.status} label={statusWord(run.status)} />
                  </td>
                  <td className={`${s.num} ${s.top}`}>{formatDuration(run.duration_seconds)}</td>
                  <td className={`${s.num} ${s.top}`}>{run.records_processed?.toLocaleString() ?? "—"}</td>
                  <td className={s.top}>
                    <Why run={run} />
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

/** The kind of error it was. The whole of it is in Sentry, and in the logs under the same id. */
function Why({ run }: { run: PipelineRun }) {
  if (!run.why) return <span className={s.muted}>—</span>
  if (run.status !== "failed") return run.why
  return (
    <>
      <span className={s.bad}>{run.why}</span>
      {run.why !== CUT_OFF && (
        <span className={s.under}>
          <a href={sentryHref(run)} target="_blank" rel="noreferrer" className={s.textLink}>
            Open in Sentry
          </a>
        </span>
      )}
    </>
  )
}
