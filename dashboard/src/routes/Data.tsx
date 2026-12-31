import { Block, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton, Tiles } from "@/components/blocks"
import { Checks } from "@/components/Checks"
import { JobsTable } from "@/components/JobsTable"
import { PipelinesTable, TablesTable } from "@/components/PipelinesTable"
import { RunChecksButton } from "@/components/RunChecksButton"
import { SchedulerTimeline } from "@/components/SchedulerTimeline"
import { usePageContext } from "@/components/shell/pageContext"
import { STATUS_REFETCH_MS, useDashboardStatus } from "@/hooks/useDashboardStatus"
import { useFreshness } from "@/hooks/useFreshness"
import { useNow } from "@/hooks/useNow"
import { useOpenAt } from "@/hooks/useOpenAt"
import { useStandings } from "@/hooks/usePipelineRuns"
import { useQualityOverview, useQualityRun } from "@/hooks/useQuality"
import { schedulerWindow, useSchedulerRuns } from "@/hooks/useSchedulerRuns"
import { useViewParams } from "@/hooks/useViewParams"
import { describeSeason, summarizeFreshness, type FreshnessData } from "@/lib/freshness"
import { pipelineGroups } from "@/lib/pipelineRows"
import { summarize, type PipelineHealth } from "@/lib/pipelines"
import { parseQualityLimit, summarizeLatest, type QualityOverview } from "@/lib/quality"
import { formatDay, relativeTime } from "@/lib/time"
import { DEFAULT_RANGE, parseRange } from "@/lib/timeline"

/** Where a link to the checks leads (/quality, which was a page of its own). */
export const CHECKS = "checks"

/**
 * The data from the outside in: the pipelines that bring it, the tables they fill, the jobs that start them and the
 * checks on what came. Each part has its own answer, so one that fails leaves the others standing; how the pipelines, the
 * jobs and the checks went is moxie's. What is open, the scheduler's range and how many runs of the checks live in the URL.
 */
export function Data() {
  usePageContext("Data")
  const [params, update] = useViewParams()
  const range = parseRange(params.get("scheduler"))
  const limit = parseQualityLimit(params.get("runs"))
  const open = (params.get("open") ?? "").split(",").filter(Boolean)
  const status = useDashboardStatus()
  const standings = useStandings()
  const freshness = useFreshness()
  const quality = useQualityOverview(limit)
  const latest = quality.data?.runs[0]
  const found = useQualityRun(latest && latest.failed_checks > 0 ? latest.run_id : undefined)
  const runs = useSchedulerRuns(range.hours)
  const now = useNow()
  // What a pipeline is and its Run button don't wait for how it went
  const pipelines = status.data?.pipelines.map((one): PipelineHealth => ({ ...one, standing: standings.data && (standings.data[one.name] ?? null) }))
  const loading = !pipelines && !status.isError
  useOpenAt(CHECKS, !loading && !freshness.isPending && quality.data !== undefined)

  const parts = [
    ["the pipelines", status],
    ["how they went", standings],
    ["the tables", freshness],
    ["the checks", quality],
    ["what the checks found", found],
  ] as const
  const missing = parts.filter(([, { error }]) => error)

  return (
    <Page>
      <Head
        title="Data"
        sub="The pipelines and what they bring in, the jobs that start them, and the checks on what came."
        meta={freshness.data && <SeasonLine data={freshness.data} />}
        actions={
          <>
            <RunChecksButton />
            <RefreshNote updatedAt={status.dataUpdatedAt} fetching={status.isFetching} now={now} intervalMs={STATUS_REFETCH_MS} />
          </>
        }
      />

      {missing.map(([what, { data, error }]) => (
        <Notice key={what}>
          Could not refresh {what}: {error?.message}
          {data && " Showing the last good data."}
        </Notice>
      ))}

      {loading ? (
        <SheetSkeleton label="Loading the pipelines" />
      ) : (
        <>
          <Totals pipelines={pipelines} freshness={freshness.data} quality={quality.data} now={now} />
          {pipelines ? (
            <PipelinesTable
              groups={pipelineGroups(pipelines, freshness.data?.tables ?? [])}
              open={open}
              onOpen={(labels) => update("open", labels.join(","), "")}
              now={now}
            />
          ) : (
            freshness.data && <TablesTable tables={freshness.data.tables} now={now} />
          )}
          <SchedulerTimeline
            now={now}
            range={range}
            onRangeChange={(next) => update("scheduler", next.key, DEFAULT_RANGE.key)}
            {...schedulerWindow(range, runs)}
          />
        </>
      )}
      <div id={CHECKS}>
        {quality.data ? (
          <Checks
            data={quality.data}
            failed={found.data?.checks.filter((check) => check.status !== "passed") ?? []}
            limit={limit}
            onLimit={(size) => update("runs", String(size), "20")}
            now={now}
          />
        ) : (
          !quality.error && (
            <Block title="Checks on the data">
              <SheetSkeleton label="Loading the checks" tiles={false} rows={4} />
            </Block>
          )
        )}
      </div>
      {status.data && status.data.recent_jobs.length > 0 && <JobsTable jobs={status.data.recent_jobs} now={now} />}
    </Page>
  )
}

/** What the tables are judged against. */
function SeasonLine({ data }: { data: FreshnessData }) {
  return (
    <>
      <span>{describeSeason(data)}</span>
      <Sep />
      <span title="The ET calendar date">today {formatDay(data.today)}</span>
    </>
  )
}

function Totals({ pipelines: all, freshness, quality, now }: { pipelines?: PipelineHealth[]; freshness?: FreshnessData; quality?: QualityOverview; now: number }) {
  const pipelines = all && summarize(all)
  const known = pipelines && all.every(({ standing }) => standing !== undefined)
  const tables = freshness && summarizeFreshness(freshness.tables)
  // A table that can't be read needs a look as much as one that is behind
  const behind = tables ? tables.stale + tables.error + tables.empty : 0
  const checks = quality && summarizeLatest(quality.checks)
  const latest = quality?.runs[0]
  return (
    <Tiles
      tiles={[
        {
          label: "Pipelines",
          value: known ? `${pipelines.total - pipelines.failing} of ${pipelines.total}` : "—",
          tone: !known ? "quiet" : pipelines.failing > 0 ? "down" : "up",
          note: known ? (pipelines.failing > 0 ? `${pipelines.failing} failing` : "none failing") : undefined,
        },
        {
          label: "Tables",
          value: tables ? (behind > 0 ? `${behind} behind` : "on time") : "—",
          tone: behind > 0 ? "down" : tables && tables.fresh > 0 ? "up" : "quiet",
          note: tables && `${tables.fresh} fresh, of ${tables.total}`,
        },
        {
          label: "Checks",
          value: checks && latest ? `${checks.passed} of ${checks.total}` : "—",
          tone: !checks || !latest ? "quiet" : checks.criticalFailing > 0 ? "down" : checks.passed < checks.total ? "warn" : "up",
          note: latest ? `ran ${relativeTime(latest.started_at, now)}` : quality && "never ran",
        },
        { label: "Running now", value: pipelines?.running ?? "—", tone: pipelines && pipelines.running > 0 ? "live" : "quiet", note: pipelines?.running === 1 ? "pipeline" : "pipelines" },
      ]}
    />
  )
}
