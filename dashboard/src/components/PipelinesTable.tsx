import { ChevronRight } from "lucide-react"
import { Link } from "react-router"

import { Block, Chip } from "@/components/blocks"
import { RunNightButton } from "@/components/RunNightButton"
import { RunPipelineButton } from "@/components/RunPipelineButton"
import { FreshnessBadge, StateBadge } from "@/components/StateBadge"
import { daysBehind, needsALook, splitTable, type TableFreshness } from "@/lib/freshness"
import type { PipelineGroup, PipelineRow } from "@/lib/pipelineRows"
import { formatCentral, formatDay, formatDuration, relativeTime } from "@/lib/time"
import s from "./sheet.module.css"
import d from "./data.module.css"

const COLUMNS = [24, 11, 11, 8, 8, 19, 11, 8]

/**
 * Every pipeline with the table it writes, by when it runs. A group that is well is one line until it is opened; what
 * needs a look shows either way.
 */
export function PipelinesTable({ groups, open, onOpen, now }: {
  groups: PipelineGroup[]
  /** The groups that show all of theirs, by label. */
  open: readonly string[]
  onOpen: (open: string[]) => void
  now: number
}) {
  const all = groups.every((group) => open.includes(group.label))
  return (
    <Block
      title="Pipelines and what they write"
      count={groups.reduce((total, group) => total + group.rows.length, 0)}
      right={
        <button type="button" className={`${s.textLink} ${d.openAll}`} onClick={() => onOpen(all ? [] : groups.map((group) => group.label))}>
          {all ? "Close all" : "Open all"}
        </button>
      }
      text="A nightly table is behind once it misses a night that has settled, or for a pre-game one a day whose first game has tipped off. The others only show how far they run."
    >
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "60rem", tableLayout: "fixed" }}>
          <colgroup>
            {COLUMNS.map((width, i) => (
              <col key={i} style={{ width: `${width}%` }} />
            ))}
          </colgroup>
          <thead>
            <tr>
              <th scope="col">Pipeline</th>
              <th scope="col">State</th>
              <th scope="col">Last run</th>
              <th scope="col" className={s.num}>Took</th>
              <th scope="col" className={s.num}>Records</th>
              <th scope="col">Writes</th>
              <th scope="col">Runs through</th>
              <th scope="col" className={s.num}>
                <span className={s.srOnly}>Run</span>
              </th>
            </tr>
          </thead>
          {groups.map((group) => {
            const isOpen = open.includes(group.label)
            return (
              <tbody key={group.label}>
                <tr className={d.group}>
                  <th scope="rowgroup" colSpan={COLUMNS.length - 2}>
                    <button
                      type="button"
                      className={d.groupHead}
                      aria-expanded={isOpen}
                      onClick={() => onOpen(isOpen ? open.filter((label) => label !== group.label) : [...open, group.label])}
                    >
                      <ChevronRight size={13} className={d.groupArrow} aria-hidden />
                      <span className={d.groupName}>{group.label}</span>
                      <span className={d.groupCount}>{group.rows.length}</span>
                      {group.trouble.length > 0 ? (
                        <Chip tone="down">{group.trouble.length} to look at</Chip>
                      ) : (
                        group.known && <Chip tone="up">All well</Chip>
                      )}
                      <span className={d.groupNote}>
                        {group.description}
                        {group.known && ` · last run ${relativeTime(group.lastRunAt, now)}`}
                      </span>
                    </button>
                  </th>
                  <td colSpan={2} className={s.num}>{group.key === "post_game" && <RunNightButton />}</td>
                </tr>
                {(isOpen ? group.rows : group.trouble).map((row) => (
                  <Row key={row.pipeline.name} row={row} now={now} />
                ))}
              </tbody>
            )
          })}
        </table>
      </div>
    </Block>
  )
}

function Row({ row: { pipeline, state, tables }, now }: { row: PipelineRow; now: number }) {
  const { newest, last_success_at: lastSuccessAt = null, error_streak: streak = 0 } = pipeline.standing ?? {}
  const trouble = state === "failed" || state === "not_ready"
  return (
    <tr>
      <th scope="row" className={s.top}>
        <Link to={`/pipelines/${pipeline.name}`} className={s.nameLink}>
          {pipeline.display_name}
        </Link>
        <span className={s.under}>{pipeline.name}</span>
      </th>
      <td className={s.top}>
        <span className={s.chips}>
          <StateBadge state={state} />
          {streak > 1 && (
            <span className={`${s.mono} ${s.bad}`} title={`${streak} failed since it last went well`}>
              ×{streak}
            </span>
          )}
        </span>
      </td>
      <td className={`${s.mono} ${s.top}`} title={formatCentral(newest?.started_at)}>
        {relativeTime(newest?.started_at, now)}
        {trouble && (
          <span className={s.under} title={formatCentral(lastSuccessAt)}>
            {lastSuccessAt ? `went well ${relativeTime(lastSuccessAt, now)}` : "never went well"}
          </span>
        )}
      </td>
      <td className={`${s.num} ${s.top}`}>{formatDuration(newest?.duration_seconds)}</td>
      <td className={`${s.num} ${s.top}`}>{newest?.records_processed?.toLocaleString() ?? "—"}</td>
      <td className={s.top}>{tables.length > 0 ? tables.map((table) => <Written key={table.table} table={table} now={now} />) : <span className={s.muted}>—</span>}</td>
      <td className={s.top}>{tables.length > 0 ? tables.map((table) => <Through key={table.table} table={table} />) : null}</td>
      <td className={`${s.num} ${s.top}`}>
        <RunPipelineButton pipeline={pipeline} />
      </td>
    </tr>
  )
}

/** The tables by themselves, for while their pipelines can't be read: what needs a look first. */
export function TablesTable({ tables, now }: { tables: readonly TableFreshness[]; now: number }) {
  const inOrder = [...tables].sort((a, b) => Number(needsALook(b)) - Number(needsALook(a)))
  return (
    <Block title="Tables" count={tables.length}>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "40rem" }}>
          <thead>
            <tr>
              <th scope="col">Table</th>
              <th scope="col">Runs through</th>
              <th scope="col">Written by</th>
            </tr>
          </thead>
          <tbody>
            {inOrder.map((table) => (
              <tr key={table.table}>
                <th scope="row">
                  <Written table={table} now={now} />
                </th>
                <td>
                  <Through table={table} />
                </td>
                <td>
                  {table.pipelines.map((pipeline) => (
                    <Link key={pipeline.name} to={`/pipelines/${pipeline.name}`} className={`${s.textLink} ${d.line}`}>
                      {pipeline.display_name}
                    </Link>
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/** One table: its name, and in the tooltip how large it is and when it was last written. */
function Written({ table, now }: { table: TableFreshness; now: number }) {
  const { schema, name } = splitTable(table.table)
  const rows = table.rows_estimate == null ? null : `about ${table.rows_estimate.toLocaleString("en-US")} rows`
  const written = table.latest_written_at ? `last written ${relativeTime(table.latest_written_at, now)}` : null
  return (
    <span className={`${s.mono} ${d.line}`} title={[table.table, rows, written].filter(Boolean).join(" · ")}>
      <span className={s.muted}>{schema}.</span>
      {name}
    </span>
  )
}

/** The last day it has. A table that needs a look says why, in words. */
function Through({ table }: { table: TableFreshness }) {
  const behind = daysBehind(table)
  return (
    <span className={`${s.mono} ${d.line}`} title={table.date_column ? `The latest ${table.date_column}` : "Its rows have no date"}>
      {table.date_column && table.latest_date ? <span className={s.strong}>{formatDay(table.latest_date)}</span> : !needsALook(table) && <span className={s.muted}>—</span>}
      {behind != null ? (
        <span className={s.bad} title={`Expected ${formatDay(table.expected_date)}`}>
          {" "}
          {behind}d behind
        </span>
      ) : (
        needsALook(table) && (
          <span title={table.error ?? undefined}>
            {" "}
            <FreshnessBadge state={table.state} />
          </span>
        )
      )}
    </span>
  )
}
