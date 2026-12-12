import { Block, Notice, SheetSkeleton, Tiles, type TileSpec } from "@/components/blocks"
import { formatPercent } from "@/lib/availability"
import {
  formatBrier,
  formatChance,
  formatPlayed,
  READ_LABELS,
  READ_PHRASES,
  statusLabel,
  type StatusChance,
  type StatusChanceCheck,
  type StatusChanceRead,
  type StatusChances,
  type StatusGroup,
} from "@/lib/statusChances"
import { formatDay } from "@/lib/time"
import s from "@/components/sheet.module.css"

const TITLE = "Chance by status"

/**
 * Pricing step 8a, in shadow: how often a player given each injury status went
 * on to play, at 10 AM ET and at the tip, against the fixed table every price
 * caps his chance by. Fitted for everyone, for regulars and for the rest, then
 * checked on the later dates after a fit on the earlier ones. No price reads it.
 */
export function StatusChancesBlocks({ data, error }: { data: StatusChances | undefined; error: Error | null }) {
  if (!data) {
    return (
      <Block title={TITLE} text={intro()}>
        {error ? (
          <Notice>Could not load the chances by status: {error.message}</Notice>
        ) : (
          <SheetSkeleton label="Loading the chances by status" tiles={false} rows={3} />
        )}
      </Block>
    )
  }
  if (!data.available) {
    return (
      <Block title={TITLE} text={intro(data)}>
        {error && <Notice>Could not refresh the chances by status: {error.message}</Notice>}
        <p className={s.empty}>
          No graded players in the last {data.days} days. A date counts once both ESPN sources read it before its first
          tip and its games' lines are in.
        </p>
      </Block>
    )
  }
  return (
    <>
      <Block title={TITLE} count={data.dates} note={`graded dates in the last ${data.days} days`} text={intro(data)}>
        {error && <Notice>Could not refresh the chances by status: {error.message} Showing the last good data.</Notice>}
        <CheckTiles data={data} />
      </Block>
      {data.reads.map((read) => (
        <ReadBlock key={read.read} read={read} />
      ))}
    </>
  )
}

function intro(data?: StatusChances) {
  const role = data
    ? `${data.role_games} or more games in the ${data.role_days} days before the date, at ${data.role_minutes} or more minutes a game`
    : "a few games of real minutes in the weeks before the date"
  const prior = data ? data.prior : 4
  return (
    <>
      In shadow: no price reads this. Every price caps a player's chance of his next game by his verdict, from a fixed
      table set by hand on purpose to be cautious. This is how often a player given each verdict went on to play, read at
      10 AM ET and at the tip. A regular is a player with {role}. Fitted is the share who played, pulled toward the
      fixed chance as if it had {prior} games behind it. The check fits on the earlier two thirds of the dates and scores
      on the rest by Brier score (lower is better; 0.25 is a coin flip).
    </>
  )
}

function CheckTiles({ data }: { data: StatusChances }) {
  const tiles: TileSpec[] = data.reads.map((read) => checkTile(read))
  tiles.push({
    label: "Gate",
    value: data.gate_met ? "Met" : "Not met",
    tone: data.gate_met ? "up" : "warn",
    note: "fitted by status and role beats the fixed table at both reads",
  })
  return <Tiles tiles={tiles} />
}

function checkTile(read: StatusChanceRead): TileSpec {
  const c = read.check
  if (!c.test_since) {
    return { label: READ_LABELS[read.read], value: "—", note: "not enough dates yet to hold any out" }
  }
  return {
    label: READ_LABELS[read.read],
    value: formatBrier(c.brier_role),
    tone: c.beats_fixed ? "up" : "warn",
    note: `fixed ${formatBrier(c.brier_fixed)}, by status alone ${formatBrier(c.brier_status)}, on ${c.test_players.toLocaleString()} players`,
  }
}

/** Each read splits its own dates: a date can have players graded at the tip and none at 10 AM. */
function splitNote(check: StatusChanceCheck): string {
  return check.test_since
    ? `graded players · fitted on ${formatDay(check.fit_since)} to ${formatDay(check.fit_until)}, checked on ${formatDay(check.test_since)} to ${formatDay(check.test_until)}`
    : "graded players · not enough dates yet to hold any out"
}

function ReadBlock({ read }: { read: StatusChanceRead }) {
  const graded = read.statuses.reduce((sum, row) => sum + row.everyone.players, 0)
  return (
    <Block title={`${TITLE} ${READ_PHRASES[read.read]}`} count={graded} note={splitNote(read.check)}>
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">Verdict</th>
              <th scope="col" className={s.num}>Fixed</th>
              <th scope="col" className={s.num}>Everyone played</th>
              <th scope="col" className={s.num}>Share</th>
              <th scope="col" className={s.num}>Regulars played</th>
              <th scope="col" className={s.num}>Fitted</th>
              <th scope="col" className={s.num}>Others played</th>
              <th scope="col" className={s.num}>Fitted</th>
            </tr>
          </thead>
          <tbody>
            {read.statuses.map((row) => (
              <StatusRow key={row.status} row={row} />
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function StatusRow({ row }: { row: StatusChance }) {
  return (
    <tr>
      <th scope="row">{statusLabel(row.status)}</th>
      <td className={s.num}>{formatChance(row.fixed)}</td>
      <td className={s.num}>{formatPlayed(row.everyone)}</td>
      <td className={s.num}>{formatPercent(row.everyone.share)}</td>
      <td className={s.num}>{formatPlayed(row.regulars)}</td>
      <Fitted group={row.regulars} fixed={row.fixed} />
      <td className={s.num}>{formatPlayed(row.others)}</td>
      <Fitted group={row.others} fixed={row.fixed} />
    </tr>
  )
}

/** A fitted chance, marked when the players say the fixed one is far off. */
function Fitted({ group, fixed }: { group: StatusGroup; fixed: number | null | undefined }) {
  const far = fixed != null && group.fitted != null && group.players >= 10 && Math.abs(group.fitted - fixed) >= 0.15
  return (
    <td className={`${s.num} ${far ? s.bad : group.players === 0 ? s.muted : ""}`}>
      {group.fitted == null ? "—" : formatChance(group.fitted)}
    </td>
  )
}
