import { TriangleAlert } from "lucide-react"
import { Fragment, useState, type ReactNode } from "react"

import { Block, Choice, Notice, SearchBox, SheetSkeleton, Tiles, type TileSpec } from "@/components/blocks"
import { formatPercent } from "@/lib/availability"
import {
  barWidth,
  binLabel,
  describeGame,
  describePrice,
  formatLean,
  formatNumber,
  formatPlayed,
  formatSigned,
  groupSections,
  keptPrices,
  leanTone,
  leanWord,
  missOf,
  NIGHT_ORDERS,
  NIGHT_ROWS,
  nightPlayers,
  nightTop,
  orderedStats,
  priceLabel,
  statLabel,
  statusLabel,
  type ModelChanceBin,
  type ModelMeasure,
  type ModelNightDetail,
  type ModelNightPlayer,
  type ModelScorecard,
  type ModelStatusChances,
  type ModelStatusRole,
  type NightOrder,
} from "@/lib/model"
import { formatCentral, formatDay } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./sheet.module.css"
import m from "./model.module.css"

/** What has been wrong with the model for weeks, on a line that opens; nothing on the page when nothing has. */
export function Findings({ findings, days }: { findings: ModelScorecard["findings"]; days: number }) {
  if (findings.length === 0) return null
  return (
    <details className={m.findings}>
      <summary>
        <TriangleAlert size={14} aria-hidden />
        <span>
          Off for {Math.round(days / 7)} weeks: {findings.map((finding) => finding.title).join(" · ")}
        </span>
      </summary>
      <ul>
        {findings.map((finding) => (
          <li key={finding.key}>
            <span className={m.findingTitle}>{finding.title}</span>
            <span className={m.findingDetail}>{finding.detail}</span>
          </li>
        ))}
      </ul>
    </details>
  )
}

export function ModelTiles({ data }: { data: ModelScorecard }) {
  const { points, minutes, points_at_his_minutes: known, chance } = data
  const against = data.against_average.find((row) => row.key === "points")
  const tiles: TileSpec[] = [
    {
      label: "Average miss",
      value: points ? formatNumber(points.miss) : "—",
      note: known ? `points a line; ${formatNumber(known.miss)} had we known his minutes` : "points a line",
    },
    {
      label: "Runs high or low",
      value: points ? formatSigned(points.lean) : "—",
      tone: leanTone(points),
      note: points ? `${points.noise == null ? "" : `± ${points.noise.toFixed(1)} points, `}${leanWord(points)}` : undefined,
    },
    {
      label: "Minutes",
      value: minutes ? formatNumber(minutes.miss) : "—",
      note: minutes ? `average miss; ${formatLean(minutes)} on average` : undefined,
    },
    against
      ? {
          label: "Against season average",
          value: formatSigned(against.typical - against.average_typical, 2),
          tone: against.typical < against.average_typical ? "up" : "warn",
          note: `typical miss ${formatNumber(against.typical, 2)}, the average's ${formatNumber(against.average_typical, 2)}`,
        }
      : { label: "Against season average", value: "—", note: chance ? "nobody with five games yet" : undefined },
  ]
  return <Tiles tiles={tiles} />
}

/** What prices use for each injury status today: the newest fit in use, and the number set by hand where it has none. */
export function StatusBlock({ data, error }: { data: ModelStatusChances | undefined; error: Error | null }) {
  if (!data) {
    return (
      <Block title="By injury status">
        {error ? (
          <Notice>Could not load the chances by injury status: {error.message}</Notice>
        ) : (
          <SheetSkeleton label="Loading the chances by injury status" tiles={false} rows={3} />
        )}
      </Block>
    )
  }
  return (
    <Block title="By injury status" note={fitNote(data)} text={<StatusText data={data} />}>
      {error && <Notice>Could not refresh the chances by injury status: {error.message} Showing the last good data.</Notice>}
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "40rem" }}>
          <thead>
            <tr>
              <th scope="col">Status at 10 AM ET</th>
              <th scope="col" className={s.num}>Regulars</th>
              <th scope="col" className={s.num}>Played</th>
              <th scope="col" className={s.num}>Everybody else</th>
              <th scope="col" className={s.num}>Played</th>
              <th scope="col" className={s.num}>Set by hand</th>
            </tr>
          </thead>
          <tbody>
            {data.statuses.map((row) => (
              <tr key={row.status}>
                <th scope="row">{statusLabel(row.status)}</th>
                <RoleCells role={row.regulars} />
                <RoleCells role={row.others} />
                <td className={`${s.num} ${s.muted}`}>{formatPercent(row.hand_set)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function fitNote(data: ModelStatusChances): string {
  return data.fitted_on
    ? `fitted ${formatDay(data.fitted_on)} on ${data.dates} game days, ${formatDay(data.since)} to ${formatDay(data.until)}`
    : "set by hand: no fit is in use"
}

function StatusText({ data }: { data: ModelStatusChances }) {
  return (
    <>
      The chance to play that prices use for each status, fitted again every morning from how many players with it went on to
      play. A number in gray is the one set by hand: too few had the status, or he is out, which always counts as a miss.
      {data.brier_fitted != null && data.brier_hand_set != null && (
        <>
          {" "}
          On {data.test_players.toLocaleString()} players it had not seen, the fit's Brier score was {data.brier_fitted.toFixed(3)} and
          the hand-set numbers' {data.brier_hand_set.toFixed(3)} (0 is perfect, 0.25 is a coin flip).
        </>
      )}
      {data.passed_over && <> The fit of {formatDay(data.passed_over)} did worse than the hand-set numbers, so it isn't used.</>}
    </>
  )
}

function RoleCells({ role }: { role: ModelStatusRole }) {
  return (
    <>
      <td className={`${s.num} ${role.fitted ? "" : s.muted}`}>{formatPercent(role.chance)}</td>
      <td className={`${s.num} ${s.muted}`}>{formatPlayed(role)}</td>
    </>
  )
}

export function ChanceBlock({ data }: { data: ModelScorecard }) {
  const chance = data.chance
  if (!chance) return null
  return (
    <Block
      title="Chance to play"
      count={chance.players.toLocaleString()}
      note="players whose team played"
      text={
        <>
          How often players given each chance to play did. Over everyone we said {formatPercent(chance.said, 1)} and{" "}
          {formatPercent(chance.played, 1)} played; the Brier score is {chance.brier.toFixed(3)} (0 is perfect, 0.25 is a coin flip).
        </>
      }
    >
      <div className={`${s.bleed} ${m.viz}`}>
        <table className={s.table} style={{ minWidth: "44rem" }}>
          <thead>
            <tr>
              <th scope="col">Chance we gave</th>
              <th scope="col" className={s.num}>Players</th>
              <th scope="col" className={s.num}>Said</th>
              <th scope="col" className={s.num}>Played</th>
              <th scope="col" className={s.num}>Gap</th>
              <th scope="col" className={m.trackCell}>
                <span className={s.legend}>
                  <span>
                    <span className={m.keySaid} aria-hidden /> Said
                  </span>
                  <span>
                    <span className={m.keyPlayed} aria-hidden /> Played
                  </span>
                </span>
              </th>
            </tr>
          </thead>
          <tbody>
            {data.chance_bins.map((bin) => (
              <tr key={bin.from_chance}>
                <th scope="row" className={s.nowrap}>{binLabel(bin)}</th>
                <td className={s.num}>{bin.players.toLocaleString()}</td>
                <td className={s.num}>{formatPercent(bin.said, 1)}</td>
                <td className={s.num}>{formatPercent(bin.played, 1)}</td>
                <td className={`${s.num} ${bin.clear ? s.warn : ""}`}>{formatSigned((bin.said - bin.played) * 100)}</td>
                <td>
                  <Track bin={bin} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/** The row's two numbers on one 0 to 100% track; the numbers beside it say the same, so it is hidden from readers. */
function Track({ bin }: { bin: ModelChanceBin }) {
  const at = (share: number) => `${share * 100}%`
  return (
    <span className={m.track} aria-hidden>
      <span className={m.trackGap} style={{ left: at(Math.min(bin.said, bin.played)), width: at(Math.abs(bin.said - bin.played)) }} />
      <span className={m.trackSaid} style={{ left: at(bin.said) }} />
      <span className={m.trackPlayed} style={{ left: at(bin.played) }} />
    </span>
  )
}

function LeanCell({ measure, digits = 1 }: { measure: ModelMeasure | null | undefined; digits?: number }) {
  return <td className={`${s.num} ${measure?.clear ? s.warn : ""}`}>{formatLean(measure, digits)}</td>
}

const LEAN_NOTE = "± is how far luck alone could move it; colored when it is past twice that"

export function GroupsBlock({ data }: { data: ModelScorecard }) {
  return (
    <Block title="Who it misses on" note={LEAN_NOTE}>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "48rem" }}>
          <thead>
            <tr>
              <th scope="col">Players</th>
              <th scope="col" className={s.num}>Lines</th>
              <th scope="col" className={s.num}>Average miss</th>
              <th scope="col" className={s.num}>High or low</th>
              <th scope="col" className={s.num}>Minutes high or low</th>
              <th scope="col" className={s.num}>Said to play</th>
              <th scope="col" className={s.num}>Played</th>
            </tr>
          </thead>
          <tbody>
            {groupSections(data.groups).map((section) => (
              <Fragment key={section.by}>
                <tr className={m.section}>
                  <th scope="colgroup" colSpan={7}>{section.label}</th>
                </tr>
                {section.rows.map(({ key, label, group }) => (
                  <tr key={key}>
                    <th scope="row" className={s.nowrap}>{label}</th>
                    <td className={s.num}>{(group.points?.lines ?? 0).toLocaleString()}</td>
                    <td className={s.num}>{formatNumber(group.points?.miss)}</td>
                    <LeanCell measure={group.points} />
                    <LeanCell measure={group.minutes} />
                    <td className={s.num}>{formatPercent(group.chance.said, 1)}</td>
                    <td className={`${s.num} ${group.chance.clear ? s.warn : ""}`}>{formatPercent(group.chance.played, 1)}</td>
                  </tr>
                ))}
              </Fragment>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

export function StatsBlock({ data }: { data: ModelScorecard }) {
  return (
    <Block title="Stat by stat" note={LEAN_NOTE}>
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "36rem" }}>
          <thead>
            <tr>
              <th scope="col">Stat</th>
              <th scope="col" className={s.num}>Said a line</th>
              <th scope="col" className={s.num}>Happened</th>
              <th scope="col" className={s.num}>High or low</th>
              <th scope="col" className={s.num}>Average miss</th>
            </tr>
          </thead>
          <tbody>
            {orderedStats(data.stats).map((stat) => (
              <tr key={stat.key}>
                <th scope="row">{statLabel(stat.key)}</th>
                <td className={s.num}>{formatNumber(stat.said, 2)}</td>
                <td className={s.num}>{formatNumber(stat.had, 2)}</td>
                <LeanCell measure={stat} digits={2} />
                <td className={s.num}>{formatNumber(stat.miss, 2)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

/** One night: what that morning's row said of each player, and what he did. */
export function NightBlock({
  data,
  error,
  stale,
  search,
  order,
  onOpen,
  onSearch,
  onOrder,
}: {
  data: ModelNightDetail | undefined
  error: Error | null
  /** Another night's players, on screen while this one's load. */
  stale: boolean
  search: string
  order: NightOrder
  onOpen: (night: string) => void
  onSearch: (search: string) => void
  onOrder: (order: NightOrder) => void
}) {
  // Every player of the night asked for; another night starts short again
  const [all, setAll] = useState<string | null>(null)
  const title = "One night"
  if (!data) {
    return (
      <Block title={title}>
        {error ? <Notice>Could not load the night: {error.message}</Notice> : <SheetSkeleton label="Loading the night" tiles={false} rows={5} />}
      </Block>
    )
  }
  const open = all === data.game_date
  const searching = search.trim() !== ""
  const found = nightPlayers(data.players, search, order)
  // A search shows everyone it finds: a team is more than the first dozen
  const rows = open || searching ? found : found.slice(0, NIGHT_ROWS)
  const played = data.players.filter((player) => player.had_points != null).length
  // One scale for the whole night, so a bar means the same whoever is on screen
  const top = nightTop(data.players)
  const step = (night: string | null, label: string): ReactNode => (
    <button type="button" className={dk.btn} disabled={night === null} onClick={() => night && onOpen(night)}>
      {label}
    </button>
  )
  return (
    <Block
      title={title}
      count={formatDay(data.game_date)}
      note={searching ? `${found.length} of ${data.players.length} players` : `${played} played of ${data.players.length}`}
      right={
        <>
          {step(data.previous, "Earlier")}
          {step(data.next, "Later")}
        </>
      }
      text={
        keptPrices(data.players)
          ? "Fantasy points if he played: what we said that morning, each time the price moved by a point or his chance to play by 5% before his game, and what he had. The order goes by the last price. A player who sat has no miss."
          : "Fantasy points if he played: what we said that morning, and what he had. Later prices were not kept for this night. A player who sat has no miss."
      }
    >
      {error && <Notice>Could not load the night: {error.message} Showing {formatDay(data.game_date)}.</Notice>}
      <div className={m.controls}>
        <SearchBox label="Search the night's players" placeholder="Name, or a team code" value={search} onChange={onSearch} />
        <Choice label="Order by" options={NIGHT_ORDERS} value={order} onChange={onOrder} />
      </div>
      <div className={`${m.viz} ${stale ? m.stale : ""}`}>
        <div className={`${m.barRow} ${m.barHead}`} aria-hidden>
          <span className={m.barKeys}>
            <span>
              <span className={m.keyColumn} /> Said
            </span>
            <span>
              <span className={m.keyDid} /> Did
            </span>
          </span>
          <span className={m.barNum}>Points</span>
          <span className={m.barNum}>Miss</span>
          <span className={m.barNum}>Min</span>
          <span className={m.barNum}>Chance</span>
        </div>
        <ul className={m.players}>
          {rows.map((player) => (
            <PlayerBars key={player.player_id} player={player} top={top} />
          ))}
        </ul>
        {rows.length === 0 && <p className={s.empty}>{searching ? "Nobody matches." : "Nobody had a game."}</p>}
      </div>
      {!searching && data.players.length > NIGHT_ROWS && (
        <button type="button" className={dk.btn} style={{ marginTop: 12 }} onClick={() => setAll(open ? null : data.game_date)}>
          {open ? "Show fewer" : `Show all ${data.players.length}`}
        </button>
      )}
    </Block>
  )
}

/** A player's night: a bar for each price we had on it, oldest first, then one for what he did. */
function PlayerBars({ player, top }: { player: ModelNightPlayer; top: number }) {
  return (
    <li className={m.player}>
      <span className={m.playerName}>
        {player.name}
        {player.team && <span className={s.under}>{player.team}</span>}
      </span>
      <ul className={m.bars}>
        {player.prices.map((price, i) => (
          <li key={price.at ?? "morning"} className={m.barRow} aria-label={describePrice(price, i, player)}>
            <span className={m.barLabel} title={price.at ? formatCentral(price.at) : undefined}>
              {priceLabel(price, i)}
            </span>
            <Bar value={price.points} top={top} />
            <span className={m.barNum}>{formatNumber(price.points)}</span>
            <span className={m.barNum}>{formatSigned(missOf(price, player))}</span>
            <span className={m.barNum}>{formatNumber(price.minutes, 0)}</span>
            <span className={m.barNum}>{formatPercent(price.chance)}</span>
          </li>
        ))}
        <li className={m.barRow} data-did aria-label={describeGame(player)}>
          <span className={m.barLabel}>{player.had_points == null ? "Sat" : "Did"}</span>
          {player.had_points == null ? <span className={m.bar} /> : <Bar value={player.had_points} top={top} />}
          <span className={m.barNum}>{formatNumber(player.had_points, 0)}</span>
          <span className={m.barNum} />
          <span className={m.barNum}>{formatNumber(player.had_minutes, 0)}</span>
          <span className={m.barNum} />
        </li>
      </ul>
    </li>
  )
}

function Bar({ value, top }: { value: number; top: number }) {
  return (
    <span className={m.bar}>
      <span className={m.barFill} style={{ width: `${barWidth(value, top)}%` }} />
    </span>
  )
}
