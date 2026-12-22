import { TriangleAlert } from "lucide-react"
import { Fragment, useState, type ReactNode } from "react"

import { Block, Notice, SheetSkeleton, Tiles, type TileSpec } from "@/components/blocks"
import { ModelChart } from "@/components/ModelChart"
import { formatPercent } from "@/lib/availability"
import {
  binLabel,
  formatLean,
  formatNumber,
  formatSigned,
  groupSections,
  leanTone,
  leanWord,
  missOf,
  NIGHT_ROWS,
  orderedStats,
  statLabel,
  type ModelChanceBin,
  type ModelMeasure,
  type ModelNightDetail,
  type ModelScorecard,
} from "@/lib/model"
import { formatDay } from "@/lib/time"
import dk from "@/desk/desk.module.css"
import s from "./sheet.module.css"
import m from "./model.module.css"

/** What has been wrong with the model for long enough to call out. Read off the last four weeks, whatever the page shows. */
export function FindingsBlock({ data }: { data: ModelScorecard }) {
  const weeks = Math.round(data.finding_days / 7)
  return (
    <Block
      title="Needs a look"
      count={data.findings.length}
      countTone={data.findings.length > 0 ? "warn" : undefined}
      note={`over the last ${weeks} weeks, and too large to be luck`}
    >
      {data.findings.length === 0 ? (
        <p className={s.empty}>Nothing that has lasted. One bad night says next to nothing, so it is not listed here.</p>
      ) : (
        <ul className={m.findings}>
          {data.findings.map((finding) => (
            <li key={finding.key} className={m.finding}>
              <TriangleAlert size={14} aria-hidden />
              <span>
                <span className={m.findingTitle}>{finding.title}</span>
                <span className={m.findingDetail}>{finding.detail}</span>
              </span>
            </li>
          ))}
        </ul>
      )}
    </Block>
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

export function NightsBlock({ data, open, onOpen }: { data: ModelScorecard; open: string | null; onOpen: (night: string) => void }) {
  return (
    <Block
      title="Night by night"
      count={data.nights}
      note="points a line, said less happened"
      text="A column is one night, and mostly luck: about 150 lines land a point either side of the truth. The line is the four weeks ending that night, which is what to read. Pick a night to list its players below."
    >
      <ModelChart nights={data.by_night} open={open} onOpen={onOpen} />
    </Block>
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
  onOpen,
}: {
  data: ModelNightDetail | undefined
  error: Error | null
  /** Another night's players, on screen while this one's load. */
  stale: boolean
  onOpen: (night: string) => void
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
  const rows = open ? data.players : data.players.slice(0, NIGHT_ROWS)
  const played = data.players.filter((player) => player.had_points != null).length
  const step = (night: string | null, label: string): ReactNode => (
    <button type="button" className={dk.btn} disabled={night === null} onClick={() => night && onOpen(night)}>
      {label}
    </button>
  )
  return (
    <Block
      title={title}
      count={formatDay(data.game_date)}
      note={`${played} played of ${data.players.length} · that morning's lines`}
      right={
        <>
          {step(data.previous, "Earlier")}
          {step(data.next, "Later")}
        </>
      }
      text="The widest misses first, then the players who sat, the surest to play first."
    >
      {error && <Notice>Could not load the night: {error.message} Showing {formatDay(data.game_date)}.</Notice>}
      <div className={`${s.bleed} ${stale ? m.stale : ""}`}>
        <table className={s.table} style={{ minWidth: "44rem" }}>
          <thead>
            <tr>
              <th scope="col">Player</th>
              <th scope="col" className={s.num}>Chance</th>
              <th scope="col" className={s.num}>Minutes said</th>
              <th scope="col" className={s.num}>Played</th>
              <th scope="col" className={s.num}>Points said</th>
              <th scope="col" className={s.num}>Had</th>
              <th scope="col" className={s.num}>High or low</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((player) => (
              <tr key={player.player_id}>
                <th scope="row" className={s.nowrap}>
                  {player.name}
                  {player.team && <span className={s.under}>{player.team}</span>}
                </th>
                <td className={s.num}>{formatPercent(player.chance)}</td>
                <td className={s.num}>{formatNumber(player.minutes)}</td>
                <td className={`${s.num} ${player.had_minutes == null ? s.muted : ""}`}>
                  {player.had_minutes == null ? "sat" : formatNumber(player.had_minutes, 0)}
                </td>
                <td className={s.num}>{formatNumber(player.points)}</td>
                <td className={s.num}>{formatNumber(player.had_points, 0)}</td>
                <td className={s.num}>{formatSigned(missOf(player))}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {data.players.length > NIGHT_ROWS && (
        <button type="button" className={dk.btn} style={{ marginTop: 12 }} onClick={() => setAll(open ? null : data.game_date)}>
          {open ? "Show fewer" : `Show all ${data.players.length}`}
        </button>
      )}
    </Block>
  )
}
