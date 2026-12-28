import type { ReactNode } from "react"

import { Block, Chip, Choice, Notice, SheetSkeleton, Tiles } from "@/components/blocks"
import { formatLead, formatPercent, type Days } from "@/lib/availability"
import {
  AGREEMENTS,
  decided,
  formatUsd,
  GRADES,
  newsSourceLabel,
  READINGS_SHOWS,
  shownReadings,
  type Grade,
  type NewsClaimCall,
  type NewsClaimsScorecard,
  type NewsClaimsSummary,
  type NewsClaimTally,
  type ReadingsShow,
} from "@/lib/newsClaims"
import { formatChance } from "@/lib/statusChances"
import { formatDay } from "@/lib/time"
import s from "@/components/sheet.module.css"

const TITLE = "News claims"

/**
 * The news reader, graded: what Jev (a decision model) read each stored news
 * item as saying about a player's next game, against who played, against our
 * own text reader and against the NBA's injury report. The grading is the same
 * with the reader live (a claim moves the player's verdict) or in shadow; the
 * intro says which it is (`summary.live`).
 *
 * `days` is the window the page asks for. While it loads, `data` can still be
 * another window's scorecard, and the head says whose counts these are. `right`
 * is the page's window choice, given when no block above this one carries it.
 */
export function NewsClaimsBlocks({
  data,
  days,
  error,
  show,
  onShow,
  right,
}: {
  data: NewsClaimsScorecard | undefined
  days: Days
  error: Error | null
  show: ReadingsShow
  onShow: (value: ReadingsShow) => void
  right?: ReactNode
}) {
  if (!data) {
    return (
      <Block title={TITLE} text={intro()} right={right}>
        {error ? (
          <Notice>Could not load the news claims: {error.message}</Notice>
        ) : (
          <SheetSkeleton label="Loading the news claims" tiles={false} rows={3} />
        )}
      </Block>
    )
  }
  if (!data.available) {
    return (
      <Block title={TITLE} text={intro(data.summary)} right={right}>
        {error && <Notice>Could not refresh the news claims: {error.message}</Notice>}
        <p className={s.empty}>
          No news readings about the last {data.days} days. The reader stores one after each news tick that brings an
          injury, availability or lineup note about a player with a game ahead.
        </p>
      </Block>
    )
  }
  const summary = data.summary
  // Another window's scorecard, kept on screen until the one asked for lands
  const other = data.days === Number(days) ? "" : `the last ${data.days} days, while the last ${days} load · `
  return (
    <>
      <Block
        title={TITLE}
        count={summary.claims}
        note={`${other}in ${summary.readings.toLocaleString()} readings · ${formatUsd(summary.cost_usd)} asked · ${formatUsd(summary.month_spent_usd)} of ${formatUsd(summary.month_cap_usd)} this month`}
        text={intro(summary)}
        right={right}
      >
        {error && <Notice>Could not refresh the news claims: {error.message} Showing the last good data.</Notice>}
        <ClaimTiles summary={summary} />
        <AgreementTable summary={summary} />
      </Block>
      <WordsBlock summary={summary} />
      <FloorsBlock summary={summary} />
      <SourcesBlock summary={summary} />
      <ReadingsBlock data={data} show={show} onShow={onShow} />
    </>
  )
}

function intro(summary?: NewsClaimsSummary) {
  const floors = summary
    ? `at least ${summary.states_min} that the note gives the game a status, and at least ${summary.status_min} on which`
    : "sure enough that the note gives the game a status, and sure enough which"
  return (
    <>
      {standing(summary)} Jev, a decision model, is asked what each stored injury, availability and
      lineup note says about the player's next game, and this is where its answers are graded. A claim is a status Jev
      was sure of: {floors}. Right means he did what the word leans toward: out and doubtful sit, probable and available
      play. Questionable leans neither way, so it is never right or wrong. Our reader is the resolver's own text
      matching, run on the same words.
    </>
  )
}

/** Whether the claims move verdicts: said first, since it is what the grades are for. */
function standing(summary?: NewsClaimsSummary) {
  if (!summary) return ""
  return summary.live
    ? "Live: a claim about a game still ahead moves the player's verdict, until the NBA's report speaks."
    : "In shadow: nothing here moves a verdict."
}

function ClaimTiles({ summary }: { summary: NewsClaimsSummary }) {
  const jevOnly = summary.agreements.find((row) => row.agreement === "jev_only")
  const unmatched = summary.report_covered - summary.report_matched
  return (
    <Tiles
      tiles={[
        {
          label: "Jev right",
          value: formatPercent(summary.jev.accuracy),
          note: `${decided(summary.jev)} graded claims; ${summary.jev.pending} pending`,
        },
        {
          label: "Our reader right",
          value: formatPercent(summary.resolver.accuracy),
          note: `${decided(summary.resolver)} graded statuses; ${summary.resolver.pending} pending`,
        },
        {
          label: "Jev only",
          value: (jevOnly?.readings ?? 0).toLocaleString(),
          tone: jevOnly && jevOnly.jev.wrong > jevOnly.jev.right ? "warn" : undefined,
          note: `${jevOnly?.jev.right ?? 0} right, ${jevOnly?.jev.wrong ?? 0} wrong where our reader read nothing`,
        },
        {
          label: "Ahead of the report",
          value: `${summary.news_first} of ${summary.report_matched}`,
          note:
            summary.report_covered === 0
              ? "no claim yet about a date the NBA report was read for"
              : `median lead ${formatLead(summary.median_lead_minutes)}; ${unmatched} the report never matched`,
        },
      ]}
    />
  )
}

/** A count that only matters when it isn't 0. */
function Count({ value, tone }: { value: number; tone?: "good" | "bad" }) {
  return <td className={`${s.num} ${value > 0 && tone ? s[tone] : ""}`}>{value > 0 ? value.toLocaleString() : "—"}</td>
}

function TallyCells({ tally }: { tally: NewsClaimTally }) {
  return (
    <>
      <Count value={tally.right} tone="good" />
      <Count value={tally.wrong} tone="bad" />
    </>
  )
}

function AgreementTable({ summary }: { summary: NewsClaimsSummary }) {
  return (
    <div className={s.bleed}>
      <table className={s.table}>
        <thead>
          <tr>
            <th scope="col">Jev and our reader</th>
            <th scope="col" className={s.num}>Readings</th>
            <th scope="col" className={s.num}>Jev right</th>
            <th scope="col" className={s.num}>Jev wrong</th>
            <th scope="col" className={s.num}>Ours right</th>
            <th scope="col" className={s.num}>Ours wrong</th>
            <th scope="col">What it means</th>
          </tr>
        </thead>
        <tbody>
          {summary.agreements.map((row) => (
            <tr key={row.agreement}>
              <th scope="row">{AGREEMENTS[row.agreement].label}</th>
              <td className={s.num}>{row.readings.toLocaleString()}</td>
              <TallyCells tally={row.jev} />
              <TallyCells tally={row.resolver} />
              <td className={s.muted}>{AGREEMENTS[row.agreement].note}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function WordsBlock({ summary }: { summary: NewsClaimsSummary }) {
  return (
    <Block
      title="Claims by word"
      text="How often the players Jev gave each word went on to play. Graded leaves out the games not played yet. This is what a questionable claim is worth, and what the price of each word should follow."
    >
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">Word</th>
              <th scope="col" className={s.num}>Claims</th>
              <th scope="col" className={s.num}>Graded</th>
              <th scope="col" className={s.num}>Played</th>
              <th scope="col" className={s.num}>Share played</th>
            </tr>
          </thead>
          <tbody>
            {summary.words.map((word) => (
              <tr key={word.status}>
                <th scope="row">{word.status}</th>
                <td className={s.num}>{word.claims.toLocaleString()}</td>
                <td className={s.num}>{word.graded.toLocaleString()}</td>
                <td className={s.num}>{word.graded > 0 ? word.played.toLocaleString() : "—"}</td>
                <td className={s.num}>{formatPercent(word.play_share)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function FloorsBlock({ summary }: { summary: NewsClaimsSummary }) {
  return (
    <Block
      title="Claims by floor"
      text="What Jev's claims would have been had the reader asked it to be more or less sure that a note gives the game a status. Drawn from the stored answers, so nothing is asked again."
    >
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">Sure from</th>
              <th scope="col" className={s.num}>Claims</th>
              <th scope="col" className={s.num}>Right</th>
              <th scope="col" className={s.num}>Wrong</th>
              <th scope="col" className={s.num}>Right share</th>
            </tr>
          </thead>
          <tbody>
            {summary.floors.map((floor) => (
              <tr key={floor.states_min}>
                <th scope="row">
                  {floor.states_min.toFixed(2)}
                  {floor.current && <span className={s.under}>the reader's floor today</span>}
                </th>
                <td className={s.num}>{floor.claims.toLocaleString()}</td>
                <Count value={floor.right} tone="good" />
                <Count value={floor.wrong} tone="bad" />
                <td className={s.num}>{formatPercent(floor.accuracy)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function SourcesBlock({ summary }: { summary: NewsClaimsSummary }) {
  return (
    <Block title="Claims by source" count={summary.sources.length} text="Where the notes came from, most read first.">
      <div className={s.bleed}>
        <table className={s.table}>
          <thead>
            <tr>
              <th scope="col">Source</th>
              <th scope="col" className={s.num}>Readings</th>
              <th scope="col" className={s.num}>Jev claims</th>
              <th scope="col" className={s.num}>Jev right</th>
              <th scope="col" className={s.num}>Jev wrong</th>
              <th scope="col" className={s.num}>Ours read</th>
              <th scope="col" className={s.num}>Ours right</th>
              <th scope="col" className={s.num}>Ours wrong</th>
            </tr>
          </thead>
          <tbody>
            {summary.sources.map((row) => (
              <tr key={row.source}>
                <th scope="row">{newsSourceLabel(row.source)}</th>
                <td className={s.num}>{row.readings.toLocaleString()}</td>
                <td className={s.num}>{row.jev.read.toLocaleString()}</td>
                <TallyCells tally={row.jev} />
                <td className={s.num}>{row.resolver.read.toLocaleString()}</td>
                <TallyCells tally={row.resolver} />
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function GradeChip({ grade }: { grade: Grade | null }) {
  if (!grade) return <>—</>
  const { label, note, tone } = GRADES[grade]
  return (
    <Chip tone={tone ?? "quiet"} title={note}>
      {label}
    </Chip>
  )
}

function ReadingsBlock({
  data,
  show,
  onShow,
}: {
  data: NewsClaimsScorecard
  show: ReadingsShow
  onShow: (value: ReadingsShow) => void
}) {
  const rows = shownReadings(data.calls, show)
  const cut = data.summary.readings > data.calls.length
  return (
    <Block
      title="Readings"
      count={rows.length}
      right={<Choice label="Show" options={READINGS_SHOWS} value={show} onChange={onShow} />}
      text={
        <>
          Newest first. Worth a look is a reading either reader got wrong, or one the two did not read the same way.
          Under Jev's word: how sure it was that the note gives the game a status, then how sure of the word. Lead is how
          long before the NBA report gave him the same word we had the note.
          {cut && <> Only the newest {data.calls.length.toLocaleString()} readings are listed; the counts above cover all of them.</>}
        </>
      }
    >
      {rows.length === 0 ? (
        <p className={s.empty}>Nothing here yet.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "62rem" }}>
            <thead>
              <tr>
                <th scope="col">Player</th>
                <th scope="col">Game</th>
                <th scope="col">Note</th>
                <th scope="col">Jev</th>
                <th scope="col">Ours</th>
                <th scope="col">Played</th>
                <th scope="col">Jev was</th>
                <th scope="col">Ours was</th>
                <th scope="col" className={s.num}>Lead</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((call) => (
                <ReadingRow key={`${call.news_item_id} ${call.player_id}`} call={call} />
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

function ReadingRow({ call }: { call: NewsClaimCall }) {
  return (
    <tr>
      <th scope="row" className={s.nowrap}>
        {call.name}
        {call.team && <span className={s.under}>{call.team}</span>}
      </th>
      <td className={s.nowrap}>{formatDay(call.game_date)}</td>
      <td className={s.muted} style={{ maxWidth: "22rem" }}>
        <span className={s.clip} title={call.headline}>
          {call.url ? (
            <a href={call.url} target="_blank" rel="noreferrer">
              {call.headline}
            </a>
          ) : (
            call.headline
          )}
        </span>
        <span className={s.under}>{newsSourceLabel(call.source)}</span>
      </td>
      <td className={s.nowrap}>
        {call.claim ?? "—"}
        {call.status && (
          <span className={`${s.under} ${s.mono}`}>
            {call.claim ? "" : `${call.status} · `}
            {formatChance(call.states_status)} / {formatChance(call.chance)}
          </span>
        )}
      </td>
      <td className={s.nowrap}>{call.resolver ?? "—"}</td>
      <td>{call.played == null ? "—" : call.played ? "yes" : "no"}</td>
      <td>
        <GradeChip grade={call.grade} />
      </td>
      <td>
        <GradeChip grade={call.resolver_grade} />
      </td>
      <td className={s.num}>{formatLead(call.lead_minutes)}</td>
    </tr>
  )
}
