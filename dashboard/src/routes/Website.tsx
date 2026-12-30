import { Fragment } from "react"

import { Block, Chip, Choice, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton, Tiles } from "@/components/blocks"
import { NoneYet } from "@/components/MetricBlocks"
import { StackedDays } from "@/components/StackedDays"
import { usePageContext } from "@/components/shell/pageContext"
import { useNow } from "@/hooks/useNow"
import { useViewParams } from "@/hooks/useViewParams"
import { useWebsite, WEBSITE_REFETCH_MS } from "@/hooks/useWebsite"
import { formatShare } from "@/lib/latency"
import { countTop, parseWindow, WINDOWS } from "@/lib/metrics"
import { formatDay } from "@/lib/time"
import {
  aDay,
  countryName,
  describePeople,
  describeVisits,
  formatVital,
  rate,
  total,
  VITALS,
  type Vital,
  type WebsiteCount,
  type WebsiteDay,
  type WebsiteOverview,
  type WebsiteSource,
} from "@/lib/website"
import s from "@/components/sheet.module.css"
import w from "@/components/website.module.css"

const DAY = { maximumFractionDigits: 1 }

/** Who opens courtvision.dev, where they come from, how fast it is for them and how far they get. The window lives in the URL. */
export function Website() {
  usePageContext("Website")
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const query = useWebsite(window)
  const now = useNow()
  const data = query.data

  return (
    <Page>
      <Head
        title="Website"
        sub="Who opens courtvision.dev, where they come from, how fast it is for them and how far they get. Our own pages count it, and nothing here says who anybody is."
        meta={
          data && (
            <>
              <span>
                {formatDay(data.since)} to {formatDay(data.until)}
              </span>
              <Sep />
              <span>days in UTC</span>
              <Sep />
              <span>somebody who comes on two days counts twice</span>
            </>
          )
        }
        actions={
          <>
            <RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={WEBSITE_REFETCH_MS} />
            <Choice label="Over" options={WINDOWS} value={window} onChange={(value) => update("window", value, "30d")} />
          </>
        }
      />

      {query.error && (
        <Notice>
          Could not load the visits: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the visits" />
      ) : !data.available ? (
        <NoneYet />
      ) : (
        <div className={w.viz}>
          <Totals data={data} />
          <Visitors data={data} />
          <div className={s.two}>
            <Counts
              title="Where they came from"
              first="Site"
              lines={data.sources}
              empty="Nobody yet."
              note={data.sources.some((line) => line.sites.length > 0) ? pointsSince(data, "names ") : undefined}
            />
            <Counts
              title="Which country"
              first="Country"
              lines={data.countries.map(({ name, count }) => ({ name: countryName(name), count }))}
              empty="Nobody yet."
              note={pointsSince(data)}
            />
          </div>
          <Pages data={data} />
          <Speed data={data} />
          <Counts
            title="How far they get"
            first="Step"
            lines={data.steps}
            text="How many people took each step for the first time. Somebody can make an account without having been a guest, so the steps aren't one line of people."
            empty="Nobody yet."
          />
          <InTheApp data={data} />
        </div>
      )}
    </Page>
  )
}

function Totals({ data }: { data: WebsiteOverview }) {
  const sum = (of: (day: WebsiteDay) => number) => data.days.reduce((all, day) => all + of(day), 0)
  const visitors = sum((day) => day.visitors)
  const views = sum((day) => day.views)
  const perDay = aDay(data.days, (day) => day.visitors)
  const shown = data.vitals.find((line) => line.vital === "lcp")?.p75
  const step = (name: string) => data.steps.find((line) => line.name === name)?.count ?? 0
  return (
    <Tiles
      tiles={[
        { label: "Visitors", value: visitors.toLocaleString("en-US"), note: perDay != null ? `${perDay.toLocaleString("en-US", DAY)} a day, without today` : visitors > 0 ? "all of them today" : "none yet" },
        { label: "Pages opened", value: views.toLocaleString("en-US"), note: visitors > 0 ? `${(views / visitors).toLocaleString("en-US", DAY)} for each visitor` : "" },
        { label: "Main part shows", value: formatVital("lcp", shown), tone: rate("lcp", shown)?.tone, note: "or sooner, for three in four" },
        { label: "New accounts", value: step("made an account").toLocaleString("en-US"), note: `${step("opened a league as a guest").toLocaleString("en-US")} looked as a guest` },
      ]}
    />
  )
}

function Visitors({ data }: { data: WebsiteOverview }) {
  const all = total(data.devices)
  return (
    <Block
      title="Visitors each day"
      note={all > 0 && data.devices.map(({ name, count }) => `${name} ${formatShare(count / all)}`).join(" · ")}
      text="Everybody who opened a page, signed in or not, counted once a day. Search engines, other programs and previews of a change don't count."
    >
      {all === 0 ? (
        <p className={s.empty}>Nobody yet. The website counts its visits from its next deploy on.</p>
      ) : (
        <StackedDays
          days={data.days.map((day) => ({ ...day, parts: { visitors: day.visitors } }))}
          parts={[{ key: "visitors", label: "visitors", fill: "var(--v-1)" }]}
          top={countTop(Math.max(...data.days.map((day) => day.visitors)))}
          tick={(value) => value.toLocaleString("en-US")}
          label="Visitors"
          describe={describeVisits}
          inAll={`${all.toLocaleString("en-US")} in all`}
        />
      )}
    </Block>
  )
}

/** For what can't reach back as far as the page does: from when it is. */
function pointsSince({ since, points_since }: WebsiteOverview, what = ""): string | undefined {
  return points_since > since ? `${what}since ${formatDay(points_since)}, as far back as it is kept` : undefined
}

/** Names and how many, each with its share of the largest as a bar, and the sites that a name stands for under it. */
function Counts({ title, first, lines, text, empty, note }: {
  title: string
  first: string
  lines: (WebsiteCount & Partial<Pick<WebsiteSource, "sites">>)[]
  text?: string
  empty: string
  note?: string
}) {
  const most = Math.max(...lines.map((line) => line.count), 0)
  return (
    <Block title={title} note={note} text={text}>
      {most === 0 ? (
        <p className={s.empty}>{empty}</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} aria-label={title}>
            <thead>
              <tr>
                <th scope="col">{first}</th>
                <th scope="col" className={s.num}>People</th>
                <th scope="col"><span className={s.srOnly}>As a bar</span></th>
              </tr>
            </thead>
            <tbody>
              {lines.map(({ name, count, sites = [] }) => (
                <Fragment key={name}>
                  <tr>
                    <th scope="row">{name}</th>
                    <td className={s.num}>{count.toLocaleString("en-US")}</td>
                    <BarCell count={count} most={most} />
                  </tr>
                  {/* Text and never a link: anybody can make one up */}
                  {sites.map((site) => (
                    <tr key={site.name}>
                      <th scope="row" className={w.site}>{site.name}</th>
                      <td className={s.num}>{site.count.toLocaleString("en-US")}</td>
                      <td aria-hidden />
                    </tr>
                  ))}
                </Fragment>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

function BarCell({ count, most }: { count: number; most: number }) {
  return (
    <td className={w.barCell} aria-hidden>
      {count > 0 && <span className={w.bar} style={{ width: `${(count / most) * 100}%` }} />}
    </td>
  )
}

function Pages({ data }: { data: WebsiteOverview }) {
  const most = Math.max(...data.pages.map((line) => line.views), 0)
  return (
    <Block
      title="What they open"
      count={data.pages.length}
      text="A page with ?demo runs on sample data, which anybody can look at. The last two columns are what three in four visits were at or under."
    >
      {most === 0 ? (
        <p className={s.empty}>Nothing yet.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "36rem" }} aria-label="Pages">
            <thead>
              <tr>
                <th scope="col">Page</th>
                <th scope="col" className={s.num}>Opened</th>
                <th scope="col"><span className={s.srOnly}>As a bar</span></th>
                <th scope="col" className={s.num} title={`${VITALS.lcp.about}, since ${formatDay(data.points_since)}`}>{VITALS.lcp.label}</th>
                <th scope="col" className={s.num} title={`${VITALS.cls.about}, since ${formatDay(data.points_since)}`}>{VITALS.cls.label}</th>
              </tr>
            </thead>
            <tbody>
              {data.pages.map((line) => (
                <tr key={line.page}>
                  <th scope="row" className={s.mono}>{line.page}</th>
                  <td className={s.num}>{line.views.toLocaleString("en-US")}</td>
                  <BarCell count={line.views} most={most} />
                  <VitalCell vital="lcp" value={line.lcp} />
                  <VitalCell vital="cls" value={line.cls} />
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}

/** A value in its rating's colour, and the word for it on hover. */
function VitalCell({ vital, value }: { vital: Vital; value?: number | null }) {
  const rating = rate(vital, value)
  return (
    <td className={s.num} title={rating?.word}>
      <span className={s.toned} data-tone={rating?.tone === "up" ? undefined : rating?.tone}>{formatVital(vital, value)}</span>
    </td>
  )
}

function Speed({ data }: { data: WebsiteOverview }) {
  return (
    <Block
      title="How fast it is for them"
      note={pointsSince(data)}
      text="Each is what three in four visits were at or under, which is how Google judges a site."
    >
      <div className={s.bleed}>
        <table className={s.table} style={{ minWidth: "44rem" }} aria-label="Page speed">
          <thead>
            <tr>
              <th scope="col">The page</th>
              <th scope="col" className={s.num}>Everybody</th>
              <th scope="col">Which is</th>
              <th scope="col" className={s.num}>Good up to</th>
              <th scope="col" className={s.num}>Phone</th>
              <th scope="col" className={s.num}>Tablet</th>
              <th scope="col" className={s.num}>Computer</th>
              <th scope="col" className={s.num}>Times measured</th>
            </tr>
          </thead>
          <tbody>
            {data.vitals.map((line) => {
              const { label, about, good } = VITALS[line.vital]
              const rating = rate(line.vital, line.p75)
              return (
                <tr key={line.vital}>
                  <th scope="row">
                    {label}
                    <span className={w.about}>{about}</span>
                  </th>
                  <td className={s.num}>{formatVital(line.vital, line.p75)}</td>
                  <td>{rating ? <Chip tone={rating.tone}>{rating.word}</Chip> : "—"}</td>
                  <td className={s.num}>{formatVital(line.vital, good)}</td>
                  <VitalCell vital={line.vital} value={line.phone} />
                  <VitalCell vital={line.vital} value={line.tablet} />
                  <VitalCell vital={line.vital} value={line.computer} />
                  <td className={s.num}>{line.measured.toLocaleString("en-US")}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

const PEOPLE = [
  { key: "users", label: "signed in", fill: "var(--v-1)" },
  { key: "guests", label: "guests", fill: "var(--v-2)" },
] as const

function InTheApp({ data }: { data: WebsiteOverview }) {
  const most = Math.max(...data.days.map((day) => day.users + day.guests))
  const all = data.days.reduce((sum, day) => sum + day.users + day.guests, 0)
  return (
    <Block
      title="In the app each day"
      text="Everybody who read a team of theirs, signed in or as a guest, from the website or the command line, and the desks they used. The api counts these itself, so they are there for somebody whose browser blocks counting."
    >
      {all === 0 ? (
        <p className={s.empty}>Nobody yet.</p>
      ) : (
        <>
          <StackedDays
            days={data.days.map((day) => ({ ...day, parts: { users: day.users, guests: day.guests } }))}
            parts={PEOPLE}
            top={countTop(most)}
            tick={(value) => value.toLocaleString("en-US")}
            label="People in the app"
            describe={describePeople}
            inAll={`${all.toLocaleString("en-US")} in all`}
          />
          <div className={s.bleed} style={{ marginTop: 14 }}>
            <table className={s.table} aria-label="Desks">
              <thead>
                <tr>
                  <th scope="col">Desk</th>
                  <th scope="col" className={s.num}>Signed in</th>
                  <th scope="col" className={s.num}>Guests</th>
                </tr>
              </thead>
              <tbody>
                {data.desks.map((line) => (
                  <tr key={line.desk}>
                    <th scope="row">{line.desk === "cv" ? "the command line" : line.desk}</th>
                    <td className={s.num}>{line.users.toLocaleString("en-US")}</td>
                    <td className={s.num}>{line.guests.toLocaleString("en-US")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </Block>
  )
}
