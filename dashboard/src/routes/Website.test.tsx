import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { websiteQuery } from "@/hooks/useWebsite"
import type { WebsiteOverview } from "@/lib/website"
import { Website } from "@/routes/Website"
import { pressed } from "@/test-helpers"

// No DOM and no network: the page renders to markup from a query cache filled by hand, and is read as text.

const DATA: WebsiteOverview = {
  window: "30d", since: "2026-11-29", until: "2026-12-28", points_since: "2026-11-29", available: true,
  days: [
    { day: "2026-12-25", visitors: 0, views: 0, users: 0, guests: 0 },
    { day: "2026-12-26", visitors: 6, views: 24, users: 2, guests: 0 },
    { day: "2026-12-27", visitors: 1, views: 4, users: 0, guests: 1 },
    { day: "2026-12-28", visitors: 2, views: 8, users: 0, guests: 0 },
  ],
  pages: [{ page: "/", views: 24, lcp: 1900, cls: 0.31 }, { page: "/week?demo", views: 12, lcp: null, cls: null }],
  sources: [{ name: "google", count: 6, sites: [] }, { name: "direct", count: 3, sites: [] }],
  devices: [{ name: "phone", count: 6 }, { name: "computer", count: 3 }],
  countries: [{ name: "US", count: 7 }, { name: "", count: 2 }],
  vitals: [
    { vital: "ttfb", measured: 0, p75: null, phone: null, tablet: null, computer: null },
    { vital: "lcp", measured: 24, p75: 1900, phone: 4400, tablet: null, computer: 900 },
    { vital: "cls", measured: 24, p75: 0.31, phone: 0.104, tablet: null, computer: 0.106 },
  ],
  steps: [{ name: "opened a league as a guest", count: 5 }, { name: "made an account", count: 2 }, { name: "sent a move", count: 0 }],
  desks: [{ desk: "week", users: 2, guests: 1 }, { desk: "cv", users: 1, guests: 0 }],
}

function render(data: Partial<WebsiteOverview> = {}): string {
  const client = new QueryClient()
  client.setQueryData(websiteQuery("30d").queryKey, { ...DATA, ...data })
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={["/website"]}>
        <Website />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

const row = (html: string, words: string) => html.split("<tr").find((part) => part.includes(words))!

describe("Website", () => {
  test("people are a day's, and neither the days before anybody came nor today bring the average down", () => {
    const html = render()
    expect(html).toContain("3.5 a day, without today")
    expect(render({ days: DATA.days.slice(-1) })).toContain("all of them today")
    expect(html).toContain("4 for each visitor")
    expect(html).toContain("phone 67% · computer 33%")
    expect(html).toMatch(/Dec 27[^"]*1 visitor opened 4 pages"/)
    expect(html).toMatch(/Dec 25[^"]*nobody"/)
    expect(html).toMatch(pressed("30d"))
  })

  test("each source, country and step has its number beside its bar", () => {
    const html = render()
    expect(row(html, ">google<")).toContain(">6</td>")
    expect(row(html, ">direct<")).toContain("width:50%")
    expect(row(html, ">United States<")).toContain(">7</td>")
    expect(row(html, ">not known<")).toContain(">2</td>")
    const none = row(html, ">sent a move<")
    expect(none).toContain(">0</td>")
    expect(none).not.toContain("width:")
  })

  test("a word for many sites has their names under it, as text and not as links", () => {
    const sources = [
      { name: "google", count: 6, sites: [] },
      { name: "another site", count: 3, sites: [{ name: "someblog.com", count: 2 }, { name: "a-forum.org", count: 1 }] },
    ]
    const html = render({ sources })
    expect(html.indexOf(">another site<")).toBeLessThan(html.indexOf(">someblog.com<"))
    expect(row(html, ">someblog.com<")).toContain(">2</td>")
    // Its people are in the line above, and a second bar for them would count them twice
    expect(row(html, ">someblog.com<")).not.toContain("width:")
    expect(html).not.toContain("href=\"http")
    expect(render({ sources, since: "2026-09-30" })).toContain("names since Nov 29, as far back as it is kept")
  })

  test("speed says whether it is good, and a slow phone is marked beside a fast computer", () => {
    const html = render()
    const lcp = row(html, "The largest text or picture (LCP)</span>")
    expect(lcp).toContain(">good<")
    expect(lcp).toMatch(/title="poor"><span[^>]*data-tone="down">4\.40 s/)
    const cls = row(html, "(CLS)</span>")
    expect(cls).toContain(">poor<")
    // Judged as it is written: 0.104 is a good 0.10, 0.106 is not
    expect(cls).toMatch(/title="good"><span[^>]*>0\.10</)
    expect(cls).toMatch(/title="could be better"><span[^>]*>0\.11</)
    expect(row(html, "(TTFB)</span>")).not.toContain("good<")
    expect(row(html, ">/week?demo<")).toContain("—")
  })

  test("countries and speeds say from when they are, once the page reaches further back", () => {
    expect(render()).not.toContain("as far back as it is kept")
    expect(render({ since: "2026-09-30" }).split("since Nov 29, as far back as it is kept")).toHaveLength(3)
  })

  test("before anybody came, and before the tables exist, it says so", () => {
    const nobody = render({
      days: DATA.days.map(({ day }) => ({ day, visitors: 0, views: 0, users: 0, guests: 0 })),
      pages: [], sources: [], devices: [], countries: [], desks: [], steps: DATA.steps.map(({ name }) => ({ name, count: 0 })),
      vitals: DATA.vitals.map(({ vital }) => ({ vital, measured: 0, p75: null, phone: null, tablet: null, computer: null })),
    })
    expect(nobody).toContain("The website counts its visits from its next deploy on.")
    expect(nobody).toContain("none yet")
    expect(render({ available: false })).toContain("No metrics yet.")
  })
})
