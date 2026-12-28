import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { DeskBar, MorePages } from "@/components/shell/DeskBar"
import { MORE, PAGES, pageFor, pageOfKey } from "@/components/shell/nav"

function render(path: string, context: string | null = null): string {
  return renderToStaticMarkup(
    <MemoryRouter initialEntries={[path]}>
      <DeskBar context={context} onRefresh={() => {}} />
    </MemoryRouter>,
  )
}

/** The tab marked as the current page, by its label. */
function current(html: string): string | undefined {
  return html.match(/aria-current="page"[^>]*>(?:<svg.*?<\/svg>)?(?:<span[^>]*>)?([^<]+)</)?.[1]
}

describe("DeskBar", () => {
  test("the pages a day starts with are tabs, and one more tab opens the rest", () => {
    const html = render("/")
    for (const { to, label, key } of PAGES) {
      expect(html).toContain(`href="${to}"`)
      expect(html).toContain(`title="${label} (${key})"`)
    }
    expect(html).toContain(">More<")
    for (const { to } of MORE) expect(html).not.toContain(`href="${to}"`)
    // Once in the top bar, once along a phone's bottom edge
    expect(html.match(/class="[^"]*tabIcon/g)).toHaveLength((PAGES.length + 1) * 2)
  })

  test("the menu has each other page with what it is for, its key, and the open one marked", () => {
    const html = renderToStaticMarkup(
      <MemoryRouter>
        <MorePages current={pageFor("/model/versions")} />
      </MemoryRouter>,
    )
    for (const { to, label, note, key } of MORE) {
      const item = html.split("<a ").find((link) => link.includes(`href="${to}"`))!
      for (const words of [label, note, key]) expect(item).toContain(`>${words}<`.replace(`>${label}<`, label))
    }
    expect(html.match(/aria-current="page"/g)).toHaveLength(1)
    expect(html.split("<a ").find((link) => link.includes('aria-current="page"'))).toContain('href="/model"')
  })

  test("a phone gets the same tabs in a bar along the bottom edge, the current page marked there too", () => {
    const html = render("/latency")
    expect(html).toContain('<nav class="phoneTabs" aria-label="Pages">')
    const bottom = html.slice(html.indexOf('<nav class="phoneTabs"'))
    for (const { to } of PAGES) expect(bottom).toContain(`href="${to}"`)
    expect(current(bottom)).toBe("Latency")
  })

  test("what is opened from a page's rows stays under its tab, and the last tab says which of the others is open", () => {
    expect(current(render("/"))).toBe("Overview")
    expect(current(render("/metrics/backend/espn.move"))).toBe("Overview")
    expect(current(render("/latency/route"))).toBe("Latency")
    for (const path of ["/data", "/pipelines/post_game_stats", "/quality/runs/abc"]) expect(current(render(path))).toBe("Data")
    expect(current(render("/projections?open=2"))).toBe("Projections")
    expect(render("/projections")).not.toContain(">More<")
    expect(current(render("/nowhere"))).toBeUndefined()
  })

  test("names what the page is showing after the console's own name", () => {
    expect(render("/pipelines/post_game_stats", "post_game_stats")).toContain("Data platform · post_game_stats")
    expect(render("/")).toContain(">Data platform</span>")
  })
})

describe("pageFor", () => {
  test("a prefix is a page only at a segment boundary", () => {
    expect(pageFor("/quality")?.label).toBe("Data")
    expect(pageFor("/qualityx")).toBeNull()
    expect(pageFor("/data/")?.label).toBe("Data")
  })
})

describe("pageOfKey", () => {
  test("every page has a key of its own, in the order they stand in", () => {
    const pages = [...PAGES, ...MORE]
    expect(pages.map((page) => page.key)).toEqual(pages.map((_, i) => String(i + 1)))
    for (const page of pages) expect(pageOfKey(page.key)).toBe(page)
    expect(pageOfKey("0")).toBeNull()
  })
})
