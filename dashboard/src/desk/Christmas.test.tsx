import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { DeskBar, DeskStatus } from "@/components/shell/DeskBar"
import { BarTrim, Snowfall, SnowYard, StringLights } from "@/desk/Christmas"
import { DESK_THEMES, themeChristmas, themePair } from "@/from-frontend/components/desk/themes"

const source = (path: string) => readFileSync(join(import.meta.dir, "..", path), "utf8")

describe("Christmas trim", () => {
  test("a pair wears the trim on both sides", () => {
    const trimmed = DESK_THEMES.filter((theme) => themeChristmas(theme.id)).map((theme) => theme.id)
    expect(trimmed).toEqual(["peppermint", "evergreen"])
    for (const id of trimmed) expect(themeChristmas(themePair(id))).toBe(true)
  })

  test("every piece is decoration: one root, hidden from screen readers", () => {
    for (const piece of [<StringLights key="l" />, <Snowfall key="s" />, <SnowYard key="y" />, <BarTrim key="b" />]) {
      const html = renderToStaticMarkup(piece)
      expect(html).toMatch(/^<(span|div) class="[a-zA-Z]+" aria-hidden="true">/)
      expect(html.match(/aria-hidden/g)).toHaveLength(1)
    }
  })

  test("a theme without it has none: the bar keeps its spacer and the status line stands alone", () => {
    // A server render reads the default theme (Neutral dark).
    const bar = renderToStaticMarkup(
      <MemoryRouter>
        <DeskBar context={null} onRefresh={() => {}} />
      </MemoryRouter>,
    )
    expect(bar).not.toContain('class="lights"')
    expect(bar).not.toContain('class="barTrim"')
    expect(bar).toContain('class="spacer"')
    expect(renderToStaticMarkup(<DeskStatus keys={[["R", "refresh"]]} />)).toStartWith("<footer")
  })
})

describe("theme faces", () => {
  test("a face a theme draws with is one index.css names and main.tsx loads", () => {
    const faces = [...new Set(source("from-frontend/components/desk/desk.module.css").match(/var\(--face-[a-z0-9-]+/g)!.map((use) => use.slice(4)))]
    expect(faces).toContain("--face-rounded")
    expect(faces).toContain("--face-swash")
    const css = source("index.css")
    const main = source("main.tsx")
    for (const face of faces) {
      const family = css.match(new RegExp(`${face}: "([^"]+)"`))?.[1]
      expect(family, `${face} is not named in index.css`).toBeDefined()
      // "Nunito Variable" is @fontsource-variable/nunito; "Berkshire Swash" is @fontsource/berkshire-swash.
      const variable = family!.endsWith(" Variable")
      const slug = family!.replace(/ Variable$/, "").toLowerCase().replaceAll(" ", "-")
      expect(main, `${family} is not imported in main.tsx`).toContain(`"@fontsource${variable ? "-variable" : ""}/${slug}`)
    }
  })
})
