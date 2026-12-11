import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"

import { StatusChancesBlocks } from "@/components/StatusChancesBlocks"
import type { StatusChance, StatusChanceCheck, StatusChanceRead, StatusChances, StatusGroup } from "@/lib/statusChances"

// No DOM and no network: the blocks render to markup from data made by hand, and are read as text.

function group(played: number, players: number, fitted: number | null): StatusGroup {
  return { played, players, share: players ? played / players : null, fitted }
}

function row(status: string, fixed: number | null, regulars: StatusGroup, others: StatusGroup): StatusChance {
  const players = regulars.players + others.players
  const played = regulars.played + others.played
  return { status, fixed, everyone: group(played, players, fixed == null ? null : 0.3), regulars, others }
}

const CHECK: StatusChanceCheck = {
  fit_since: "2026-11-04", fit_until: "2026-11-25", test_since: "2026-11-27", test_until: "2026-12-10",
  fit_players: 1248, test_players: 673,
  brier_fixed: 0.1052, brier_status: 0.0919, brier_role: 0.0776, beats_fixed: true, role_helps: true,
}

function read(name: StatusChanceRead["read"], check: StatusChanceCheck = CHECK): StatusChanceRead {
  return {
    read: name,
    statuses: [
      row("out", 0, group(54, 506, 0.1059), group(20, 933, 0.0213)),
      row("questionable", 0.15, group(111, 194, 0.5636), group(15, 190, 0.0804)),
      row("day_to_day", 0.5, group(0, 0, 0.5), group(1, 25, 0.1034)),
      row("available", null, group(5, 5, null), group(0, 0, null)),
    ],
    check,
  }
}

function chances(overrides: Partial<StatusChances> = {}): StatusChances {
  return {
    days: 60, since: "2026-10-13", until: "2026-12-11", generated_at: "2026-12-11T11:00:00Z", available: true,
    dates: 33, prior: 4, role_days: 60, role_games: 3, role_minutes: 15,
    reads: [read("morning"), read("tip", { ...CHECK, brier_fixed: 0.0171, brier_status: 0.0186, brier_role: 0.0123 })],
    gate_met: true,
    ...overrides,
  }
}

const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ")

describe("StatusChancesBlocks", () => {
  test("says it is a shadow and how the check went at each read", () => {
    const html = text(renderToStaticMarkup(<StatusChancesBlocks data={chances()} error={null} />))

    expect(html).toContain("In shadow: no price reads this.")
    expect(html).toContain("3 or more games in the 60 days before the date, at 15 or more minutes a game")
    expect(html).toContain("At 10 AM ET 0.078 fixed 0.105, by status alone 0.092, on 673 players")
    expect(html).toContain("At the tip 0.012 fixed 0.017, by status alone 0.019")
    expect(html).toContain("Gate Met")
  })

  test("lists each verdict with the fixed chance, what happened, and the fit for each role", () => {
    const html = text(renderToStaticMarkup(<StatusChancesBlocks data={chances()} error={null} />))

    expect(html).toContain("Chance by status at 10 AM ET")
    expect(html).toContain("Questionable 0.15 126 of 384 33% 111 of 194 0.56 15 of 190 0.08")
    expect(html).toContain("Day-to-day 0.50 1 of 25 4% — 0.50 1 of 25 0.10")
    expect(html).toContain("Available — 5 of 5 100% 5 of 5 — — —")
  })

  test("marks a fit far from the fixed chance, on enough players", () => {
    const html = renderToStaticMarkup(<StatusChancesBlocks data={chances()} error={null} />)

    // Questionable regulars (0.56 against 0.15) are marked; the day-to-day fit on no regulars is not.
    expect(html.match(/class="[^"]*bad[^"]*">0\.56</)).not.toBeNull()
    expect(html.match(/class="[^"]*bad[^"]*">0\.50</)).toBeNull()
  })

  test("each read says which dates it fitted on and which it checked on", () => {
    const tip = read("tip", { ...CHECK, fit_until: "2026-11-24", test_since: "2026-11-25" })
    const html = text(renderToStaticMarkup(<StatusChancesBlocks data={chances({ reads: [read("morning"), tip] })} error={null} />))

    expect(html).toContain("33 graded dates in the last 60 days")
    expect(html).toContain("fitted on Nov 4 to Nov 25, checked on Nov 27 to Dec 10")
    expect(html).toContain("fitted on Nov 4 to Nov 24, checked on Nov 25 to Dec 10")
  })

  test("a lost check reads as not met", () => {
    const html = text(renderToStaticMarkup(<StatusChancesBlocks data={chances({ gate_met: false })} error={null} />))

    expect(html).toContain("Gate Not met")
  })

  test("says so when nothing is graded yet", () => {
    const html = text(
      renderToStaticMarkup(<StatusChancesBlocks data={chances({ available: false, dates: 0, reads: [] })} error={null} />),
    )

    expect(html).toContain("No graded players in the last 60 days.")
  })

  test("a failed first load says what failed", () => {
    const html = text(renderToStaticMarkup(<StatusChancesBlocks data={undefined} error={new Error("down")} />))

    expect(html).toContain("Could not load the chances by status: down")
  })
})
