import { expect, test } from "bun:test"

import { carried } from "@/components/shell/Moved"

const from = (search: string, renamed?: Record<string, string>) => carried(new URLSearchParams(search), renamed)

test("an old address keeps what it said to show, under the new page's names", () => {
  expect(from("?window=7d")).toBe("window=7d")
  expect(from("?limit=100", { limit: "runs" })).toBe("runs=100")
  expect(from("")).toBe("")
})
