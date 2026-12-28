import { describe, expect, test } from "bun:test"

import { columns, flowOf, layout, ranks, standing, type Flow } from "@/lib/messageFlow"
import { REGISTRY } from "@/lib/messages.fixture"
import { buildPage } from "@/lib/messages"

const page = buildPage(REGISTRY)
const flow = flowOf(page)

const line = (from: string, to: string) => ({ document: `${from}-${to}`, from, to, kept: true, messages: 1 })
const drawing = (...lines: Array<[string, string]>): Flow => ({
  nodes: [...new Set(lines.flat())].map((id) => ({ id, serves: [], reads: [], silent: false })),
  edges: lines.map(([from, to]) => line(from, to)),
})

test("a line for each contract and each program that reads it, and one to a repo that hasn't reported", () => {
  expect(flow.edges).toEqual([
    { document: "flows", from: "backend", to: "worker", kept: true, messages: 5 },
    { document: "flows", from: "backend", to: "relay", kept: true, messages: 4 },
    { document: "api", from: "backend", to: "frontend", kept: false, messages: 3 },
    { document: "drafts", from: "drafts", to: "writer", kept: false, messages: null },
  ])
})

test("under a name: how far behind it is where that touches it, or what it serves", () => {
  const under = Object.fromEntries(flow.nodes.map((node) => [node.id, standing(node, page)]))
  expect(under).toEqual({
    backend: { text: "serves 5 calls", tone: "quiet" },
    worker: { text: "7 behind", tone: "warn" },
    relay: { text: "current", tone: "quiet" },
    frontend: { text: "its own file", tone: "quiet" },
    drafts: { text: "serves 0 calls", tone: "quiet" },
    writer: { text: "no word yet", tone: "quiet" },
  })
})

test("a pin that can't be read isn't called current", () => {
  const lost = buildPage({ ...REGISTRY, schemas: {} })
  const under = Object.fromEntries(flowOf(lost).nodes.map((node) => [node.id, standing(node, lost).text]))
  expect(under).toMatchObject({ worker: "can't tell", relay: "can't tell", frontend: "its own file" })
})

describe("the columns", () => {
  test("a reader is right of all it reads from", () => {
    expect(columns(drawing(["features", "backend"], ["features", "platform"], ["backend", "page"], ["platform", "page"], ["platform", "clock"]))).toEqual([
      ["features"],
      ["backend", "platform"],
      ["page", "clock"],
    ])
  })

  test("two that read each other still get a place", () => {
    const found = ranks(drawing(["a", "b"], ["b", "a"], ["b", "c"]))
    expect([...found.keys()].sort()).toEqual(["a", "b", "c"])
    expect(found.get("c")!).toBeGreaterThan(found.get("b")!)
  })
})

describe("the layout", () => {
  const inside = (width: number) => {
    const { boxes, width: w, height: h, down } = layout(flow, width)
    for (const box of boxes) {
      expect(box.x).toBeGreaterThanOrEqual(0)
      expect(box.x + box.w).toBeLessThanOrEqual(w + 0.01)
      expect(box.y + box.h).toBeLessThanOrEqual(h + 0.01)
      for (const other of boxes) {
        const apart = box === other || box.x + box.w <= other.x || other.x + other.w <= box.x || box.y + box.h <= other.y || other.y + other.h <= box.y
        expect(apart).toBe(true)
      }
    }
    return down
  }

  test("a desk's goes from the left, a phone's from the top, and no box leaves it or covers another", () => {
    expect(inside(1200)).toBe(false)
    expect(inside(358)).toBe(true)
  })

  test("a line leaves its service's side and ends at its reader's", () => {
    const { boxes, lines } = layout(flow, 1040)
    const box = (id: string) => boxes.find((b) => b.id === id)!
    for (const { d, from, to } of lines) {
      const [x1, , , , , , x2] = d.match(/[\d.]+/g)!.map(Number)
      expect(x1).toBe(box(from).x + box(from).w)
      expect(x2).toBe(box(to).x)
    }
  })

  test("a label sits in the middle of its line, or beside what would cover it there", () => {
    const { lines } = layout(drawing(["a", "b"]), 1040)
    expect(lines.map(({ label, x, y }) => ({ label, x, y }))).toEqual([{ label: "1", x: 520, y: 23 }])

    // features' line to the page runs behind the backend's box, and the platform's crosses it
    const crowded = drawing(["features", "backend"], ["features", "platform"], ["features", "page"], ["backend", "page"], ["platform", "page"], ["platform", "clock"])
    const { boxes, lines: many } = layout(crowded, 1040)
    const middle = many.find((one) => one.from === "features" && one.to === "page")!
    expect(middle.x).not.toBe(520)
    const covers = (one: { x: number; y: number }, x: number, y: number, w: number, h: number) => one.x > x && one.x < x + w && one.y > y && one.y < y + h
    for (const one of many) {
      expect(boxes.some((b) => covers(one, b.x, b.y, b.w, b.h))).toBe(false)
      expect(many.some((other) => other !== one && covers(one, other.x - 9, other.y - 9, 18, 18))).toBe(false)
    }
  })
})
