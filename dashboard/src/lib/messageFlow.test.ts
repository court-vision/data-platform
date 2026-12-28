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

  /** The pairs of labels, and of a label and a box, that cover each other. */
  const covered = (drawn: Flow) => {
    const { boxes, lines } = layout(drawn, 1040)
    const labels = lines.map(({ from, to, label, x, y }) => {
      const w = label.length * 6.4 + 12
      return { id: `${from}-${to}`, x: x - w / 2, y: y - 9, w, h: 18 }
    })
    const meet = (a: (typeof labels)[number], b: (typeof labels)[number]) => a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h
    return labels.flatMap((one, i) => [...boxes, ...labels.slice(i + 1)].filter((other) => meet(one, other)).map((other) => [one.id, other.id]))
  }

  test("a label sits in the middle of its line, or at the nearest place that nothing covers", () => {
    const { lines } = layout(drawing(["a", "b"]), 1040)
    expect(lines.map(({ label, x, y }) => ({ label, x, y }))).toEqual([{ label: "1", x: 520, y: 23 }])

    // features' line to the page runs behind the boxes between them
    expect(covered(drawing(["features", "backend"], ["features", "platform"], ["features", "page"], ["backend", "page"], ["platform", "page"], ["platform", "clock"]))).toEqual([])
  })

  test("with next to no room, a label looks along its whole line, and is never under a box", () => {
    const crowded = drawing(["a", "b"], ["b", "c"], ["b", "e"], ["b", "f"], ["b", "g"], ["c", "d"], ["c", "g"], ["d", "f"], ["d", "g"], ["e", "g"], ["f", "g"])
    crowded.edges = crowded.edges.map((edge) => ({ ...edge, document: edge.from }))
    const pairs = covered(crowded)
    expect(pairs.flat().filter((id) => !id.includes("-"))).toEqual([])
    expect(pairs.flat()).not.toContain("c-g") // free only near its end
  })
})
