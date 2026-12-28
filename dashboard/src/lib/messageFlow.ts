/**
 * The Messages page's drawing: each service and program a box, each contract a line from the service whose
 * it is to every program that reads it. Built from the page's model, so a new service or reader draws itself.
 */
import { driftMet, driftSize, type Page, type Program } from "@/lib/messages"

export interface FlowNode {
  id: string
  /** The contracts it serves. */
  serves: string[]
  /** What it reads: each contract, and the program there. */
  reads: Array<{ document: string; program: Program }>
  /** A repo whose CI hasn't said what it uses. */
  silent: boolean
}

export interface FlowEdge {
  document: string
  from: string
  to: string
  kept: boolean
  /** How many of the contract's messages the reader meets. Null: it hasn't reported. */
  messages: number | null
}

export interface Flow {
  nodes: FlowNode[]
  edges: FlowEdge[]
}

export function flowOf(page: Page): Flow {
  const nodes = new Map<string, FlowNode>()
  const node = (id: string) => {
    if (!nodes.has(id)) nodes.set(id, { id, serves: [], reads: [], silent: false })
    return nodes.get(id)!
  }
  const edges: FlowEdge[] = []
  for (const contract of page.contracts) {
    const { name: document, service, kept } = contract.row
    node(service).serves.push(document)
    for (const program of contract.programs) {
      node(program.name).reads.push({ document, program })
      edges.push({ document, from: service, to: program.name, kept, messages: program.meets.size })
    }
    for (const reader of contract.silent) {
      node(reader).silent = true
      edges.push({ document, from: service, to: reader, kept, messages: null })
    }
  }
  return { nodes: [...nodes.values()], edges }
}

/** The line under a box's name: how its pins stand, or what it serves. */
export function standing(node: FlowNode, page: Page): { text: string; tone?: "warn" | "quiet" } {
  if (node.silent && node.reads.length === 0) return { text: "no word yet", tone: "quiet" }
  const behind = node.reads.filter(({ program }) => program.drift && driftSize(program.drift) > 0)
  if (behind.length > 0) {
    const size = behind.reduce((sum, { program }) => sum + driftSize(program.drift!), 0)
    return { text: `${size} behind`, tone: behind.some(({ program }) => driftMet(program).length > 0) ? "warn" : "quiet" }
  }
  if (node.reads.some(({ program }) => program.pinned !== null && !program.drift)) return { text: "can't tell", tone: "quiet" }
  if (node.reads.length > 0) return { text: node.reads.every(({ program }) => program.pinned === null) ? "its own file" : "current", tone: "quiet" }
  const calls = page.contracts.filter((c) => node.serves.includes(c.row.name)).reduce((sum, c) => sum + (c.catalog?.calls.length ?? 0), 0)
  return { text: `serves ${calls} call${calls === 1 ? "" : "s"}`, tone: "quiet" }
}

/* ---------------------------------------------------------------- layout */

export interface Box {
  id: string
  x: number
  y: number
  w: number
  h: number
}

export interface Line extends FlowEdge {
  d: string
  /** How many messages, after the contract's name where its service has several. */
  label: string
  /** Where the label sits: the line's middle, or the nearest place to it that nothing covers. */
  x: number
  y: number
}

export interface Layout {
  boxes: Box[]
  lines: Line[]
  width: number
  height: number
  /** Rows from the top (a phone) instead of columns from the left. */
  down: boolean
}

/** The column of each box: a reader is right of whatever it reads from. Lines that close a circle don't count. */
export function ranks({ nodes, edges }: Flow): Map<string, number> {
  const from = new Map(nodes.map((node) => [node.id, edges.filter((e) => e.to === node.id && e.from !== node.id).map((e) => e.from)]))
  const found = new Map<string, number>()
  const rank = (id: string, above: Set<string>): number => {
    const known = found.get(id)
    if (known !== undefined) return known
    const open = (from.get(id) ?? []).filter((other) => !above.has(other))
    const own = open.length === 0 ? 0 : 1 + Math.max(...open.map((other) => rank(other, new Set([...above, id]))))
    if (above.size === 0) found.set(id, own)
    return own
  }
  for (const node of nodes) rank(node.id, new Set())
  return found
}

/** The boxes by column, each column in the order that crosses the fewest lines: by where what it reads from sits. */
export function columns(flow: Flow): string[][] {
  const rank = ranks(flow)
  const all: string[][] = Array.from({ length: 1 + Math.max(0, ...rank.values()) }, () => [])
  for (const node of flow.nodes) all[rank.get(node.id)!].push(node.id)
  for (const [i, column] of all.entries()) {
    if (i === 0) continue
    const place = new Map(all.slice(0, i).flatMap((ids) => ids.map((id, at) => [id, (at + 0.5) / ids.length] as const)))
    const pull = (id: string) => {
      const sources = flow.edges.filter((e) => e.to === id).flatMap((e) => place.get(e.from) ?? [])
      return sources.length > 0 ? sources.reduce((sum, at) => sum + at, 0) / sources.length : 1
    }
    column.sort((a, b) => pull(a) - pull(b))
  }
  return all
}

const WIDE = { w: 148, h: 46, gap: 16 }
const DOWN = { h: 44, gap: 6, between: 58 }
const MOST = 1040
/** A label's height, and its width: so much a letter, and its padding. */
const LABEL = { h: 18, letter: 6.4, pad: 12 }
/** How far along its line a label may sit: all of it, from the middle out. */
const PLACES = [0.5, ...Array.from({ length: 50 }, (_, i) => (i + 1) / 100).flatMap((off) => [0.5 - off, 0.5 + off])]

/** A contract of a service that has several goes by its name too. */
function labelOf(flow: Flow, edge: FlowEdge): string {
  const several = new Set(flow.edges.filter((e) => e.from === edge.from).map((e) => e.document)).size > 1
  return `${several ? `${edge.document} · ` : ""}${edge.messages ?? "?"}`
}

type Rect = Omit<Box, "id">

const meet = (a: Rect, b: Rect) => a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h

export function layout(flow: Flow, width: number): Layout {
  const all = columns(flow)
  const down = width < 620
  const total = Math.min(width, MOST)
  const most = Math.max(...all.map((column) => column.length))
  const boxes: Box[] = []
  const height = down ? all.length * DOWN.h + (all.length - 1) * DOWN.between : most * WIDE.h + (most - 1) * WIDE.gap
  for (const [i, column] of all.entries()) {
    for (const [j, id] of column.entries()) {
      if (down) {
        const w = Math.min(132, (total - (column.length - 1) * DOWN.gap) / column.length)
        const start = (total - column.length * w - (column.length - 1) * DOWN.gap) / 2
        boxes.push({ id, x: start + j * (w + DOWN.gap), y: i * (DOWN.h + DOWN.between), w, h: DOWN.h })
      } else {
        const start = (height - column.length * WIDE.h - (column.length - 1) * WIDE.gap) / 2
        const x = all.length > 1 ? (i * (total - WIDE.w)) / (all.length - 1) : 0
        boxes.push({ id, x, y: start + j * (WIDE.h + WIDE.gap), w: WIDE.w, h: WIDE.h })
      }
    }
  }
  const box = new Map(boxes.map((b) => [b.id, b]))
  const across = (b: Box) => (down ? b.x : b.y)

  /** Where along a box's side a line meets it: its lines share the side, in the order of their other ends. */
  const port = (edge: FlowEdge, end: "from" | "to") => {
    const other = end === "from" ? "to" : "from"
    const here = flow.edges.filter((e) => e[end] === edge[end]).sort((a, b) => across(box.get(a[other])!) - across(box.get(b[other])!))
    const b = box.get(edge[end])!
    return (here.indexOf(edge) + 1) / (here.length + 1) * (down ? b.w : b.h)
  }

  const labels: Rect[] = []
  const lines = flow.edges.filter((edge) => edge.from !== edge.to).map((edge) => {
    const [a, b] = [box.get(edge.from)!, box.get(edge.to)!]
    const [x1, y1] = down ? [a.x + port(edge, "from"), a.y + a.h] : [a.x + a.w, a.y + port(edge, "from")]
    const [x2, y2] = down ? [b.x + port(edge, "to"), b.y] : [b.x, b.y + port(edge, "to")]
    const [cx, cy] = down ? [0, (y2 - y1) / 2] : [(x2 - x1) / 2, 0]
    const at = (n: number) => Math.round(n * 10) / 10

    const label = labelOf(flow, edge)
    const size = { w: label.length * LABEL.letter + LABEL.pad, h: LABEL.h }
    const places = PLACES.map((t) => {
      const [near, far] = [(1 - t) ** 3 + 3 * (1 - t) ** 2 * t, 3 * (1 - t) * t ** 2 + t ** 3]
      const bend = 3 * (1 - t) * t * (1 - 2 * t)
      const [x, y] = [near * x1 + far * x2 + bend * cx, near * y1 + far * y2 + bend * cy]
      return { x: x - size.w / 2, y: y - size.h / 2, ...size }
    })
    // Where there is no room at all, a number may touch another, and still never goes under a box
    const clearOf = (those: Rect[]) => places.find((one) => !those.some((other) => meet(one, other)))
    const place = clearOf([...boxes, ...labels]) ?? clearOf(boxes) ?? places[0]
    labels.push(place)

    return {
      ...edge,
      label,
      d: `M${at(x1)} ${at(y1)}C${at(x1 + cx)} ${at(y1 + cy)} ${at(x2 - cx)} ${at(y2 - cy)} ${at(x2)} ${at(y2)}`,
      x: place.x + place.w / 2,
      y: place.y + place.h / 2,
    }
  })
  return { boxes, lines, width: total, height, down }
}
