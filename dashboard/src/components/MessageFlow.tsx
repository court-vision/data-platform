import { useLayoutEffect, useMemo, useRef, useState } from "react"
import { Link } from "react-router"

import { flowOf, layout, standing } from "@/lib/messageFlow"
import { NOBODY, type Page } from "@/lib/messages"
import s from "@/components/sheet.module.css"
import m from "@/components/messages.module.css"

/** What the drawing is laid out for until its own width is known. */
const FIRST_WIDTH = 960

/**
 * The services and what flows between them, left to right on a desk and top to bottom on a phone. A box is a
 * service or a program of one, and narrows the page to what it says and hears; a line is a contract, and opens it.
 */
export function MessageFlow({ page, doc, who, link }: { page: Page; doc: string | null; who: string | null; link: (to: { doc?: string | null; who?: string | null }) => string }) {
  const frame = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(FIRST_WIDTH)
  useLayoutEffect(() => {
    if (!frame.current) return
    const observer = new ResizeObserver(([entry]) => setWidth(Math.round(entry.contentRect.width)))
    setWidth(frame.current.clientWidth)
    observer.observe(frame.current)
    return () => observer.disconnect()
  }, [])

  const flow = useMemo(() => flowOf(page), [page])
  const drawn = useMemo(() => layout(flow, width), [flow, width])
  const [over, setOver] = useState<string | null>(null)

  // A box under the pointer comes first, then the program the page is narrowed to, then the contract.
  const box = over ?? (who === NOBODY ? null : who)
  const lit = (line: { document: string; from: string; to: string }) => {
    if (box) return line.from === box || line.to === box
    return doc ? line.document === doc : null
  }
  const boxLit = (id: string) => {
    if (!(box ?? doc)) return null
    const lines = drawn.lines.filter(lit)
    return id === box || lines.some((line) => line.from === id || line.to === id)
  }
  // Two contracts of one service are told apart by name; a service with one needs none.
  const several = (service: string) => new Set(flow.edges.filter((edge) => edge.from === service).map((edge) => edge.document)).size > 1

  return (
    <div ref={frame} className={m.flow}>
      <div className={m.canvas} style={{ width: drawn.width, height: drawn.height }}>
        <svg width={drawn.width} height={drawn.height} className={m.lines} aria-hidden>
          {drawn.lines.map((line) => (
            <path key={`${line.document}-${line.to}`} d={line.d} className={m.line} data-kept={line.kept} data-lit={lit(line) ?? undefined} data-silent={line.messages === null || undefined} />
          ))}
        </svg>
        {!drawn.down &&
          drawn.lines.map((line) => (
            <Link
              key={`${line.document}-${line.to}`}
              to={link({ doc: line.document, who: line.to })}
              className={m.lineLabel}
              data-lit={lit(line) ?? undefined}
              style={{ left: line.x, top: line.y }}
              title={`What ${line.to} reads of ${line.document}`}
              preventScrollReset
            >
              {several(line.from) ? `${line.document} · ` : ""}
              {line.messages === null ? "?" : line.messages}
            </Link>
          ))}
        {drawn.boxes.map((place) => {
          const node = flow.nodes.find((n) => n.id === place.id)!
          const { text, tone } = standing(node, page)
          return (
            <Link
              key={place.id}
              to={link({ who: who === place.id ? null : place.id, doc: null })}
              className={m.box}
              aria-current={who === place.id || undefined}
              data-lit={boxLit(place.id) ?? undefined}
              data-silent={node.silent || undefined}
              style={{ left: place.x, top: place.y, width: place.w, height: place.h }}
              onPointerEnter={() => setOver(place.id)}
              onPointerLeave={() => setOver(null)}
              title={who === place.id ? "Show everything again" : `Only what ${place.id} says and hears`}
              preventScrollReset
            >
              <span className={m.boxName}>{place.id}</span>
              <span className={m.boxNote} data-tone={tone}>
                {text}
              </span>
            </Link>
          )
        })}
      </div>
      <ul className={`${s.legend} ${m.key}`}>
        <li>
          <svg width="22" height="6" aria-hidden>
            <path d="M0 3H22" className={m.line} data-kept="true" />
          </svg>
          kept in a journal, or passed on
        </li>
        <li>
          <svg width="22" height="6" aria-hidden>
            <path d="M0 3H22" className={m.line} data-kept="false" />
          </svg>
          asked and answered at once
        </li>
        {flow.edges.some((edge) => edge.messages === null) && (
          <li>
            <svg width="22" height="6" aria-hidden>
              <path d="M1 3H22" className={m.line} data-silent />
            </svg>
            no word yet of what it uses
          </li>
        )}
        {!drawn.down && <li>A number is how many messages the reader meets</li>}
      </ul>
    </div>
  )
}
