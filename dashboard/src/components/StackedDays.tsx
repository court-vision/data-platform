import type { KeyboardEvent } from "react"

import { useBarFocus } from "@/hooks/useBarFocus"
import { columnPath, roveIndex } from "@/lib/runs"
import { formatDay } from "@/lib/time"
import s from "./sheet.module.css"
import c from "./chart.module.css"

const PLOT_WIDTH = 756
const PLOT_HEIGHT = 120
const PLOT_TOP = 8 // room for the top tick's label
const HEIGHT = PLOT_TOP + PLOT_HEIGHT + 4
const GAP = 2 // the surface between stacked segments
const RADIUS = 2

/** What a column is split into: one colour each, from the bottom up. */
export interface Part<K extends string = string> {
  key: K
  label: string
  note?: string
  /** A CSS colour, such as `var(--up)`. */
  fill: string
}

export interface StackedDay<K extends string = string> {
  /** `YYYY-MM-DD` */
  day: string
  parts: Partial<Record<K, number>>
}

/**
 * One column per UTC day, oldest on the left, each split into the parts it is made of. Colour is the part, so the key
 * names each one, and `describe` gives the same numbers in text: in the caption for the day pointed at or focused, and
 * to a screen reader. A part that is there is never too small to see.
 */
export function StackedDays<K extends string, D extends StackedDay<K>>({
  days,
  parts,
  top,
  tick,
  label,
  describe,
  inAll,
  least = 0.75,
}: {
  days: readonly D[]
  parts: readonly Part<K>[]
  /** The value at the top of the scale. */
  top: number
  tick: (value: number) => string
  label: string
  describe: (day: D) => string
  /** What the whole window comes to, in the caption while no day is pointed at. */
  inAll: string
  /** The height of the smallest part, of the plot's 120. */
  least?: number
}) {
  const { hovered, setHovered, cursor, attach } = useBarFocus("day")
  const slot = PLOT_WIDTH / days.length
  const width = Math.max(2, Math.min(24, slot * 0.7))
  const hoveredDay = days.find((day) => day.day === hovered)
  const at = days.findIndex((day) => day.day === cursor)
  const tabStop = at === -1 ? days.length - 1 : at

  function onKeyDown(event: KeyboardEvent<SVGGElement>) {
    if (event.altKey || event.ctrlKey || event.metaKey) return
    const next = roveIndex(event.key, tabStop, days.length)
    if (next == null) return
    event.preventDefault()
    ;(event.currentTarget.children[next] as SVGGElement | undefined)?.focus()
  }

  const gridlines = [0, top / 2, top]
  const y = (value: number) => PLOT_TOP + PLOT_HEIGHT - (value / top) * PLOT_HEIGHT

  return (
    <figure className={c.figure}>
      <div className={c.plotRow}>
        <div className={c.axis} aria-hidden>
          {gridlines.map((value) => (
            <span key={value} className={c.axisLabel} style={{ top: `${(y(value) / HEIGHT) * 100}%` }}>
              {tick(value)}
            </span>
          ))}
        </div>
        <svg
          ref={attach}
          viewBox={`0 0 ${PLOT_WIDTH} ${HEIGHT}`}
          role="group"
          tabIndex={-1}
          aria-label={`${label} per day over the last ${days.length} days, oldest first. Arrow keys move between days.`}
          className={`${c.plot} ${c.stacked}`}
          data-hovering={hovered ? "true" : undefined}
          onMouseLeave={() => setHovered(null)}
        >
          {gridlines.map((value) => (
            <line key={value} x1={0} x2={PLOT_WIDTH} y1={y(value)} y2={y(value)} className={c.gridline} strokeWidth={1} vectorEffect="non-scaling-stroke" />
          ))}
          <g onKeyDown={onKeyDown}>
            {days.map((day, index) => {
              const x = index * slot + (slot - width) / 2
              const stack = parts.filter((part) => (day.parts[part.key] ?? 0) > 0)
              let base = PLOT_TOP + PLOT_HEIGHT
              return (
                <g
                  key={day.day}
                  data-day={day.day}
                  data-active={hovered === day.day ? "true" : undefined}
                  role="img"
                  tabIndex={index === tabStop ? 0 : -1}
                  aria-label={describe(day)}
                  className={c.day}
                  onMouseEnter={() => setHovered(day.day)}
                >
                  <rect className={c.dayHit} x={index * slot} y={PLOT_TOP} width={slot} height={PLOT_HEIGHT} fill="transparent" />
                  {stack.map((part, i) => {
                    const full = ((day.parts[part.key] ?? 0) / top) * PLOT_HEIGHT
                    // The gap comes out of the segment above it, so the column keeps its height
                    const gap = i > 0 ? GAP : 0
                    const height = Math.max(full - gap, least)
                    const segmentTop = base - gap - height
                    base = segmentTop
                    const last = i === stack.length - 1
                    return last ? (
                      <path key={part.key} style={{ fill: part.fill }} className={c.segment} d={columnPath(x, segmentTop, width, height, segmentTop + height, RADIUS)} />
                    ) : (
                      <rect key={part.key} style={{ fill: part.fill }} className={c.segment} x={x} y={segmentTop} width={width} height={height} />
                    )
                  })}
                </g>
              )
            })}
          </g>
        </svg>
      </div>

      <figcaption className={c.caption}>
        <span>{hoveredDay ? describe(hoveredDay) : `${formatDay(days[0].day)} → ${formatDay(days[days.length - 1].day)} · ${inAll}`}</span>
        <ul className={s.legend} aria-label="Key">
          {parts.map((part) => (
            <li key={part.key} title={part.note}>
              <span className={s.swatch} style={{ background: part.fill }} aria-hidden />
              {part.label}
            </li>
          ))}
        </ul>
      </figcaption>
    </figure>
  )
}
