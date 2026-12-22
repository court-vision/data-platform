import { useCallback, useState, type KeyboardEvent } from "react"

import { formatNumber, formatSigned, symmetricTop, type ModelNight } from "@/lib/model"
import { roveIndex } from "@/lib/runs"
import { formatDay } from "@/lib/time"
import s from "./sheet.module.css"
import c from "./chart.module.css"
import m from "./model.module.css"

const PLOT_WIDTH = 756
const HALF = 66 // from zero to the top of the scale
const PLOT_TOP = 8 // room for the top tick's label
const HEIGHT = PLOT_TOP + HALF * 2 + 8
const ZERO = PLOT_TOP + HALF
const RADIUS = 2

export function describeNight(night: ModelNight): string {
  if (night.points_lean == null) return `${formatDay(night.game_date)} · nobody played`
  return [
    formatDay(night.game_date),
    `${formatSigned(night.points_lean)} points a line`,
    `${formatSigned(night.trailing_lean)} over the four weeks to it`,
    `average miss ${formatNumber(night.points_miss)}`,
    `${night.lines.toLocaleString()} lines`,
    ...(night.new_weights ? [["new weights", ...night.new_weights].join(" ")] : []),
  ].join(" · ")
}

/** A column from zero, rounded at its data end, up or down. */
function columnPath(x: number, y: number, width: number): string {
  const up = y < ZERO
  const r = Math.min(RADIUS, width / 2, Math.abs(ZERO - y)) * (up ? 1 : -1)
  const rx = Math.abs(r)
  return `M${x} ${ZERO}V${y + r}Q${x} ${y} ${x + rx} ${y}H${x + width - rx}Q${x + width} ${y} ${x + width} ${y + r}V${ZERO}Z`
}

/**
 * How far each night's lines ran high (up) or low (down), and the same over
 * the four weeks ending that night: one night is mostly luck, the line is what
 * lasts. A dashed rule marks new weights. A night opens its players below.
 */
export function ModelChart({ nights, open, onOpen }: { nights: ModelNight[]; open: string | null; onOpen: (night: string) => void }) {
  const [hovered, setHovered] = useState<string | null>(null)
  const [cursor, setCursor] = useState<string | null>(null)

  // As in SpendChart: Chrome sends no `focusin` for SVG elements, so focus is
  // caught on the way down with the native events.
  const attach = useCallback((svg: SVGSVGElement | null) => {
    if (!svg) return
    const onFocus = (event: FocusEvent) => {
      const night = (event.target as Element | null)?.closest<SVGGElement>("[data-night]")?.dataset.night ?? null
      setHovered(night)
      if (night) setCursor(night)
    }
    const onBlur = () => setHovered(null)
    svg.addEventListener("focus", onFocus, true)
    svg.addEventListener("blur", onBlur, true)
    return () => {
      svg.removeEventListener("focus", onFocus, true)
      svg.removeEventListener("blur", onBlur, true)
    }
  }, [])

  if (nights.length === 0) return <p className={s.empty}>No nights in this window.</p>

  const top = symmetricTop(nights.flatMap((night) => [night.points_lean, night.trailing_lean]))
  const slot = PLOT_WIDTH / nights.length
  const width = Math.max(2, Math.min(24, slot * 0.6))
  const y = (value: number) => ZERO - (value / top) * HALF
  const middle = (index: number) => index * slot + slot / 2
  // a change on the first night shown has nothing before it to be drawn against
  const changes = nights.flatMap((night, index) => (index > 0 && night.new_weights ? [index] : []))
  const line = nights
    .map((night, index) => (night.trailing_lean == null ? null : `${middle(index).toFixed(1)},${y(night.trailing_lean).toFixed(1)}`))
    .filter(Boolean)
    .join(" ")
  const at = nights.findIndex((night) => night.game_date === (cursor ?? open))
  const tabStop = at === -1 ? nights.length - 1 : at
  const shown = nights.find((night) => night.game_date === hovered)

  function onKeyDown(event: KeyboardEvent<SVGGElement>) {
    if (event.altKey || event.ctrlKey || event.metaKey) return
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault()
      onOpen(nights[tabStop].game_date)
      return
    }
    const next = roveIndex(event.key, tabStop, nights.length)
    if (next == null) return
    event.preventDefault()
    ;(event.currentTarget.children[next] as SVGGElement | undefined)?.focus()
  }

  return (
    <figure className={`${c.figure} ${m.viz}`}>
      <div className={c.plotRow}>
        <div className={c.axis} aria-hidden>
          {[top, 0, -top].map((value) => (
            <span key={value} className={c.axisLabel} style={{ top: `${(y(value) / HEIGHT) * 100}%` }}>
              {formatSigned(value, 0)}
            </span>
          ))}
        </div>
        <svg
          ref={attach}
          viewBox={`0 0 ${PLOT_WIDTH} ${HEIGHT}`}
          role="group"
          tabIndex={-1}
          aria-label={`Points a line ran high or low on each of ${nights.length} nights, oldest first. Arrow keys move between nights; Enter lists a night's players.`}
          className={`${c.plot} ${m.plot}`}
          data-hovering={hovered ? "true" : undefined}
          onMouseLeave={() => setHovered(null)}
        >
          {[top, -top].map((value) => (
            <line key={value} x1={0} x2={PLOT_WIDTH} y1={y(value)} y2={y(value)} className={c.gridline} strokeWidth={1} vectorEffect="non-scaling-stroke" />
          ))}
          <g onKeyDown={onKeyDown}>
            {nights.map((night, index) => (
              <g
                key={night.game_date}
                data-night={night.game_date}
                data-active={hovered === night.game_date ? "true" : undefined}
                role="button"
                aria-pressed={open === night.game_date}
                tabIndex={index === tabStop ? 0 : -1}
                aria-label={describeNight(night)}
                className={m.column}
                onMouseEnter={() => setHovered(night.game_date)}
                onClick={() => onOpen(night.game_date)}
              >
                <rect className={m.hit} x={index * slot} y={PLOT_TOP} width={slot} height={HALF * 2} fill="transparent" />
                {night.points_lean != null && <path className={m.columnBar} d={columnPath(middle(index) - width / 2, y(night.points_lean), width)} />}
              </g>
            ))}
          </g>
          <line x1={0} x2={PLOT_WIDTH} y1={ZERO} y2={ZERO} className={m.zero} strokeWidth={1} vectorEffect="non-scaling-stroke" />
          {changes.map((index) => (
            <line key={index} x1={index * slot} x2={index * slot} y1={PLOT_TOP} y2={PLOT_TOP + HALF * 2} className={m.change} vectorEffect="non-scaling-stroke" />
          ))}
          {line && <polyline points={line} className={m.trailing} vectorEffect="non-scaling-stroke" />}
        </svg>
      </div>

      <figcaption className={c.caption}>
        <span>
          {shown
            ? describeNight(shown)
            : `${formatDay(nights[0].game_date)} → ${formatDay(nights[nights.length - 1].game_date)} · up is a line that said too much`}
        </span>
        <ul className={s.legend} aria-label="Key">
          <li>
            <span className={m.keyColumn} aria-hidden /> One night
          </li>
          <li>
            <span className={m.keyLine} aria-hidden /> Four weeks to it
          </li>
          {changes.length > 0 && (
            <li>
              <span className={m.keyChange} aria-hidden /> New weights
            </li>
          )}
        </ul>
      </figcaption>
    </figure>
  )
}
