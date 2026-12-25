import { useState, type KeyboardEvent } from "react"

import { useBarFocus } from "@/hooks/useBarFocus"
import { useWidth } from "@/hooks/useWidth"
import { scale, share, signed, ticksOver, type Trend } from "@/lib/lines"
import { roveIndex } from "@/lib/runs"
import { formatDay } from "@/lib/time"
import l from "./lines.module.css"

export interface ChartNight {
  game_date: string
  projected: number
  /** Null: he did not play. */
  actual: number | null
  changes: readonly string[]
  /** What the tooltip says under the numbers. */
  note: string
}

const LEFT = 40
const RIGHT = 14
const TOP = 26
const PLOT = 214
const GAP = 30
const TREND = 58
const FOOT = 22
const LABEL_WIDTH = 58
/** Under this the strip's title says less, to stay clear of its last value. */
const NARROW = 620
/** A letter of a flag's name, about. */
const LETTER = 6

/**
 * Projected against actual, a night at a time: the line is what was projected, the dots are what happened, and a stem
 * joins the two. Flags mark the nights the model had something new. Under it, on the same nights, whether the model is
 * getting better: how much closer it was than the usual lines alone over the four weeks to each night.
 */
export function SeasonChart({
  nights,
  trend,
  open,
  onOpen,
  words,
  label,
}: {
  nights: readonly ChartNight[]
  trend: readonly Trend[] | null
  open: string | null
  onOpen: (night: string) => void
  words: string
  label: string
}) {
  const [frame, width] = useWidth()
  const { hovered, setHovered, cursor, attach } = useBarFocus("night")
  const [pointer, setPointer] = useState(false)

  const height = TOP + PLOT + (trend ? GAP + TREND : 0) + FOOT
  const inner = Math.max(0, width - LEFT - RIGHT)
  const slot = nights.length ? inner / nights.length : inner
  const middle = (i: number) => LEFT + slot * (i + 0.5)

  const ticks = ticksOver(nights.flatMap((night) => (night.actual == null ? [night.projected] : [night.projected, night.actual])))
  const y = scale([ticks[0], ticks[ticks.length - 1]], [TOP + PLOT, TOP])
  const digits = ticks.some((tick) => tick % 1 !== 0) ? 1 : 0

  const values = trend?.flatMap((one) => (one.closer == null ? [] : [one.closer])) ?? []
  const reach = Math.max(0.01, ...values.map(Math.abs)) * 1.1
  const zero = TOP + PLOT + GAP + (values.some((value) => value < 0) ? TREND / 2 : TREND)
  const trendY = (value: number) => zero - (value / reach) * (values.some((one) => one < 0) ? TREND / 2 : TREND - 6)

  const line = nights.map((night, i) => `${middle(i).toFixed(1)},${y(night.projected).toFixed(1)}`).join(" ")
  const trendLine = trend
    ?.map((one, i) => (one.closer == null ? null : `${middle(i).toFixed(1)},${trendY(one.closer).toFixed(1)}`))
    .filter(Boolean)
    .join(" ")

  const at = nights.findIndex((night) => night.game_date === (cursor ?? open))
  const tabStop = at === -1 ? nights.length - 1 : at
  const pointed = nights.findIndex((night) => night.game_date === hovered)
  const flags = nights.flatMap((night, i) => (night.changes.length > 0 ? [{ x: middle(i) - slot / 2, text: night.changes.join(", ") }] : []))
  const every = Math.max(1, Math.ceil(LABEL_WIDTH / Math.max(slot, 1)))
  const radius = slot > 14 ? 4 : slot > 8 ? 3 : 2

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
    <div ref={frame} className={l.chart} style={{ height }} onPointerDown={() => setPointer(true)} onKeyDown={() => setPointer(false)}>
      {width > 0 && nights.length > 0 && (
        <svg ref={attach} width={width} height={height} role="group" aria-label={label} onMouseLeave={() => setHovered(null)} data-pointer={pointer || undefined}>
          {ticks.map((tick) => (
            <g key={tick}>
              <line x1={LEFT} x2={width - RIGHT} y1={y(tick)} y2={y(tick)} className={l.grid} />
              <text x={LEFT - 8} y={y(tick)} dy="0.32em" className={l.tick} textAnchor="end">
                {tick.toFixed(digits)}
              </text>
            </g>
          ))}

          {nights.map((night, i) =>
            i % every === (nights.length - 1) % every ? (
              <text key={night.game_date} x={middle(i)} y={height - 6} className={l.tick} textAnchor="middle">
                {formatDay(night.game_date)}
              </text>
            ) : null,
          )}

          {flags.map((flag, i) => {
            const room = (flags[i + 1]?.x ?? width) - flag.x - 16
            return (
              <g key={flag.x} className={l.flag}>
                <line x1={flag.x} x2={flag.x} y1={12} y2={trend ? TOP + PLOT + GAP + TREND : TOP + PLOT} />
                <path d={`M${flag.x} 4h9l-3 4 3 4h-9z`} />
                {flag.text.length * LETTER < room && (
                  <text x={flag.x + 13} y={12} className={l.flagName}>
                    {flag.text}
                  </text>
                )}
              </g>
            )
          })}

          {trend && (
            <>
              <text x={LEFT} y={TOP + PLOT + GAP - 7} className={l.stripTitle}>
                {width < NARROW ? "CLOSER THAN USUAL LINES ALONE" : "HOW MUCH CLOSER THAN USUAL LINES ALONE, OVER THE FOUR WEEKS TO EACH NIGHT"}
              </text>
              <line x1={LEFT} x2={width - RIGHT} y1={zero} y2={zero} className={l.zero} />
              <text x={LEFT - 8} y={zero} dy="0.32em" className={l.tick} textAnchor="end">
                0%
              </text>
              {trendLine && <polyline points={trendLine} className={l.trend} />}
              {values.length > 0 && (
                <text
                  x={width - RIGHT}
                  y={trendY(values[values.length - 1]) - 8}
                  className={l.trendEnd}
                  textAnchor="end"
                >
                  {share(values[values.length - 1])}
                </text>
              )}
            </>
          )}

          <g onKeyDown={onKeyDown}>
            {nights.map((night, i) => (
              <g
                key={night.game_date}
                data-night={night.game_date}
                data-active={hovered === night.game_date || undefined}
                role="button"
                tabIndex={i === tabStop ? 0 : -1}
                aria-pressed={open === night.game_date}
                aria-label={describe(night, words)}
                className={l.night}
                onMouseEnter={() => setHovered(night.game_date)}
                onClick={() => onOpen(night.game_date)}
              >
                <rect className={l.hit} x={middle(i) - slot / 2} y={TOP - 8} width={slot} height={height - TOP - FOOT + 8} />
                {night.actual != null && (
                  <line x1={middle(i)} x2={middle(i)} y1={y(night.projected)} y2={y(night.actual)} className={l.stem} />
                )}
              </g>
            ))}
          </g>

          <polyline points={line} className={l.projectedLine} />
          <g className={l.dots}>
            {nights.map((night, i) => (
              <g key={night.game_date} data-open={open === night.game_date || undefined} data-active={hovered === night.game_date || undefined}>
                <circle cx={middle(i)} cy={y(night.projected)} r={radius - 1.5} className={l.projectedDot} />
                {night.actual != null ? (
                  <circle cx={middle(i)} cy={y(night.actual)} r={radius} className={l.actualDot} />
                ) : (
                  <path d={`M${middle(i) - 3} ${TOP + PLOT - 7}l6 6m0-6l-6 6`} className={l.absent} />
                )}
              </g>
            ))}
          </g>
        </svg>
      )}
      {pointed >= 0 && <Tip night={nights[pointed]} closer={trend?.[pointed]?.closer ?? null} x={middle(pointed)} width={width} />}
    </div>
  )
}

function describe(night: ChartNight, words: string): string {
  const actual = night.actual == null ? "did not play" : `actual ${night.actual.toFixed(1)}`
  const fresh = night.changes.length ? `, new in the model: ${night.changes.join(", ")}` : ""
  return `${formatDay(night.game_date)}: ${words} projected ${night.projected.toFixed(1)}, ${actual}${fresh}`
}

function Tip({ night, closer, x, width }: { night: ChartNight; closer: number | null; x: number; width: number }) {
  const right = x > width / 2
  return (
    <div className={l.tip} style={right ? { right: width - x + 14 } : { left: x + 14 }} aria-hidden>
      <strong>{formatDay(night.game_date)}</strong>
      <dl>
        <dt data-key="projected">Projected</dt>
        <dd>{night.projected.toFixed(1)}</dd>
        <dt data-key="actual">Actual</dt>
        <dd>{night.actual == null ? "didn't play" : night.actual.toFixed(1)}</dd>
        {night.actual != null && (
          <>
            <dt>{night.projected > night.actual ? "Too high by" : "Too low by"}</dt>
            <dd>{signed(Math.abs(night.projected - night.actual)).replace("+", "")}</dd>
          </>
        )}
        {closer != null && (
          <>
            <dt>Four weeks to it</dt>
            <dd>{share(closer)}</dd>
          </>
        )}
      </dl>
      <span>{night.note}</span>
      {night.changes.length > 0 && <span className={l.tipNew}>New in the model: {night.changes.join(", ")}</span>}
    </div>
  )
}
