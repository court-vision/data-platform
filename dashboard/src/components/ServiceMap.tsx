import { TriangleAlert } from "lucide-react"
import { useState } from "react"

import { useWidth } from "@/hooks/useWidth"
import {
  BEHIND,
  CARD_HEIGHT,
  corner,
  describeLine,
  draw,
  figureOf,
  layout,
  lineLabel,
  LINES,
  MAP_MIN,
  metricOf,
  moving,
  readings,
  SERVICES,
  type MetricsNow,
  type Reading,
  type State,
} from "@/lib/services"
import { formatMs } from "@/lib/latency"
import { formatClockCentral, relativeTime } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import m from "./serviceMap.module.css"

interface Props {
  now: MetricsNow
  /** The service whose metrics the page shows, or null for all of them. */
  selected: string | null
  onSelect: (service: string | null) => void
}

/**
 * The services as they are now: a card each, with what it measured over the last 24 hours, and between them what one asks
 * another, with the metric that times or counts it on the line. A narrow screen has no room for the lines: the same cards
 * stand in a grid.
 */
export function ServiceMap({ now, selected, onSelect }: Props) {
  const [ref, width] = useWidth()
  // The card the pointer or the keyboard is on, else the selected one: its lines stand out
  const [over, setOver] = useState<string | null>(null)
  const all = readings(now)
  const mapped = width >= MAP_MIN
  const room = layout(width)
  const lit = over ?? selected
  const others = [...all.keys()].filter((key) => !SERVICES.some((service) => service.key === key))

  const card = (key: string, place?: React.CSSProperties, bars = true) => (
    <Card
      key={key}
      bars={bars}
      reading={all.get(key)!}
      until={now.until}
      pressed={selected === key}
      style={place}
      onPress={() => onSelect(selected === key ? null : key)}
      onOver={(on) => setOver(on ? key : null)}
    />
  )

  return (
    <div ref={ref}>
      {mapped ? (
        <div className={m.map} style={{ height: room.height }}>
          <svg className={m.lines} width={room.width} height={room.height} aria-hidden>
            {LINES.map((line) => {
              const { path, tip } = draw(line, room)
              const metric = metricOf(now, line)
              return (
                <g key={`${line.from} ${line.to}`} className={m.line} data-lit={lit === null ? undefined : lit === line.from || lit === line.to}>
                  <path d={path} />
                  {moving(metric, now) && <path d={path} className={m.moving} />}
                  <path d="M-6 -3.5 L0 0 L-6 3.5" transform={`translate(${tip.x} ${tip.y}) rotate(${tip.turn})`} />
                </g>
              )
            })}
          </svg>
          {LINES.map((line) => {
            const { label } = draw(line, room)
            const metric = metricOf(now, line)
            const said = lineLabel(metric, line)
            return (
              said && (
                <span
                  key={`${line.from} ${line.to}`}
                  className={m.lineLabel}
                  data-side={label.side}
                  data-lit={lit === null ? undefined : lit === line.from || lit === line.to}
                  style={{ left: label.x, top: label.y }}
                  title={describeLine(metric, line)}
                >
                  {said}
                </span>
              )
            )
          })}
          {SERVICES.map((service) => {
            const { x, y } = corner(service.at, room)
            return card(service.key, { position: "absolute", left: x, top: y, width: room.card, height: CARD_HEIGHT })
          })}
        </div>
      ) : (
        <div className={m.grid}>{SERVICES.map((service) => card(service.key))}</div>
      )}
      <p className={`${dk.label} ${m.behind}`}>Behind all of them</p>
      <div className={m.grid} style={mapped ? { gridTemplateColumns: `repeat(auto-fill, ${room.card}px)`, columnGap: room.gap } : undefined}>
        {[...BEHIND.map((service) => service.key), ...others.filter((key) => !BEHIND.some((service) => service.key === key))].map((key) => card(key, undefined, false))}
      </div>
    </div>
  )
}

const WORDS: Record<State, string | null> = { up: null, down: "down", unknown: "no word", asleep: "asleep" }

function describeState({ state, up }: Reading, until: string): string {
  const asked = up ? relativeTime(up.at, Date.parse(until)) : ""
  if (state === "up") return up ? `Up: it answered ${asked}${up.ms == null ? "" : `, in ${formatMs(up.ms)}`}` : "Up: what it says arrives"
  if (state === "down") return `Down: ${up?.why ?? "it doesn't answer"}`
  if (state === "asleep") return "Nobody asks it whether it is up, since that would wake it"
  return up ? `Nobody has said how it is since ${asked}: the watcher or moxie is silent` : "Nobody has said how it is yet"
}

function Card({
  bars,
  reading,
  until,
  pressed,
  style,
  onPress,
  onOver,
}: {
  bars: boolean
  reading: Reading
  until: string
  pressed: boolean
  style?: React.CSSProperties
  onPress: () => void
  onOver: (on: boolean) => void
}) {
  const { service, state, up, metrics, alerts } = reading
  const figures = service.figures.flatMap((figure) => {
    const value = figureOf(metrics, figure)
    return value === null ? [] : [{ label: figure.label, value, bad: figure.show === "failed" && value !== "0" }]
  })
  const answer = figures.length === 0 && up?.ms != null
  return (
    <button
      type="button"
      className={m.card}
      data-state={state}
      aria-pressed={pressed}
      style={style}
      onClick={onPress}
      onPointerEnter={() => onOver(true)}
      onPointerLeave={() => onOver(false)}
      onFocus={() => onOver(true)}
      onBlur={() => onOver(false)}
    >
      <span className={m.cardHead}>
        <span className={m.dot} data-state={state} title={describeState(reading, until)} role="img" aria-label={describeState(reading, until)} />
        <span className={m.name}>{service.label}</span>
        {alerts > 0 && (
          <span className={m.alerts} title={`${alerts} open ${alerts === 1 ? "alert" : "alerts"}`}>
            <TriangleAlert size={11} aria-hidden /> {alerts}
          </span>
        )}
        {WORDS[state] && <span className={m.word}>{WORDS[state]}</span>}
      </span>
      <span className={m.role}>{state === "down" && up?.why ? up.why : service.role}</span>
      {(figures.length > 0 || answer) && (
        <span className={m.figures}>
          {figures.map(({ label, value, bad }) => (
            <span key={label} className={m.figure}>
              <span className={m.value} data-bad={bad || undefined}>{value}</span>
              <span className={m.figureLabel}>{label}</span>
            </span>
          ))}
          {answer && (
            <span className={m.figure}>
              <span className={m.value}>{formatMs(up.ms)}</span>
              <span className={m.figureLabel}>to say it is up</span>
            </span>
          )}
        </span>
      )}
      {bars && metrics.length > 0 && <Hours reading={reading} until={until} />}
    </button>
  )
}

const HOUR_MS = 3_600_000
const TALLEST = 20

/** What a service measured, an hour a bar, its failures on top in red. */
function Hours({ reading: { hours, failedHours, failed }, until }: { reading: Reading; until: string }) {
  const most = Math.max(1, ...hours)
  const start = Date.parse(until) - hours.length * HOUR_MS
  const height = (n: number) => `${(n / most) * TALLEST}px`
  return (
    <span className={m.hours} role="img" aria-label={`The last 24 hours, ${failed === 0 ? "nothing" : failed.toLocaleString("en-US")} failed`}>
      {hours.map((n, hour) => (
        <span
          key={hour}
          className={m.hour}
          title={`${formatClockCentral(start + hour * HOUR_MS)} to ${formatClockCentral(start + (hour + 1) * HOUR_MS)}: ${n.toLocaleString("en-US")} measured${failedHours[hour] > 0 ? `, ${failedHours[hour].toLocaleString("en-US")} failed` : ""}`}
        >
          {failedHours[hour] > 0 && <span className={m.failed} style={{ height: height(failedHours[hour]) }} />}
          {n > failedHours[hour] && <span className={m.fine} style={{ height: height(n - failedHours[hour]) }} />}
        </span>
      ))}
    </span>
  )
}
