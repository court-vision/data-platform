import { useState, type KeyboardEvent, type PointerEvent } from "react"

import { Block, Choice, Notice } from "@/components/blocks"
import { useHardware } from "@/hooks/useMetrics"
import { describeSlice, linePath, MEASURES, newest, place, roundTop, sliceAt, timeOf, timeTicks, WINDOWS, type Hardware, type HardwareWindow, type Measure } from "@/lib/hardware"
import { roveIndex, ticks } from "@/lib/runs"
import c from "./chart.module.css"
import h from "./hardware.module.css"
import s from "./sheet.module.css"

interface Props {
  window: HardwareWindow
  onWindow: (value: HardwareWindow) => void
  /** The services that the newest sum is without. */
  notIn: readonly string[]
}

/** What the whole project takes: every service's memory and processor added up, over time. */
export function ProjectHardware({ window, onWindow, notIn }: Props) {
  const { data, error } = useHardware(window)
  const said = data !== undefined && newest(data.slices) >= 0
  return (
    <Block
      title="All services together"
      // The last window's lines stay while another loads, under their own name
      note={data && data.window !== window ? `the last ${data.window}, while ${window} loads` : "memory and processor, added up"}
      right={<Choice label="Over" options={WINDOWS} value={window} onChange={onWindow} />}
      text={said && notIn.length > 0 && `The newest numbers are without ${listed(notIn)}, which ${notIn.length === 1 ? "hasn't said what it takes" : "haven't said what they take"} in the last 24 hours.`}
    >
      {data && error && <Notice>Could not refresh it: {error.message} Showing the last good data.</Notice>}
      {said ? (
        <Lines data={data} />
      ) : (
        <p className={s.empty}>{data ? "No service said what it takes in this time." : error ? `Could not load it: ${error.message}` : "Adding them up"}</p>
      )}
    </Block>
  )
}

function listed(names: readonly string[]): string {
  return names.length < 2 ? names.join() : `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`
}

/** One line above the other, since a GB and a percent have no scale in common. The pointer or the arrow keys pick a time in both. */
function Lines({ data }: { data: Hardware }) {
  // Two times, so that the pointer leaves behind what the keys picked
  const [pointed, setPointed] = useState<number | null>(null)
  const [keyed, setKeyed] = useState<number | null>(null)
  const { slices } = data
  const active = sliceAt(data, pointed ?? keyed)
  const shown = active ?? newest(slices)

  function onKeyDown(event: KeyboardEvent) {
    if (event.altKey || event.ctrlKey || event.metaKey) return
    const next = roveIndex(event.key, shown, slices.length)
    if (next == null) return
    event.preventDefault() // the arrows, Home and End would scroll the page
    setPointed(null)
    setKeyed(timeOf(data, next))
  }

  function onPointer(event: PointerEvent) {
    const { left, width } = event.currentTarget.getBoundingClientRect()
    setPointed(timeOf(data, Math.max(0, Math.min(slices.length - 1, Math.floor(((event.clientX - left) / width) * slices.length)))))
  }

  return (
    <figure className={`${c.figure} ${h.figure}`}>
      <div
        className={h.chart}
        role="group"
        tabIndex={0}
        aria-label="Memory and processor of all services together, oldest first. Arrow keys move through the time."
        onKeyDown={onKeyDown}
        onBlur={() => setKeyed(null)}
      >
        {MEASURES.map((measure) => (
          <Line key={measure.key} measure={measure} slices={slices} shown={shown} active={active} onPointer={onPointer} onLeave={() => setPointed(null)} />
        ))}
        <div className={h.times} aria-hidden>
          {timeTicks(data).map(({ at, label }) => (
            <span key={at} className={h.time} style={{ left: `${at}%` }}>
              {label}
            </span>
          ))}
        </div>
      </div>
      <figcaption className={`${c.caption} ${h.caption}`} aria-live="polite">
        {describeSlice(data, shown)}
      </figcaption>
    </figure>
  )
}

interface LineProps {
  measure: Measure
  slices: Hardware["slices"]
  /** Whose number stands beside the name. */
  shown: number
  /** The one under the pointer, if any. */
  active: number | null
  onPointer: (event: PointerEvent) => void
  onLeave: () => void
}

function Line({ measure: { key, label, format, tick }, slices, shown, active, onPointer, onLeave }: LineProps) {
  const values = slices.map((slice) => slice[key])
  const top = roundTop(Math.max(0, ...values.map((value) => value ?? 0)))
  const value = values[shown]
  return (
    <div>
      <div className={h.head}>
        <span className={h.label}>{label}</span>
        <span className={h.value}>{value == null ? "—" : format(value)}</span>
      </div>
      <div className={h.row}>
        <div className={h.axis} aria-hidden>
          {ticks(top).map((at) => (
            <span key={at} className={h.tick} style={{ top: `${100 - (at / top) * 100}%` }}>
              {tick(at)}
            </span>
          ))}
        </div>
        <div className={h.plot} onPointerDown={onPointer} onPointerMove={onPointer} onPointerLeave={onLeave}>
          <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden>
            {[0, 50, 100].map((y) => (
              <line key={y} x1={0} x2={100} y1={y} y2={y} className={c.gridline} strokeWidth={1} vectorEffect="non-scaling-stroke" />
            ))}
            <path d={linePath(values, top)} className={h.line} vectorEffect="non-scaling-stroke" />
          </svg>
          {active !== null && <span className={h.cursor} style={{ left: `${place(active, slices.length)}%` }} />}
          {value != null && <span className={h.dot} style={{ left: `${place(shown, slices.length)}%`, top: `${100 - (value / top) * 100}%` }} />}
        </div>
      </div>
    </div>
  )
}
