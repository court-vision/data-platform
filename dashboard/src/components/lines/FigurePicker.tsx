import { FIGURES, overshoot, share, type Average } from "@/lib/lines"
import l from "./lines.module.css"

/** The share over or under that fills half of a chip's bar. */
const FULL = 0.12

/**
 * The figure the whole view is read in, and how each one is doing: the number is how far over or under its
 * projections were, and the bar leans the same way.
 */
export function FigurePicker({
  averages,
  value,
  onChange,
}: {
  averages: Readonly<Record<string, Average | null>>
  value: string
  onChange: (key: string) => void
}) {
  return (
    <div className={l.figures} role="group" aria-label="Stat">
      {FIGURES.map(({ key, label, words }) => {
        const average = averages[key] ?? null
        const over = overshoot(average)
        const reach = Math.min(1, Math.abs(over ?? 0) / FULL) * 50
        return (
          <button
            key={key}
            type="button"
            className={l.figure}
            aria-pressed={key === value}
            aria-label={
              average ? `${words}: projected ${average.projected.toFixed(1)}, actual ${average.actual.toFixed(1)}` : words
            }
            onClick={() => onChange(key)}
          >
            <span className={l.figureName}>{label}</span>
            <span className={l.figureOver}>{over == null ? "" : share(over, 0)}</span>
            <span className={l.figureBar} aria-hidden>
              {over != null && <span style={{ left: `${over > 0 ? 50 : 50 - reach}%`, width: `${reach}%` }} />}
            </span>
          </button>
        )
      })}
    </div>
  )
}
