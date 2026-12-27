import { StackedDays } from "@/components/StackedDays"
import { featureLabel, featuresUsed, formatUsd, niceTop, type Day, type FeatureKey } from "@/lib/aiSpend"
import { formatDay } from "@/lib/time"
import s from "./sheet.module.css"
import a from "./aiSpend.module.css"

export function describeDay(day: Day): string {
  if (day.total === 0) return `${formatDay(day.day)} · nothing spent`
  const parts = (Object.entries(day.parts) as [FeatureKey, number][])
    .filter(([, cost]) => cost > 0)
    .sort((x, y) => y[1] - x[1])
    .map(([feature, cost]) => `${featureLabel(feature)} ${formatUsd(cost)}`)
  const open = day.open > 0 ? ` (${formatUsd(day.open)} still open)` : ""
  return `${formatDay(day.day)} · ${formatUsd(day.total)}${open} · ${parts.join(" · ")}`
}

/** Spend per UTC day, each column split by feature in the palette's order. The tables under it carry the same numbers. */
export function SpendChart({ days }: { days: Day[] }) {
  if (days.length === 0 || days.every((day) => day.total === 0)) {
    return <p className={s.empty}>Nothing spent in this window.</p>
  }
  return (
    <div className={a.viz}>
      <StackedDays
        days={days}
        parts={featuresUsed(days).map((feature) => ({ ...feature, fill: `var(--f-${feature.key})` }))}
        top={niceTop(Math.max(...days.map((day) => day.total)))}
        tick={(value) => formatUsd(value).replace(/\.00$/, "")}
        label="AI spend"
        describe={describeDay}
        inAll={`${formatUsd(days.reduce((sum, day) => sum + day.total, 0))} in all`}
      />
    </div>
  )
}
