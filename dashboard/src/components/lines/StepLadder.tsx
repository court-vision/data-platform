import { useWidth } from "@/hooks/useWidth"
import { scale, share, signed, type Ladder } from "@/lib/lines"
import { formatDay } from "@/lib/time"
import l from "./lines.module.css"

const NEAR = 0.05

/**
 * What a projection is made of: his usual line, then what each part of the model moved it by, down to what was
 * projected. A rule stands at what happened, so a step toward it helped and a step away hurt.
 */
export function StepLadder({ ladder, digits = 1 }: { ladder: Ladder; digits?: number }) {
  const [frame, width] = useWidth()
  const { rungs, projected, actual, rest } = ladder
  // The steps set the scale. What happened may be far off it on one night: then it stands at the edge, with an arrow.
  const stops = [...rungs.map((rung) => rung.after), projected]
  let [low, high] = [Math.min(...stops), Math.max(...stops)]
  const reach = Math.max(high - low, NEAR)
  if (actual != null && actual >= low - reach && actual <= high + reach) [low, high] = [Math.min(low, actual), Math.max(high, actual)]
  const air = (high - low || reach) * 0.1
  const x = scale([low - air, high + air], [0, Math.max(1, width)])
  const off = actual == null ? null : actual < low - air ? "under" : actual > high + air ? "over" : null
  const learned = rungs.some((rung) => rung.closer != null)
  // what the numbers beside it would show as no change
  const nothing = NEAR / 10 ** (digits - 1)

  const bar = (from: number, to: number) => ({ left: Math.min(x(from), x(to)), width: Math.max(1.5, Math.abs(x(to) - x(from))) })
  const track = (inside: React.ReactNode) => (
    <span className={l.track} aria-hidden>
      {actual != null && !off && <span className={l.happened} style={{ left: x(actual) }} />}
      {inside}
    </span>
  )

  return (
    <div className={l.ladder} data-learned={learned || undefined}>
      <div className={l.ladderHead}>
        <span />
        <span ref={frame} className={l.ladderScale}>
          {width > 0 && actual != null && (
            <span
              style={{ left: off === "under" ? 0 : off === "over" ? width : x(actual) }}
              data-side={off === "over" || (!off && x(actual) > width * 0.8) ? "end" : off === "under" || x(actual) < width * 0.2 ? "start" : undefined}
            >
              {off === "under" && "← "}actual {actual.toFixed(digits)}
              {off === "over" && " →"}
            </span>
          )}
        </span>
        <span />
        {learned && <span className={l.ladderCloser}>misses</span>}
      </div>
      {rungs.map((rung, i) => {
        const before = i === 0 ? rung.after : rungs[i - 1].after
        const still = i > 0 && Math.abs(rung.moved) < nothing
        return (
          <div key={rung.step.key} className={l.rung} data-still={still || undefined}>
            <span className={l.rungName}>
              <span title={rung.step.what}>{rung.step.name}</span>
              {rung.step.ideas.length === 0 ? (
                <span className={l.rungWhat}>{rung.step.what}</span>
              ) : (
                <span className={l.rungIdeas}>
                  {rung.step.ideas.map((idea) => (
                    <span key={idea.id} title={`${idea.name}${idea.since ? `. In the model since ${formatDay(idea.since)}` : ""}`}>
                      {idea.short}
                    </span>
                  ))}
                </span>
              )}
            </span>
            {track(
              i === 0 ? (
                <span className={l.start} style={{ left: x(rung.after) }} />
              ) : (
                <span className={l.move} data-way={rung.moved >= 0 ? "up" : "down"} style={bar(before, rung.after)} />
              ),
            )}
            <span className={l.rungMoved}>{i === 0 ? rung.after.toFixed(digits) : signed(rung.moved, digits)}</span>
            {learned && (
              <span className={l.rungCloser} data-good={rung.closer != null && rung.closer > 0.0005 ? "yes" : rung.closer != null && rung.closer < -0.0005 ? "no" : undefined}>
                {rung.closer == null ? "" : share(-rung.closer)}
              </span>
            )}
          </div>
        )
      })}
      {Math.abs(rest) >= nothing && (
        <div className={l.rung}>
          <span className={l.rungName}>
            That day's model and news
            <span className={l.rungWhat}>An older version of the model, and news a replay can't know</span>
          </span>
          {track(<span className={l.move} data-way={rest >= 0 ? "up" : "down"} style={bar(projected - rest, projected)} />)}
          <span className={l.rungMoved}>{signed(rest, digits)}</span>
          {learned && <span />}
        </div>
      )}
      <div className={`${l.rung} ${l.total}`}>
        <span className={l.rungName}>Projected</span>
        {track(<span className={l.start} data-end style={{ left: x(projected) }} />)}
        <span className={l.rungMoved}>{projected.toFixed(digits)}</span>
        {learned && <span />}
      </div>
      {learned && <p className={l.explain}>Misses: how much smaller the typical miss is once the step is in. Green helped.</p>}
    </div>
  )
}
