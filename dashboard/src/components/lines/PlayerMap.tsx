import { useMemo, useState, type MouseEvent } from "react"

import { useWidth } from "@/hooks/useWidth"
import { scale, ticksOver, type LinePlayer } from "@/lib/lines"
import l from "./lines.module.css"

const LEFT = 36
const RIGHT = 14
const TOP = 12
const FOOT = 36
const HEIGHT = 440
/** How near the pointer has to be to a dot, in pixels, to be on it. */
const REACH = 28
const NAMED = 4

/**
 * Everyone who played that night: how far right is what was projected, how high is what he did. On the diagonal the
 * projection was right; the farther from it, the bigger the miss. A dot opens the player.
 */
export function PlayerMap({
  players,
  at,
  open,
  onOpen,
  words,
}: {
  players: readonly LinePlayer[]
  at: number
  open: number | null
  onOpen: (player: number) => void
  words: string
}) {
  const [frame, width] = useWidth()
  const [near, setNear] = useState<number | null>(null)

  const played = useMemo(() => players.filter((player) => player.actual), [players])
  const values = [0, ...played.flatMap((player) => [player.projected[at], player.actual![at]])]
  const [low, high] = [Math.min(...values), Math.max(...values, 1)]
  const air = (high - low) * 0.03
  const domain = [low - air, high + air] as const
  const ticks = ticksOver([low, high], 5).filter((tick) => tick >= domain[0] && tick <= domain[1])
  const x = scale(domain, [LEFT, Math.max(LEFT + 1, width - RIGHT)])
  const y = scale(domain, [HEIGHT - FOOT, TOP])
  const spot = (player: LinePlayer) => [x(player.projected[at]), y(player.actual![at])] as const

  const farthest = useMemo(
    () =>
      new Set(
        [...played]
          .sort((a, b) => Math.abs(b.projected[at] - b.actual![at]) - Math.abs(a.projected[at] - a.actual![at]))
          .slice(0, NAMED)
          .map((player) => player.player_id),
      ),
    [played, at],
  )

  function nearest(event: MouseEvent<SVGSVGElement>): number | null {
    const box = event.currentTarget.getBoundingClientRect()
    const [px, py] = [event.clientX - box.left, event.clientY - box.top]
    let best: { id: number; away: number } | null = null
    for (const player of played) {
      const [cx, cy] = spot(player)
      const away = Math.hypot(cx - px, cy - py)
      if (away <= REACH && (!best || away < best.away)) best = { id: player.player_id, away }
    }
    return best?.id ?? null
  }

  // the widest misses are named until one player is asked for, whose name would run into theirs
  const loose = near == null && open == null
  const named = played.filter((player) => player.player_id === near || player.player_id === open || (loose && farthest.has(player.player_id)))
  const shown = played.find((player) => player.player_id === (near ?? open))

  return (
    <div ref={frame} className={l.map} style={{ height: HEIGHT }}>
      {width > 0 && (
        <svg
          width={width}
          height={HEIGHT}
          role="img"
          aria-label={`${words}, projected against actual, for ${played.length} players. The list view has the same players to step through.`}
          onMouseMove={(event) => setNear(nearest(event))}
          onMouseLeave={() => setNear(null)}
          onClick={(event) => {
            const id = nearest(event)
            if (id != null) onOpen(id)
          }}
          data-on={near != null || undefined}
        >
          {ticks.map((tick) => (
            <g key={tick}>
              <line x1={LEFT} x2={width - RIGHT} y1={y(tick)} y2={y(tick)} className={l.grid} />
              <text x={LEFT - 8} y={y(tick)} dy="0.32em" className={l.tick} textAnchor="end">
                {tick}
              </text>
              <text x={x(tick)} y={HEIGHT - FOOT + 16} className={l.tick} textAnchor="middle">
                {tick}
              </text>
            </g>
          ))}
          <line x1={x(domain[0])} y1={y(domain[0])} x2={x(domain[1])} y2={y(domain[1])} className={l.diagonal} />
          <text x={LEFT + 8} y={TOP + 12} className={l.corner}>
            did more than projected
          </text>
          <text x={width - RIGHT - 6} y={HEIGHT - FOOT - 8} className={l.corner} textAnchor="end">
            did less
          </text>
          <text x={(LEFT + width - RIGHT) / 2} y={HEIGHT - 3} className={l.axisName} textAnchor="middle">
            PROJECTED
          </text>
          <text transform={`translate(9 ${(TOP + HEIGHT - FOOT) / 2}) rotate(-90)`} className={l.axisName} textAnchor="middle">
            ACTUAL
          </text>
          {shown && (
            <line x1={spot(shown)[0]} x2={spot(shown)[0]} y1={spot(shown)[1]} y2={y(shown.projected[at])} className={l.stem} />
          )}
          {played.map((player) => {
            const [cx, cy] = spot(player)
            const on = player.player_id === near || player.player_id === open
            return <circle key={player.player_id} cx={cx} cy={cy} r={on ? 5.5 : 3.75} className={l.player} data-on={on || undefined} />
          })}
          {named.map((player) => {
            const [cx, cy] = spot(player)
            const left = cx > width * 0.62
            return (
              <text key={player.player_id} x={cx + (left ? -9 : 9)} y={cy} dy="0.32em" textAnchor={left ? "end" : "start"} className={l.name} data-on={player.player_id === near || player.player_id === open || undefined}>
                {player.name}
                {(player.player_id === near || player.player_id === open) && ` ${player.projected[at].toFixed(1)} → ${player.actual![at].toFixed(0)}`}
              </text>
            )
          })}
        </svg>
      )}
    </div>
  )
}
