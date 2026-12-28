import { useState } from "react"

import { signed, type LinePlayer } from "@/lib/lines"
import l from "./lines.module.css"

const FIRST = 14

/** The same players as a list: a bar for what was projected and one for what happened, on one scale. */
export function PlayerBars({ players, at, open, onOpen }: { players: readonly LinePlayer[]; at: number; open: number | null; onOpen: (player: number) => void }) {
  const [all, setAll] = useState(false)
  const top = Math.max(1e-9, ...players.flatMap((player) => [player.projected[at], player.actual?.[at] ?? 0]))
  const wide = (value: number) => `${(Math.max(0, value) / top) * 100}%`
  if (players.length === 0) return <p className={l.empty}>Nobody by that name played that night.</p>
  return (
    <div className={l.list}>
      <ul>
        {(all ? players : players.slice(0, FIRST)).map((player) => {
          const [projected, actual] = [player.projected[at], player.actual![at]]
          return (
            <li key={player.player_id}>
              <button type="button" className={l.row} aria-pressed={player.player_id === open} onClick={() => onOpen(player.player_id)}>
                <span className={l.rowName}>
                  {player.name} <span>{player.team}</span>
                </span>
                <span className={l.rowBars} aria-hidden>
                  <span data-key="projected" style={{ width: wide(projected) }} />
                  <span data-key="actual" style={{ width: wide(actual) }} />
                </span>
                <span className={l.rowNumbers}>
                  {projected.toFixed(1)} → {actual.toFixed(0)}
                </span>
                <span className={l.rowMiss}>{signed(projected - actual)}</span>
              </button>
            </li>
          )
        })}
      </ul>
      {players.length > FIRST && (
        <button type="button" className={l.more} onClick={() => setAll(!all)}>
          {all ? "Fewer" : `All ${players.length}`}
        </button>
      )}
    </div>
  )
}
