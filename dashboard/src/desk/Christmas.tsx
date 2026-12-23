import { themeChristmas } from "@/from-frontend/components/desk/themes"
import { useDeskTheme } from "./useDeskTheme"
import dk from "@/from-frontend/components/desk/desk.module.css"

/**
 * Christmas trim, after the frontend's Christmas.tsx (styled by its
 * desk.module.css), for the themes that ask for it (`christmas` in themes.ts):
 * lights and ornaments strung under the bar, snow falling over the page, and
 * trees and presents standing in the snow above the status line and on the
 * bar's spare room. All of it is decoration: hidden from screen readers, and
 * nothing under it stops taking clicks. The snow and the lights' turn-taking
 * stop for a reduced-motion preference. The frontend's Santa hat is left out:
 * this console has no portraits to wear it.
 */

/** Whether the theme wears the trim. */
export function useChristmas(): boolean {
  return themeChristmas(useDeskTheme())
}

/** The light string under the bar's garland: the wire and ornaments, and the bulbs lit in two sets that take turns. */
export function StringLights() {
  return (
    <span className={dk.lights} aria-hidden>
      <span className={dk.lightsOn} data-set="a" />
      <span className={dk.lightsOn} data-set="b" />
    </span>
  )
}

// ---------------------------------------------------------------------------
// Snow
// ---------------------------------------------------------------------------

/** A steady scatter, the same on every render: 0 to 1 from a flake's index and a salt. */
function scatter(i: number, salt: number): number {
  const v = Math.sin(i * 12.9898 + salt * 78.233) * 43758.5453
  return v - Math.floor(v)
}

const FLAKE_COUNT = 46

/** Every seventh flake is a crystal; the rest are specks. The near ones are bigger, faster and plainer to see. */
const FLAKES = Array.from({ length: FLAKE_COUNT }, (_, i) => {
  const near = scatter(i, 1)
  const star = i % 7 === 3
  const fall = 20 - near * 9 + scatter(i, 2) * 3
  return {
    star,
    size: star ? 9 + Math.round(near * 5) : 2 + Math.round(near * 4),
    left: (i / FLAKE_COUNT) * 100 + scatter(i, 3) * 2,
    fall,
    // A negative wait starts each flake part-way down, so the snow is already falling when the theme opens.
    wait: -scatter(i, 4) * fall,
    sway: 2.6 + scatter(i, 5) * 2.8,
    drift: 6 + Math.round(scatter(i, 6) * 14),
    fade: 0.45 + near * 0.55,
    spin: 10 + Math.round(scatter(i, 7) * 12),
  }
})

/** Six arms, each with a pair of barbs. */
const CRYSTAL = [0, 60, 120].map((turn) => (
  <g key={turn} transform={`rotate(${turn} 8 8)`}>
    <path d="M8 1v14M8 4 6.2 2.4M8 4l1.8-1.6M8 12l-1.8 1.6M8 12l1.8 1.6" />
  </g>
))

/**
 * Snow falling over the page for as long as the theme is on. Each flake is two
 * transforms (its drop and its sway), so the browser moves them without laying
 * the page out again. It takes no clicks and sits under the menus and dialogs;
 * a reduced-motion preference hides it.
 */
export function Snowfall() {
  return (
    <div className={dk.snow} aria-hidden>
      {FLAKES.map((f, i) => (
        <span
          key={i}
          className={dk.flakeDrop}
          style={
            {
              left: `${f.left}%`,
              "--flake-fall": `${f.fall.toFixed(2)}s`,
              "--flake-wait": `${f.wait.toFixed(2)}s`,
              "--flake-sway": `${f.sway.toFixed(2)}s`,
              "--flake-drift": `${f.drift}px`,
              "--flake-fade": f.fade.toFixed(2),
              "--flake-spin": `${f.spin}s`,
            } as React.CSSProperties
          }
        >
          <span className={dk.flakeSway}>
            {f.star ? (
              <svg className={dk.flakeStar} viewBox="0 0 16 16" width={f.size} height={f.size}>
                {CRYSTAL}
              </svg>
            ) : (
              <span className={dk.flakeDot} style={{ width: f.size, height: f.size }} />
            )}
          </span>
        </span>
      ))}
    </div>
  )
}

// ---------------------------------------------------------------------------
// Trees and presents
// ---------------------------------------------------------------------------

/** A fir in three tiers with snow on its boughs; `trimmed` adds the star and a few baubles. Drawn 24 x 30, standing on its base. */
function Tree({ size, trimmed = false }: { size: number; trimmed?: boolean }) {
  return (
    <svg viewBox="0 0 24 30" width={(size * 24) / 30} height={size}>
      <rect x="10.4" y="24.5" width="3.2" height="5.5" rx="0.6" fill="#7a4a26" />
      <path d="M2 26 12 13.5 22 26z" fill="var(--fir-1)" />
      <path d="M12 13.5 22 26H12z" fill="var(--fir-2)" />
      <path d="M4.6 19.6 12 9l7.4 10.6z" fill="var(--fir-1)" />
      <path d="M12 9l7.4 10.6H12z" fill="var(--fir-2)" />
      <path d="M7.2 13.2 12 5l4.8 8.2z" fill="var(--fir-1)" />
      <path d="M12 5l4.8 8.2H12z" fill="var(--fir-2)" />
      <g fill="var(--fir-snow)" stroke="var(--fir-snow-line)" strokeWidth="0.5" strokeLinejoin="round">
        <path d="M12 5 9.6 9.1c.9.5 1.6-.4 2.4-.4s1.5.9 2.4.4z" />
        <path d="M7 16.2c.9.9 1.7-.2 2.6-.2s1.3.9 2.2.9 1.5-.9 2.4-.9 1.9 1.1 2.8.2l-1.4-2H8.4z" />
        <path d="M4.3 22.4c1 .9 1.9-.2 2.9-.2s1.5 1 2.5 1 1.5-1 2.5-1 1.5 1 2.5 1 1.5-1 2.3-1 1.4.9 2.2.2l-1.5-1.9H5.8z" />
      </g>
      {trimmed ? (
        <>
          <path d="m12 .6 1.1 2.4 2.6.3-1.9 1.8.5 2.6L12 6.4 9.7 7.7l.5-2.6-1.9-1.8 2.6-.3z" fill="#f2b632" stroke="#b47f0e" strokeWidth="0.4" strokeLinejoin="round" />
          <circle cx="9.4" cy="19.2" r="1.15" fill="#e2334c" />
          <circle cx="14.8" cy="18.3" r="1.15" fill="#f2b632" />
          <circle cx="7.4" cy="24.7" r="1.15" fill="#f2b632" />
          <circle cx="12.6" cy="25" r="1.15" fill="#58c4ff" />
          <circle cx="17" cy="24.5" r="1.15" fill="#e2334c" />
          <circle cx="12.3" cy="12.4" r="1.05" fill="#e2334c" />
        </>
      ) : null}
    </svg>
  )
}

/** A present's paper, lid and ribbon. */
const WRAP = {
  red: { box: "#d7263d", lid: "#e8475c", ribbon: "#f6c64f", line: "#9c1528" },
  green: { box: "#2f8058", lid: "#3d9a6c", ribbon: "#e2334c", line: "#1c5c40" },
  white: { box: "#ffffff", lid: "#f1f6f4", ribbon: "#d7263d", line: "#a9bdb3" },
  gold: { box: "#f2b632", lid: "#f8cb58", ribbon: "#d7263d", line: "#b47f0e" },
  blue: { box: "#3987e5", lid: "#5c9ff0", ribbon: "#ffffff", line: "#235fae" },
} as const

type Wrap = keyof typeof WRAP

/** A wrapped box with a bow, drawn 20 x 20 on its base; `tall` stands it up a quarter higher. */
function Present({ size, wrap, tall = false }: { size: number; wrap: Wrap; tall?: boolean }) {
  const w = WRAP[wrap]
  return (
    <svg viewBox="0 0 20 20" width={size} height={tall ? size * 1.25 : size} preserveAspectRatio="none">
      <rect x="2.2" y="8.4" width="15.6" height="11.6" rx="1" fill={w.box} stroke={w.line} strokeWidth="0.6" />
      <rect x="8.4" y="8.4" width="3.2" height="11.6" fill={w.ribbon} />
      <rect x="1.2" y="5.6" width="17.6" height="3.8" rx="1" fill={w.lid} stroke={w.line} strokeWidth="0.6" />
      <rect x="8.4" y="5.6" width="3.2" height="3.8" fill={w.ribbon} />
      <path
        d="M10 5.6C8.2 1.5 4.2 1.2 4.5 3.5 4.7 5 7.6 5.7 10 5.6zM10 5.6c1.8-4.1 5.8-4.4 5.5-2.1C15.3 5 12.4 5.7 10 5.6z"
        fill={w.ribbon}
        stroke={w.line}
        strokeWidth="0.5"
        strokeLinejoin="round"
      />
      <circle cx="10" cy="5.3" r="1.25" fill={w.ribbon} stroke={w.line} strokeWidth="0.5" />
    </svg>
  )
}

type Thing = { kind: "tree"; size: number; trimmed?: boolean } | { kind: "present"; size: number; wrap: Wrap; tall?: boolean }

function Piece({ thing }: { thing: Thing }) {
  return thing.kind === "tree" ? <Tree size={thing.size} trimmed={thing.trimmed} /> : <Present size={thing.size} wrap={thing.wrap} tall={thing.tall} />
}

/** The yard, left to right: where each piece stands (percent of the page's width, then a nudge in px). */
const YARD: Array<{ at: number; dx?: number; thing: Thing }> = [
  { at: 1.5, thing: { kind: "tree", size: 28, trimmed: true } },
  { at: 1.5, dx: 26, thing: { kind: "present", size: 14, wrap: "red" } },
  { at: 1.5, dx: 43, thing: { kind: "present", size: 11, wrap: "white", tall: true } },
  { at: 10, thing: { kind: "tree", size: 20 } },
  { at: 17, thing: { kind: "present", size: 13, wrap: "green" } },
  { at: 17, dx: 15, thing: { kind: "present", size: 10, wrap: "gold" } },
  { at: 25, thing: { kind: "tree", size: 24 } },
  { at: 25, dx: 19, thing: { kind: "tree", size: 17 } },
  { at: 34, thing: { kind: "present", size: 12, wrap: "blue", tall: true } },
  { at: 41, thing: { kind: "tree", size: 27, trimmed: true } },
  { at: 41, dx: 25, thing: { kind: "present", size: 13, wrap: "gold" } },
  { at: 50, thing: { kind: "present", size: 11, wrap: "red" } },
  { at: 50, dx: 14, thing: { kind: "present", size: 15, wrap: "white" } },
  { at: 50, dx: 31, thing: { kind: "present", size: 10, wrap: "green", tall: true } },
  { at: 59, thing: { kind: "tree", size: 19 } },
  { at: 66, thing: { kind: "tree", size: 26 } },
  { at: 66, dx: 22, thing: { kind: "present", size: 12, wrap: "red", tall: true } },
  { at: 75, thing: { kind: "present", size: 14, wrap: "blue" } },
  { at: 81, thing: { kind: "tree", size: 22 } },
  { at: 81, dx: 18, thing: { kind: "tree", size: 28, trimmed: true } },
  { at: 81, dx: 43, thing: { kind: "present", size: 12, wrap: "gold" } },
  { at: 91, thing: { kind: "present", size: 13, wrap: "green" } },
  { at: 91, dx: 16, thing: { kind: "present", size: 10, wrap: "red" } },
  { at: 97, dx: -8, thing: { kind: "tree", size: 25 } },
]

/**
 * Trees and presents standing in the snow, in a strip of their own above the
 * status line, so they never cover a row of the page.
 */
export function SnowYard() {
  return (
    <div className={dk.yard} aria-hidden>
      {YARD.map((y, i) => (
        <span key={i} className={dk.yardSpot} style={{ left: y.dx ? `calc(${y.at}% + ${y.dx}px)` : `${y.at}%` }}>
          <Piece thing={y.thing} />
        </span>
      ))}
    </div>
  )
}

/** What stands on the bar, nearest the controls first: the first to fit stay, the rest wait for a wider bar. */
const BAR_TRIM: Thing[] = [
  { kind: "tree", size: 30, trimmed: true },
  { kind: "present", size: 15, wrap: "red" },
  { kind: "present", size: 12, wrap: "white", tall: true },
  { kind: "tree", size: 22 },
  { kind: "present", size: 13, wrap: "green" },
]

/**
 * A tree and a few presents on the bar's own edge, in the room the bar has to
 * spare between the page's context and its controls. It stands where the bar's
 * spacer would, so it pushes nothing: with no room there is none of it.
 */
export function BarTrim() {
  return (
    <span className={dk.barTrim} aria-hidden>
      {BAR_TRIM.map((t, i) => (
        <span key={i}>
          <Piece thing={t} />
        </span>
      ))}
    </span>
  )
}
