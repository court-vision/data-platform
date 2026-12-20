import type { CSSProperties } from "react";

import dk from "@/desk/desk.module.css";
import { MARK_BOX_LIST, MARK_BOXES, MARK_FACE, MARK_PINS, MARK_PLATE, MARK_SHADOW, NEUTRAL_MARK, SMALL_MARK_PX, markLayout } from "./mark";
import s from "./logo.module.css";

interface LogoMarkProps {
  /** Width and height in px. */
  size: number;
  /** The fixed black, white and gray version, for pages outside the app's themes. */
  neutral?: boolean;
  className?: string;
}

const NEUTRAL_VARS = {
  "--lm-bulb": NEUTRAL_MARK.bulb,
  "--lm-accent": NEUTRAL_MARK.bulbAccent,
  "--lm-shadow": NEUTRAL_MARK.shadow,
} as CSSProperties;

/**
 * The scoreboard mark (mark.ts). In the app its bulbs, rim and shadow come from the theme's --logo-* tokens and
 * --accent; `neutral` fixes them to the two-tone. Decorative: the link or label around it names Court Vision.
 */
export function LogoMark({ size, neutral = false, className }: LogoMarkProps) {
  const { bulbs, litR, offR, offOpacity, pinR, pinOpacity } = markLayout(size < SMALL_MARK_PX);
  return (
    <svg
      viewBox="0 0 64 64"
      width={size}
      height={size}
      className={className ? `${s.mark} ${className}` : s.mark}
      style={neutral ? NEUTRAL_VARS : undefined}
      aria-hidden
      focusable="false"
    >
      <rect className={s.shadow} x={MARK_SHADOW.x} y={MARK_SHADOW.y} width={MARK_SHADOW.size} height={MARK_SHADOW.size} rx={MARK_SHADOW.r} />
      <rect
        className={s.rim}
        x={MARK_FACE.x}
        y={MARK_FACE.y}
        width={MARK_FACE.size}
        height={MARK_FACE.size}
        rx={MARK_FACE.r}
        fill={MARK_PLATE}
        strokeWidth={MARK_FACE.rim}
      />
      {MARK_BOX_LIST.map((b) => (
        <rect key={b.x} x={b.x} y={b.y} width={b.w} height={b.h} rx={b.r} fill={MARK_BOXES} />
      ))}
      {MARK_PINS.map(([x, y]) => (
        <circle key={`${x},${y}`} className={s.bulb} cx={x} cy={y} r={pinR} fillOpacity={pinOpacity} />
      ))}
      {bulbs.map((b) =>
        b.lit ? (
          <circle key={`${b.x},${b.y}`} className={b.lit === "c" ? s.bulb : s.bulbAccent} cx={b.x} cy={b.y} r={litR} />
        ) : (
          <circle key={`${b.x},${b.y}`} className={s.bulb} cx={b.x} cy={b.y} r={offR} fillOpacity={offOpacity} />
        )
      )}
    </svg>
  );
}

interface WordmarkProps {
  /** VISION in gray instead of the theme's accent. */
  neutral?: boolean;
  className?: string;
}

/**
 * COURTVISION as one word in Chakra Petch, VISION set apart by color: the theme's accent in the app (with
 * Peppermint's and Evergreen's candy stripe, desk.module.css .markCane), gray beside the neutral mark. Its size is
 * the font size it inherits.
 */
export function Wordmark({ neutral = false, className }: WordmarkProps) {
  return (
    <span className={className ? `${s.word} ${className}` : s.word} aria-hidden>
      COURT<span className={neutral ? s.visionNeutral : `${s.vision} ${dk.markCane}`}>VISION</span>
    </span>
  );
}

interface LogoProps {
  /** The mark's size in px. */
  mark: number;
  /** The wordmark's font size in px. */
  word: number;
  neutral?: boolean;
  className?: string;
}

/** The mark and the wordmark side by side. */
export function Logo({ mark, word, neutral = false, className }: LogoProps) {
  return (
    <span className={className ? `${s.logo} ${className}` : s.logo} style={{ fontSize: word }}>
      <LogoMark size={mark} neutral={neutral} />
      <Wordmark neutral={neutral} />
    </span>
  );
}
