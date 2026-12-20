// Copied from frontend/src/components/desk/themes.ts by `python scripts/check_frontend_theme.py --write`. Do not edit here: change the frontend's, then re-sync.
/**
 * The desk themes, in light/dark pairs: T swaps a theme for its pair. Each id
 * names a token block in desk.module.css (Paper is the base `.tokens` block)
 * and is what storage remembers, so never rename one. `scheme` picks the
 * team-logo variant and the toast theme. The menu lays them out light beside
 * dark, a pair to a row, so keep each light theme just before its pair. A
 * theme can change more than its colors (corners, outlines, glass, its face):
 * see the character tokens in desk.module.css. The Neutral pair comes first:
 * it is the default, in the logo's own black, white and gray.
 */
export type DeskScheme = "light" | "dark";

export interface DeskThemeInfo {
  id: string;
  label: string;
  scheme: DeskScheme;
  /** The same family on the other side. */
  pair: string;
  /** One line under the name in the appearance menu. */
  note: string;
  /** Fall leaves: a few resting on the bar's edge, and a short fall when the theme opens (FallLeaves.tsx). */
  leaves?: boolean;
  /**
   * Christmas trim (Christmas.tsx): lights and ornaments strung under the bar, snow falling over the
   * desk, trees and presents in the snow above the status line, and a Santa hat on a player's portrait.
   */
  christmas?: boolean;
}

export const DESK_THEMES = [
  { id: "neutral-light", label: "Neutral light", scheme: "light", pair: "neutral-dark", note: "White, black and gray, the logo's own colors" },
  { id: "neutral-dark", label: "Neutral dark", scheme: "dark", pair: "neutral-light", note: "Charcoal and white, the scoreboard's colors" },
  { id: "noon", label: "Noon", scheme: "light", pair: "midnight", note: "Pale sky, navy ink, a cerulean accent" },
  { id: "midnight", label: "Midnight", scheme: "dark", pair: "noon", note: "Deep navy, sky accent, a soft glow" },
  { id: "paper", label: "Paper", scheme: "light", pair: "ember", note: "Warm newsprint, ink and court orange" },
  { id: "ember", label: "Ember", scheme: "dark", pair: "paper", note: "Warm charcoal and amber" },
  { id: "chalk", label: "Chalk", scheme: "light", pair: "blacktop", note: "Black ink, hard shadows, a volt highlighter" },
  { id: "blacktop", label: "Blacktop", scheme: "dark", pair: "chalk", note: "Asphalt grain, square corners and volt" },
  { id: "harvest", label: "Harvest", scheme: "light", pair: "hearth", note: "Linen, pumpkin and cranberry, a gingham today", leaves: true },
  { id: "hearth", label: "Hearth", scheme: "dark", pair: "harvest", note: "Cranberry and firelight, a flannel today", leaves: true },
  { id: "peppermint", label: "Peppermint", scheme: "light", pair: "evergreen", note: "Snow, candy cane and pine, with lights and snowfall", christmas: true },
  { id: "evergreen", label: "Evergreen", scheme: "dark", pair: "peppermint", note: "A pine-dark night, gold and red, lights and snowfall", christmas: true },
] as const satisfies readonly DeskThemeInfo[];

export type DeskThemeId = (typeof DESK_THEMES)[number]["id"];

/**
 * The default pair, Neutral since 2026-12-20 (Midnight before): a first visit opens in Neutral dark. A browser that
 * picked a theme keeps it; one that never picked has nothing stored, so it follows the default.
 */
export const DEFAULT_LIGHT: DeskThemeId = "neutral-light";
export const DEFAULT_DARK: DeskThemeId = "neutral-dark";

const BY_ID = new Map<string, DeskThemeInfo>(DESK_THEMES.map((t) => [t.id, t]));

export function isDeskTheme(id: unknown): id is DeskThemeId {
  return typeof id === "string" && BY_ID.has(id);
}

export function themeScheme(id: DeskThemeId): DeskScheme {
  return BY_ID.get(id)?.scheme ?? "light";
}

export function themeLeaves(id: DeskThemeId): boolean {
  return BY_ID.get(id)?.leaves === true;
}

export function themeChristmas(id: DeskThemeId): boolean {
  return BY_ID.get(id)?.christmas === true;
}

export function themePair(id: DeskThemeId): DeskThemeId {
  const pair = BY_ID.get(id)?.pair;
  return isDeskTheme(pair) ? pair : themeScheme(id) === "dark" ? DEFAULT_LIGHT : DEFAULT_DARK;
}
