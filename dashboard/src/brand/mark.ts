// Copied from frontend/src/components/brand/mark.ts by `python scripts/check_frontend_theme.py --write`. Do not edit here: change the frontend's, then re-sync.
/**
 * The Court Vision mark: a black scoreboard plate with an inset score box for each side (HOME and GUEST), a pin
 * in each corner, CV lit in bulbs, and a hard shadow in the accent. Picked by James on 2026-12-20 (design canvas
 * "07 Scoreboard on a patch", Score boxes).
 *
 * Two versions of one drawing. In the app it follows the theme: the bulbs and the rim are the theme's ink as its
 * dark pair draws it, the V is that pair's accent and the shadow is the theme's own accent (Logo.tsx reads them
 * from the --logo-* tokens). Outside the app (signed-out pages, app icons, the tab icon, link previews) it is the
 * neutral two-tone: white C, gray V, gray shadow (NEUTRAL_MARK).
 *
 * Everything is on a 64 by 64 grid. Below SMALL_MARK_PX the glyphs drop to 3 by 5 bulbs with no unlit ones, so
 * the C and the V still read at the tab's 16 px.
 */

/** The plate stays black in every theme: it is a scoreboard. */
export const MARK_PLATE = "#0b0c0e";
/** The score boxes, a shade lighter than the plate (James: "slightly lighter than the v1"). */
export const MARK_BOXES = "#20242a";

export interface MarkColors {
  /** The C's bulbs, the rim and the pins. */
  bulb: string;
  /** The V's bulbs. */
  bulbAccent: string;
  /** The hard shadow behind the plate. */
  shadow: string;
}

/** The neutral two-tone, for every place outside the app's themes. */
export const NEUTRAL_MARK: MarkColors = { bulb: "#f4f4f1", bulbAccent: "#a4a8ae", shadow: "#6e7177" };

/** The app icon's ground: charcoal, so the black plate and its gray shadow stand off it. */
export const ICON_GROUND = "#1a1b1e";

/** Drawn smaller than this (px), the mark uses its 3 by 5 glyphs. */
export const SMALL_MARK_PX = 40;

export const MARK_SHADOW = { x: 9, y: 9, size: 50, r: 8 } as const;
export const MARK_FACE = { x: 5, y: 5, size: 50, r: 8, rim: 2.4 } as const;
export const MARK_BOX_LIST = [
  { x: 9.5, y: 14, w: 20, h: 32, r: 3 },
  { x: 30.5, y: 14, w: 20, h: 32, r: 3 },
] as const;
export const MARK_PINS: readonly (readonly [number, number])[] = [
  [10.3, 10.3],
  [49.7, 10.3],
  [10.3, 49.7],
  [49.7, 49.7],
];

const GLYPHS_5x7 = {
  C: [".###.", "#...#", "#....", "#....", "#....", "#...#", ".###."],
  V: ["#...#", "#...#", "#...#", "#...#", ".#.#.", ".#.#.", "..#.."],
};
const GLYPHS_3x5 = {
  C: ["###", "#..", "#..", "#..", "###"],
  V: ["#.#", "#.#", "#.#", "#.#", ".#."],
};

export interface Bulb {
  x: number;
  y: number;
  /** Which letter it lights, or null for an unlit bulb. */
  lit: "c" | "v" | null;
}

export interface MarkLayout {
  bulbs: Bulb[];
  /** Radius of a lit bulb. */
  litR: number;
  /** Radius of an unlit bulb (none are drawn on the small mark). */
  offR: number;
  /** Opacity of an unlit bulb. */
  offOpacity: number;
  pinR: number;
  pinOpacity: number;
}

const round2 = (n: number) => Math.round(n * 100) / 100;

function letter(rows: string[], which: "c" | "v", x0: number, y0: number, step: number, keepOff: boolean): Bulb[] {
  const out: Bulb[] = [];
  rows.forEach((row, j) =>
    [...row].forEach((ch, i) => {
      const lit = ch === "#" ? which : null;
      if (lit || keepOff) out.push({ x: round2(x0 + i * step), y: round2(y0 + j * step), lit });
    })
  );
  return out;
}

/** Where every bulb sits, each glyph centred in its score box. */
export function markLayout(small: boolean): MarkLayout {
  if (small) {
    const step = 5.4;
    return {
      bulbs: [...letter(GLYPHS_3x5.C, "c", 14.1, 19.2, step, false), ...letter(GLYPHS_3x5.V, "v", 35.1, 19.2, step, false)],
      litR: 2.2,
      offR: 0,
      offOpacity: 0,
      pinR: 1.5,
      pinOpacity: 0.7,
    };
  }
  const step = 3.5;
  return {
    bulbs: [...letter(GLYPHS_5x7.C, "c", 12.5, 19.5, step, true), ...letter(GLYPHS_5x7.V, "v", 33.5, 19.5, step, true)],
    litR: 1.45,
    offR: 0.9,
    offOpacity: 0.13,
    pinR: 1.25,
    pinOpacity: 0.6,
  };
}

/** The mark as a standalone SVG document, for drawings made on the server (the app icons, the link preview). */
export function markSvg(colors: MarkColors, small: boolean): string {
  const { bulbs, litR, offR, offOpacity, pinR, pinOpacity } = markLayout(small);
  const s = MARK_SHADOW;
  const f = MARK_FACE;
  const parts = [
    `<rect x="${s.x}" y="${s.y}" width="${s.size}" height="${s.size}" rx="${s.r}" fill="${colors.shadow}"/>`,
    `<rect x="${f.x}" y="${f.y}" width="${f.size}" height="${f.size}" rx="${f.r}" fill="${MARK_PLATE}" stroke="${colors.bulb}" stroke-width="${f.rim}"/>`,
    ...MARK_BOX_LIST.map((b) => `<rect x="${b.x}" y="${b.y}" width="${b.w}" height="${b.h}" rx="${b.r}" fill="${MARK_BOXES}"/>`),
    ...MARK_PINS.map(([x, y]) => `<circle cx="${x}" cy="${y}" r="${pinR}" fill="${colors.bulb}" fill-opacity="${pinOpacity}"/>`),
    ...bulbs.map((b) =>
      b.lit
        ? `<circle cx="${b.x}" cy="${b.y}" r="${litR}" fill="${b.lit === "c" ? colors.bulb : colors.bulbAccent}"/>`
        : `<circle cx="${b.x}" cy="${b.y}" r="${offR}" fill="${colors.bulb}" fill-opacity="${offOpacity}"/>`
    ),
  ];
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">${parts.join("")}</svg>`;
}

