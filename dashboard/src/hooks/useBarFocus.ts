import { useCallback, useState } from "react"

/** Which bar of an svg chart is pointed at or focused, by the bar's `data-<key>`. `attach` is the svg's ref. */
export function useBarFocus(key: string) {
  const [hovered, setHovered] = useState<string | null>(null)
  // The chart is one tab stop, not one per bar: Tab lands on this bar and the
  // arrow keys move it. The newest bar until then.
  const [cursor, setCursor] = useState<string | null>(null)

  // Keyboard focus. React's onFocus listens for `focusin`, which Chrome does
  // not dispatch when an SVG element takes focus, so the native `focus` and
  // `blur` events are caught on the way down instead. From a ref callback, not
  // a mount effect: a chart with nothing to draw yet renders no svg, and the
  // listeners have to arrive with the element when its first bar does.
  const attach = useCallback(
    (svg: SVGSVGElement | null) => {
      if (!svg) return
      const onFocus = (event: FocusEvent) => {
        const bar = (event.target as Element | null)?.closest<SVGGElement>(`[data-${key}]`)?.dataset[key] ?? null
        setHovered(bar)
        if (bar) setCursor(bar)
      }
      const onBlur = () => setHovered(null)
      svg.addEventListener("focus", onFocus, true)
      svg.addEventListener("blur", onBlur, true)
      return () => {
        svg.removeEventListener("focus", onFocus, true)
        svg.removeEventListener("blur", onBlur, true)
      }
    },
    [key],
  )

  return { hovered, setHovered, cursor, attach }
}
