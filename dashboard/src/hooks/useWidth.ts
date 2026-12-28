import { useCallback, useRef, useState } from "react"

/** An element's width as it changes, for a chart drawn in real pixels. `ref` goes on the element; 0 until it is measured. */
export function useWidth() {
  const [width, setWidth] = useState(0)
  const watching = useRef<ResizeObserver | null>(null)
  const ref = useCallback((element: HTMLElement | null) => {
    watching.current?.disconnect()
    if (!element) return
    setWidth(element.clientWidth)
    watching.current = new ResizeObserver(() => setWidth(element.clientWidth))
    watching.current.observe(element)
  }, [])
  return [ref, width] as const
}
