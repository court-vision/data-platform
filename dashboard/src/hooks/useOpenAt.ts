import { useEffect } from "react"
import { useLocation } from "react-router"

/** Brings the part of the page that the address names (`#id`) into view, once it is there. */
export function useOpenAt(id: string, ready: boolean) {
  const { hash } = useLocation()
  const wanted = ready && hash === `#${id}`
  useEffect(() => {
    if (wanted) document.getElementById(id)?.scrollIntoView()
  }, [id, wanted])
}
