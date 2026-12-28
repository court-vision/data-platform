import { useSearchParams } from "react-router"

/** The page's view as the URL has it, and `update` to change one part; a default is left out of the URL. */
export function useViewParams() {
  const [params, setParams] = useSearchParams()

  function update(name: string, value: string | null, fallback: string) {
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (!value || value === fallback) next.delete(name)
        else next.set(name, value)
        return next
      },
      { replace: true },
    )
  }

  return [params, update] as const
}
