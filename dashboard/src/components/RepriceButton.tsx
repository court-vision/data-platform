import { Loader2, RefreshCw } from "lucide-react"

import { useReprice } from "@/hooks/useReprice"
import dk from "@/from-frontend/components/desk/desk.module.css"

/**
 * Have the pricing engine price the league again. It does so by itself after
 * every change a job makes; this is for one made by hand in the database.
 */
export function RepriceButton() {
  const reprice = useReprice()
  return (
    <button
      type="button"
      className={`${dk.btn} ${dk.btnSmall}`}
      title="For a change made by hand: the engine prices again by itself after every other one"
      disabled={reprice.isPending}
      onClick={() => reprice.mutate()}
    >
      {reprice.isPending ? <Loader2 size={12} className={dk.spin} aria-hidden /> : <RefreshCw size={12} aria-hidden />}
      Reprice now
    </button>
  )
}
