import { Loader2, Play } from "lucide-react"
import { useState, type FormEvent } from "react"

import { Pop } from "@/components/blocks"
import { useRunNight } from "@/hooks/useRunNight"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./sheet.module.css"

/** Run every post-game pipeline again for a past night: a popover that asks which. */
export function RunNightButton() {
  const [open, setOpen] = useState(false)
  const [night, setNight] = useState("")
  const run = useRunNight()

  function submit(event: FormEvent) {
    event.preventDefault()
    setOpen(false)
    run.mutate(night)
  }

  return (
    <Pop
      open={open}
      onOpenChange={setOpen}
      trigger={
        <button type="button" className={`${dk.btn} ${dk.btnSmall}`} disabled={run.isPending} aria-label="Run a past night again">
          {run.isPending ? <Loader2 size={12} className={dk.spin} aria-hidden /> : <Play size={12} aria-hidden />}
          Night
        </button>
      }
    >
      <form onSubmit={submit} className={s.popForm}>
        <div>
          <p className={s.popTitle}>Run a past night again</p>
          <p className={s.popText}>
            All of these for one night, one after another. What only says how things stand today, like the season&apos;s totals, is left out once the
            next games have begun.
          </p>
        </div>
        <input
          type="date"
          required
          aria-label="Night"
          value={night}
          onChange={(event) => setNight(event.target.value)}
          className={`${dk.input} ${s.input}`}
        />
        <button type="submit" className={`${dk.btn} ${dk.btnPrimary}`}>
          <Play size={12} aria-hidden /> Run the night
        </button>
      </form>
    </Pop>
  )
}
