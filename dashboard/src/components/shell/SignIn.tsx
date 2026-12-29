import { KeyRound, Loader2 } from "lucide-react"
import { useState, type FormEvent } from "react"

import { Logo } from "@/from-frontend/components/brand/Logo"
import { usePageContext } from "@/components/shell/pageContext"
import { ThemePicker } from "@/desk/ThemePicker"
import { ApiError, signIn } from "@/lib/api"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./shell.module.css"

/** Shown instead of the app until somebody signs in with the dashboard's key. */
export function SignIn() {
  usePageContext(null)
  const [value, setValue] = useState("")
  const [error, setError] = useState<string | null>(null)
  const [checking, setChecking] = useState(false)

  async function submit(event: FormEvent) {
    event.preventDefault()
    const key = value.trim()
    if (!key) return

    setChecking(true)
    setError(null)
    try {
      if (!(await signIn(key))) setError("That isn't the key. It is DASHBOARD_KEY on data-platform, in Railway.")
    } catch (caught) {
      setError(
        caught instanceof ApiError
          ? `Could not sign in: ${caught.message}`
          : "Could not reach the data platform.",
      )
    } finally {
      setChecking(false)
    }
  }

  return (
    <div className={s.gate}>
      <div className={s.gateCorner}>
        <ThemePicker />
      </div>
      <form onSubmit={submit} className={s.gateCard} aria-labelledby="gate-title">
        {/* Outside the app, as the frontend's sign-in: the neutral logo. */}
        <div className={s.gateMark} aria-hidden>
          <Logo mark={30} word={17} neutral />
          <span className={dk.label}>Data platform</span>
        </div>
        <div className={dk.dialogBody}>
          <h1 id="gate-title" className={`${dk.dialogTitle} ${s.gateTitle}`}>
            <KeyRound size={15} aria-hidden /> Sign in
          </h1>
          <p className={dk.dialogText}>
            With the dashboard&rsquo;s own key: DASHBOARD_KEY on data-platform, in Railway. The sign-in lasts 90 days in
            this browser, and the key itself isn&rsquo;t kept.
          </p>
          <input
            type="password"
            autoFocus
            autoComplete="current-password"
            spellCheck={false}
            aria-label="Dashboard key"
            aria-invalid={error !== null}
            placeholder="DASHBOARD_KEY"
            className={`${dk.input} ${s.gateInput}`}
            value={value}
            onChange={(event) => setValue(event.target.value)}
          />
          {error && (
            <p role="alert" className={dk.error}>
              {error}
            </p>
          )}
        </div>
        <div className={dk.dialogFoot}>
          <button type="submit" className={`${dk.btn} ${dk.btnPrimary}`} disabled={checking || value.trim() === ""}>
            {checking ? <Loader2 size={13} className={dk.spin} aria-hidden /> : null}
            {checking ? "Signing in" : "Sign in"}
          </button>
        </div>
      </form>
    </div>
  )
}
