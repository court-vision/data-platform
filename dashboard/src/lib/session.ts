import { useSyncExternalStore } from "react"

// The sign-in is a cookie that no script can read, this page's included (core/dashboard_auth.py). What the page keeps is
// only that it has one, so it knows whether to ask for the key. The API decides: a 401 takes the note away.
const SIGNED_IN = "cv_dashboard_signed_in"

// Until December 2026 the page kept the token that our services share. A browser that still has it forgets it here.
const OLD_TOKEN = "cv_pipeline_token"
try {
  localStorage.removeItem(OLD_TOKEN)
} catch {
  // storage is blocked, so it never held one
}

// Dev only: `VITE_DEV_SIGNED_IN=1 bun run dev` starts past the sign-in, for a page whose answers are made up in a browser
// test. `import.meta.env.DEV` is a build-time constant, so none of this reaches a production bundle.
let past: boolean = import.meta.env.DEV ? Boolean(import.meta.env.VITE_DEV_SIGNED_IN) : false

// For when storage refuses the note (site data blocked): until reload.
let unwritten = false

const listeners = new Set<() => void>()
const emit = () => listeners.forEach((listener) => listener())

function read(): boolean {
  try {
    return localStorage.getItem(SIGNED_IN) !== null || unwritten || past
  } catch {
    return unwritten || past
  }
}

export function noteSignedIn() {
  try {
    localStorage.setItem(SIGNED_IN, "1")
  } catch {
    unwritten = true
  }
  emit()
}

export function noteSignedOut() {
  past = false
  unwritten = false
  try {
    localStorage.removeItem(SIGNED_IN)
  } catch {
    // nothing to take away
  }
  emit()
}

function subscribe(listener: () => void) {
  listeners.add(listener)
  // Another tab signing in or out does it for this one too: the cookie is the browser's.
  window.addEventListener("storage", listener)
  return () => {
    listeners.delete(listener)
    window.removeEventListener("storage", listener)
  }
}

export const useSignedIn = (): boolean => useSyncExternalStore(subscribe, read, () => false)
