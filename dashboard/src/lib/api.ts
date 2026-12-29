import type { components } from "@/types/generated/api"
import { noteSignedIn, noteSignedOut } from "@/lib/session"

export type Schemas = components["schemas"]

export class ApiError extends Error {
  readonly status: number
  readonly code: string | null

  constructor(status: number, message: string, code: string | null = null) {
    super(message)
    this.name = "ApiError"
    this.status = status
    this.code = code
  }

  get unauthorized() {
    return this.status === 401 || this.status === 403
  }
}

/** A query's `retry`: two more tries, but not for an ended sign-in, which would only repeat the 401, nor for a read that the
 *  server cut off because it was too much (504): the database would be asked for all of it again. */
export const retryRead = (failures: number, error: Error) =>
  !(error instanceof ApiError && error.unauthorized) && !wasCutOff(error) && failures < 2

export const wasCutOff = (error: Error | null) => error instanceof ApiError && error.status === 504

/** A query's `refetchInterval`: every `ms`, until the server cuts a read off. A page left open doesn't ask for that one again by
 *  itself, or only after `later`. */
export const every =
  (ms: number, later: number | false = false) =>
  (query: { state: { error: Error | null } }) =>
    wasCutOff(query.state.error) ? later : ms

/** The same, and a 404 is an answer too. */
export const retryUnlessMissing = (failures: number, error: Error) =>
  !(error instanceof ApiError && error.status === 404) && retryRead(failures, error)

/** Pull `message` / `error_code` out of the API's error envelope, if it is one. */
async function readError(res: Response): Promise<ApiError> {
  let message = `${res.status} ${res.statusText}`.trim()
  let code: string | null = null
  try {
    const body = await res.json()
    if (typeof body?.message === "string") message = body.message
    else if (typeof body?.detail === "string") message = body.detail
    if (typeof body?.error_code === "string") code = body.error_code
  } catch {
    // not JSON: keep the status line
  }
  return new ApiError(res.status, message, code)
}

/**
 * Fetch a path of our own API. The browser sends the sign-in along by itself.
 *
 * One that no longer counts is noted here, so every caller falls back to the
 * sign-in page without handling 401 itself.
 */
export async function apiFetch<T>(path: string, init: RequestInit = {}): Promise<T> {
  const res = await fetch(path, { ...init, headers: { Accept: "application/json", ...init.headers } })

  if (!res.ok) {
    const error = await readError(res)
    if (error.unauthorized) noteSignedOut()
    throw error
  }
  return (await res.json()) as T
}

/** Trade the dashboard's key for a sign-in, which the answer leaves in the browser. False for a wrong key. */
export async function signIn(key: string): Promise<boolean> {
  const res = await fetch("/v1/dashboard/sign-in", {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ key }),
  })
  if (res.status === 401) return false
  if (!res.ok) throw await readError(res)
  noteSignedIn()
  return true
}

/** End the sign-in in this browser. Only the API can take the cookie back, so nothing is noted until it has. */
export async function signOut(): Promise<void> {
  await apiFetch("/v1/dashboard/sign-out", { method: "POST" })
  noteSignedOut()
}
