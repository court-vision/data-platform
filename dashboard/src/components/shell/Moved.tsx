import { Navigate, useSearchParams } from "react-router"

/** What an old address said to show, under the names the page it leads to reads. */
export function carried(old: URLSearchParams, renamed: Readonly<Record<string, string>> = {}): string {
  return new URLSearchParams([...old].map(([name, value]) => [renamed[name] ?? name, value])).toString()
}

/** Leads a page's old address, which emails and bookmarks still have, to the part of a page that it became. */
export function Moved({ to, part, renamed }: { to: string; part: string; renamed?: Readonly<Record<string, string>> }) {
  const [old] = useSearchParams()
  return <Navigate to={{ pathname: to, search: carried(old, renamed), hash: part }} replace />
}
