import { Activity, Coins, Database, Globe, SlidersHorizontal, Target, Timer, UserX, Waypoints, type LucideIcon } from "lucide-react"

export interface Page {
  to: string
  label: string
  icon: LucideIcon
  /** The key that opens it. Not R or T, which are taken (AppShell.tsx). */
  key: string
  /** The addresses under it besides its own: what is opened from its rows. */
  holds?: readonly string[]
}

export interface MorePage extends Page {
  /** What it is for, in the menu's second line. */
  note: string
}

/** The bar's tabs: how we are doing, how fast, and the data. A page about one thing goes in MORE. */
export const PAGES: readonly Page[] = [
  { to: "/", label: "Overview", icon: Activity, key: "1", holds: ["/metrics"] },
  { to: "/latency", label: "Latency", icon: Timer, key: "2" },
  { to: "/data", label: "Data", icon: Database, key: "3", holds: ["/pipelines", "/quality"] },
]

/** The pages behind the last tab. Adding one is a route in App.tsx plus a line here. */
export const MORE: readonly MorePage[] = [
  { to: "/model", label: "Model", icon: Target, key: "4", note: "How good the prices are" },
  { to: "/projections", label: "Projections", icon: SlidersHorizontal, key: "5", note: "The season, and what we change by hand" },
  { to: "/availability", label: "Availability", icon: UserX, key: "6", note: "Who knew first that a player was out" },
  { to: "/ai-spend", label: "AI spend", icon: Coins, key: "7", note: "What Dime and the analyst cost" },
  { to: "/website", label: "Website", icon: Globe, key: "8", note: "Who comes, and how fast it is" },
  { to: "/messages", label: "Messages", icon: Waypoints, key: "9", note: "What the services say to one another" },
]

const ALL: readonly Page[] = [...PAGES, ...MORE]

export function pageOfKey(key: string): Page | null {
  return ALL.find((page) => page.key === key) ?? null
}

/** The page a path belongs to: its own, or the one it is opened from. */
export function pageFor(pathname: string): Page | null {
  const under = (address: string) => address !== "/" && (pathname === address || pathname.startsWith(`${address}/`))
  return ALL.find((page) => pathname === page.to || [page.to, ...(page.holds ?? [])].some(under)) ?? null
}
