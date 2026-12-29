import * as Popover from "@radix-ui/react-popover"
import { ArrowUpRight, ChevronDown, Ellipsis, LogOut, RotateCw } from "lucide-react"
import { useState } from "react"
import { Link, useLocation } from "react-router"
import { toast } from "sonner"

import { LogoMark, Wordmark } from "@/from-frontend/components/brand/Logo"
import { MORE, PAGES, type Page, pageFor } from "@/components/shell/nav"
import { BarTrim, SnowYard, StringLights, useChristmas } from "@/desk/Christmas"
import { useDeskPortal } from "@/desk/DeskFrame"
import { CrustLeaves } from "@/from-frontend/components/desk/FallLeaves"
import { ThemePicker } from "@/desk/ThemePicker"
import { themeLeaves } from "@/from-frontend/components/desk/themes"
import { useDeskTheme } from "@/desk/useDeskTheme"
import { signOut } from "@/lib/api"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./shell.module.css"

/** The app this console runs the data for: the mark's way out. */
export const APP_URL = "https://www.courtvision.dev"

/**
 * The top of every page, as on the frontend's desks: the logo in the theme's
 * colors, the tabs, what this page is showing, then the bar's controls. Everything after
 * the tabs scrolls sideways when it does not fit, so no control is squeezed off
 * a phone, where the tabs leave the top bar for a bar of their own along the
 * bottom edge, as on the app's desks. A theme's trim hangs from the bar's bottom edge (Harvest's leaves,
 * the Christmas lights), and the Christmas themes stand a tree in the bar's
 * spare room.
 */
export function DeskBar({ context, onRefresh }: { context: string | null; onRefresh: () => void }) {
  const { pathname } = useLocation()
  const current = pageFor(pathname)
  const leaves = themeLeaves(useDeskTheme())
  const christmas = useChristmas()
  return (
    <>
      <header className={dk.bar}>
        {leaves ? <CrustLeaves /> : null}
        {christmas ? <StringLights /> : null}
        {/* The frontend's logo: the scoreboard mark and COURTVISION, the mark alone on phones. */}
        <Link to="/" className={dk.mark} title="Data platform overview" aria-label="Court Vision data platform">
          <LogoMark size={26} />
          <Wordmark className={dk.markText} />
        </Link>
        <nav className={dk.tabs} aria-label="Pages">
          <PageTabs current={current} />
        </nav>
        <div className={dk.barScroll}>
          <span className={dk.divider} />
          <span className={`${dk.label} ${s.context}`}>
            Data platform{context ? ` · ${context}` : ""}
          </span>
          {christmas ? <BarTrim /> : <span className={dk.spacer} />}
          <button type="button" className={dk.iconBtn} onClick={onRefresh} aria-label="Refresh" title="Refresh (R)">
            <RotateCw size={14} />
          </button>
          <ThemePicker />
          <a href={APP_URL} className={`${dk.iconBtn} ${dk.iconLink}`} aria-label="Court Vision" title="Court Vision, the app">
            <ArrowUpRight size={14} />
          </a>
          <button
            type="button"
            className={dk.iconBtn}
            onClick={() => signOut().catch((error: Error) => toast.error("Not signed out", { description: error.message }))}
            aria-label="Sign out"
            title="Sign out"
          >
            <LogOut size={14} />
          </button>
        </div>
      </header>
      {/* Phones: the desk stylesheet hides the bar's tabs and draws this bar along the bottom edge instead. */}
      <nav className={dk.phoneTabs} aria-label="Pages">
        <PageTabs current={current} />
      </nav>
    </>
  )
}

/** A tab each for the three pages a day starts with, and one more that opens the rest. */
function PageTabs({ current }: { current: Page | null }) {
  return (
    <>
      {PAGES.map(({ to, label, icon: Icon, key }) => (
        <Link key={to} to={to} className={`${dk.tab} ${s.tab}`} aria-current={current?.to === to ? "page" : undefined} title={`${label} (${key})`}>
          <Icon size={14} className={s.tabIcon} aria-hidden />
          {label}
        </Link>
      ))}
      <MoreTab current={current} />
    </>
  )
}

/** The last tab: a menu of the other pages. While one of them is open the tab carries its name. */
function MoreTab({ current }: { current: Page | null }) {
  const container = useDeskPortal()
  // Any way to another page closes it: a link, a key, Back
  const { key: visit } = useLocation()
  const [open, setOpen] = useState(false)
  const [at, setAt] = useState(visit)
  if (at !== visit) {
    setAt(visit)
    setOpen(false)
  }
  const inside = MORE.find((page) => page.to === current?.to)
  const Icon = inside?.icon ?? Ellipsis
  return (
    <Popover.Root open={open} onOpenChange={setOpen}>
      <Popover.Trigger asChild>
        <button type="button" className={`${dk.tab} ${s.tab} ${s.more}`} aria-current={inside ? "page" : undefined} title="The other pages (4 to 9)">
          <Icon size={14} className={s.tabIcon} aria-hidden />
          <span className={s.moreLabel}>{inside?.label ?? "More"}</span>
          <ChevronDown size={12} className={s.moreArrow} aria-hidden />
        </button>
      </Popover.Trigger>
      <Popover.Portal container={container}>
        <Popover.Content className={dk.menu} align="start" sideOffset={6} collisionPadding={8} data-pages>
          <MorePages current={current} />
        </Popover.Content>
      </Popover.Portal>
    </Popover.Root>
  )
}

export function MorePages({ current }: { current: Page | null }) {
  return (
    <nav className={dk.menuList} aria-label="Other pages">
      {MORE.map(({ to, label, icon: Icon, key, note }) => (
        <Link key={to} to={to} className={`${dk.menuItem} ${s.morePage}`} aria-current={current?.to === to ? "page" : undefined}>
          <Icon size={15} aria-hidden />
          <span className={s.moreText}>
            {label}
            <span className={dk.sub}>{note}</span>
          </span>
          <span className={`${dk.kbd} ${s.moreKey}`}>{key}</span>
        </Link>
      ))}
    </nav>
  )
}

/**
 * The bottom line of every page: the keys that work here, then what is deployed.
 * The Christmas themes put their yard (trees and presents in the snow) in a
 * strip of its own just above the line.
 */
export function DeskStatus({ keys, children }: { keys: Array<[string, string]>; children?: React.ReactNode }) {
  const christmas = useChristmas()
  return (
    <>
      {christmas ? <SnowYard /> : null}
      <footer className={dk.status}>
        <span className={`${dk.keys} ${s.keys}`}>
          {keys.map(([k, label]) => (
            <span key={`${k}-${label}`}>
              <span className={dk.kbd}>{k}</span> {label}
            </span>
          ))}
        </span>
        <span className={dk.spacer} />
        {children}
      </footer>
    </>
  )
}
