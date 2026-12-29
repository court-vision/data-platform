import { useEffect, useRef } from "react"

import { Block, Head, Notice, Page, RefreshNote, SheetSkeleton, Tiles } from "@/components/blocks"
import { Alerts, NoneYet } from "@/components/MetricBlocks"
import { MetricsTable } from "@/components/MetricsTable"
import { ProjectHardware } from "@/components/ProjectHardware"
import { ServiceCards } from "@/components/ServiceCards"
import { ServiceMap } from "@/components/ServiceMap"
import { ServicePanel } from "@/components/ServicePanel"
import { usePageContext } from "@/components/shell/pageContext"
import { NOW_REFETCH_MS, useMetrics, useMetricsNow } from "@/hooks/useMetrics"
import { useNow } from "@/hooks/useNow"
import { useOpenAt } from "@/hooks/useOpenAt"
import { useViewParams } from "@/hooks/useViewParams"
import { notIn, parseWindow as parseHardware } from "@/lib/hardware"
import { formatMs } from "@/lib/latency"
import { eachOnce, openAlerts, parseWindow, pointsOf } from "@/lib/metrics"
import { isWork, readings, short, type MetricsNow } from "@/lib/services"

/** Where a link to what is wrong leads (/metrics, which moxie's alerts and its morning email link to). */
export const ALERTS = "alerts"

/** All of Court Vision as it is now: which services are up, what each measures, and what is wrong. The service and the window live in the URL. */
export function Overview() {
  usePageContext("Overview")
  const [params, update] = useViewParams()
  const window = parseWindow(params.get("window"))
  const service = params.get("service")
  const lately = useMetricsNow()
  const metrics = useMetrics(window)
  const now = useNow()
  // What is open is `lately`'s to say, which is asked more often; while it can't be read, the window's alerts say it too
  const inWindow = metrics.data?.alerts ?? []
  const known = eachOnce([...(lately.data?.alerts ?? []), ...(lately.error ? inWindow : inWindow.filter((alert) => alert.closed_at != null))])
  const open = openAlerts(known)
  const data = lately.data && { ...lately.data, alerts: open }
  useOpenAt(ALERTS, !lately.isPending && !metrics.isPending)

  const picked = data && service !== null ? readings(data).get(service) : undefined
  const under = useRef<HTMLDivElement>(null)
  // A click brings the panel into view once it is there; an address that names a service opens at the top
  const clicked = useRef(false)
  const pick = (key: string | null) => {
    clicked.current = key !== null
    update("service", key, "")
  }
  useEffect(() => {
    if (clicked.current) showUnder(under.current)
    clicked.current = false
  }, [service])

  const alerts = (data ?? metrics.data)?.available && (
    <div id={ALERTS}>
      <Alerts
        alerts={known}
        closedInAll={metrics.data?.closed_alerts ?? 0}
        now={now}
        window={metrics.data?.window ?? window}
      />
    </div>
  )
  // A critical one is what this page is opened for
  const critical = open.some((alert) => alert.level === "critical")
  const measured = metrics.data?.available && (
    <MetricsTable
      data={metrics.data}
      window={window}
      onWindow={(value) => update("window", value, "30d")}
      service={picked ? service : null}
    />
  )

  return (
    <Page>
      <Head
        title="Overview"
        sub="Every service, what it measured over the last 24 hours, and what one asks another. Pick one to see it up close."
        actions={<RefreshNote updatedAt={lately.dataUpdatedAt} fetching={lately.isFetching} now={now} intervalMs={NOW_REFETCH_MS} />}
      />

      {(lately.error ?? metrics.error) && (
        <Notice>
          Could not refresh: {(lately.error ?? metrics.error)?.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {/* What each service runs is read from the service itself: with the database down it is what can still answer */}
      {(lately.error || data?.available === false) && <ServiceCards />}
      {!data ? (
        lately.error ? (
          <>
            {alerts}
            {measured}
          </>
        ) : (
          <SheetSkeleton label="Loading the services" />
        )
      ) : !data.available ? (
        <NoneYet />
      ) : (
        <>
          <Totals data={data} />
          {critical && alerts}
          <Block title="Services" note="the last 24 hours, an hour a bar">
            <ServiceMap now={data} selected={service} onSelect={pick} />
          </Block>
          {picked && (
            <div ref={under}>
              <ServicePanel data={data} reading={picked} now={now} window={window} onEvery={() => pick(null)} />
            </div>
          )}
          {!picked && (
            <ProjectHardware
              window={parseHardware(params.get("hardware"))}
              onWindow={(value) => update("hardware", value, "24h")}
              notIn={notIn(readings(data).values())}
            />
          )}
          {!critical && !picked && alerts}
          {measured}
        </>
      )}
    </Page>
  )
}

/** Brings what stands under the map up to the middle of the page, so that the map it was picked on stays above it. */
function showUnder(panel: HTMLElement | null) {
  const sheet = panel?.closest("main")
  if (!panel || !sheet) return
  const below = panel.getBoundingClientRect().top - (sheet.getBoundingClientRect().top + sheet.clientHeight / 2)
  if (below > 0) sheet.scrollBy({ top: below, behavior: "smooth" })
}

function Totals({ data }: { data: MetricsNow }) {
  const all = [...readings(data).values()]
  const asked = all.filter(({ state }) => state !== "asleep")
  const up = asked.filter(({ state }) => state === "up").length
  const down = asked.filter(({ state }) => state === "down")
  const sum = (of: (metric: MetricsNow["metrics"][number]) => number) => data.metrics.filter(isWork).reduce((total, metric) => total + of(metric), 0)
  const failed = sum((metric) => metric.failed)
  const critical = data.alerts.filter((alert) => alert.level === "critical").length
  const requests = data.metrics.find((metric) => metric.service === "backend" && metric.name === "api.request")
  return (
    <Tiles
      tiles={[
        {
          label: "Services up",
          value: `${up} of ${asked.length}`,
          tone: down.length > 0 ? "down" : up === asked.length ? "up" : undefined,
          note: down.length > 0 ? `down: ${down.map(({ service }) => service.label).join(", ")}` : up < asked.length ? `no word of ${asked.length - up}` : "asked once a minute",
        },
        {
          label: "Open alerts",
          value: data.alerts.length,
          tone: critical > 0 ? "down" : data.alerts.length > 0 ? "warn" : "up",
          note: critical > 0 ? `${critical} critical` : data.alerts.length > 0 ? "warnings" : "nothing is wrong",
        },
        { label: "Failed", value: failed.toLocaleString("en-US"), tone: failed > 0 ? "warn" : undefined, note: `of ${short(sum(pointsOf))} measured in 24 hours` },
        { label: "Requests", value: requests ? short(pointsOf(requests)) : "—", note: requests ? `to the backend, half within ${formatMs(requests.p50)}` : "to the backend" },
      ]}
    />
  )
}
