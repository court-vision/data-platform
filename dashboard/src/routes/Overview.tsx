import { useEffect, useRef } from "react"
import { useLocation } from "react-router"

import { Block, Head, Notice, Page, RefreshNote, SheetSkeleton, Tiles } from "@/components/blocks"
import { Alerts, NoneYet } from "@/components/MetricBlocks"
import { MetricsTable } from "@/components/MetricsTable"
import { ServiceMap } from "@/components/ServiceMap"
import { usePageContext } from "@/components/shell/pageContext"
import { NOW_REFETCH_MS, useMetrics, useMetricsNow } from "@/hooks/useMetrics"
import { useNow } from "@/hooks/useNow"
import { useViewParams } from "@/hooks/useViewParams"
import { parseWindow, pointsOf } from "@/lib/metrics"
import { readings, short, type MetricsNow } from "@/lib/services"
import { formatMs } from "@/lib/latency"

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
  const data = lately.data
  useOpenAt(ALERTS, data !== undefined && metrics.data !== undefined)

  const table = useRef<HTMLDivElement>(null)
  const pick = (key: string | null) => {
    update("service", key, "")
    if (key !== null) requestAnimationFrame(() => showUnder(table.current))
  }

  const alerts = data && (
    <div id={ALERTS}>
      <Alerts
        alerts={[...data.alerts, ...(metrics.data?.alerts.filter((alert) => alert.closed_at != null) ?? [])]}
        closedInAll={metrics.data?.closed_alerts ?? 0}
        now={now}
        window={window}
      />
    </div>
  )
  // A critical one is what this page is opened for
  const critical = data?.alerts.some((alert) => alert.level === "critical")
  const measured = metrics.data?.available && (
    <div ref={table}>
      <MetricsTable
        data={metrics.data}
        window={window}
        onWindow={(value) => update("window", value, "30d")}
        service={service}
        onEvery={() => pick(null)}
      />
    </div>
  )

  return (
    <Page>
      <Head
        title="Overview"
        sub="Every service, what it measured over the last 24 hours, and what one asks another. Pick one to see its metrics."
        actions={<RefreshNote updatedAt={lately.dataUpdatedAt} fetching={lately.isFetching} now={now} intervalMs={NOW_REFETCH_MS} />}
      />

      {(lately.error ?? metrics.error) && (
        <Notice>
          Could not refresh: {(lately.error ?? metrics.error)?.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      {!data ? (
        lately.error ? null : <SheetSkeleton label="Loading the services" />
      ) : !data.available ? (
        <NoneYet />
      ) : (
        <>
          <Totals data={data} />
          {critical && alerts}
          <Block title="Services" note="the last 24 hours, an hour a bar">
            <ServiceMap now={data} selected={service} onSelect={pick} />
          </Block>
          {service !== null && measured}
          {!critical && alerts}
          {service === null && measured}
        </>
      )}
    </Page>
  )
}

/** Brings the metrics of the service that was picked up to the middle of the page, so that the map they were picked on stays above them. */
function showUnder(table: HTMLElement | null) {
  const sheet = table?.closest("main")
  if (!table || !sheet) return
  const below = table.getBoundingClientRect().top - (sheet.getBoundingClientRect().top + sheet.clientHeight / 2)
  if (below > 0) sheet.scrollBy({ top: below, behavior: "smooth" })
}

/** Brings the part of the page that the address names into view, once it is there. */
function useOpenAt(id: string, ready: boolean) {
  const { hash } = useLocation()
  const wanted = ready && hash === `#${id}`
  useEffect(() => {
    if (wanted) document.getElementById(id)?.scrollIntoView()
  }, [id, wanted])
}

function Totals({ data }: { data: MetricsNow }) {
  const all = [...readings(data).values()]
  const asked = all.filter(({ state }) => state !== "asleep")
  const up = asked.filter(({ state }) => state === "up").length
  const down = asked.filter(({ state }) => state === "down")
  const sum = (of: (metric: MetricsNow["metrics"][number]) => number) => data.metrics.reduce((total, metric) => total + of(metric), 0)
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
