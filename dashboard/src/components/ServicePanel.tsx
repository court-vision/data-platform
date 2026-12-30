import type { ReactNode } from "react"
import { Link } from "react-router"
import type { Lately } from "typestry/metrics"

import { Block } from "@/components/blocks"
import { OpenAlerts } from "@/components/MetricBlocks"
import { useLatency } from "@/hooks/useLatency"
import { useServices } from "@/hooks/useServices"
import { formatMs, latencyHref, routeHref, sortRoutes } from "@/lib/latency"
import { metricHref, type MetricsWindow } from "@/lib/metrics"
import { describeState, formatCpu, formatMemory, homeOf, type MetricsNow, type Reading } from "@/lib/services"
import { formatUptime } from "@/lib/time"
import type { RouteLatency } from "@/lib/timings"
import dk from "@/from-frontend/components/desk/desk.module.css"
import l from "./latency.module.css"
import s from "./sheet.module.css"

/** How many of its routes are shown: the Latency page has them all. */
const SLOWEST = 5
const WINDOW = "24h"

interface Props {
  data: MetricsNow
  reading: Reading
  now: number
  window: MetricsWindow
  onEvery: () => void
}

/** The service picked on the map: how it is, what it runs, what is wrong with it and which of its routes are slow. */
export function ServicePanel({ data, reading, now, window, onEvery }: Props) {
  const { service, memory, cpu, metrics, hours, failed } = reading
  const running = useServices().data?.services.find(({ key }) => key.replaceAll("_", "-") === service.key)
  const answers = metrics.some((metric) => metric.service === service.key && metric.name === "api.request")
  const alerts = data.alerts.filter((alert) => homeOf({ service: alert.service, name: alert.metric }) === service.key)
  const measured = hours.reduce((total, hour) => total + hour, 0)
  return (
    <>
      <Block
        title={service.label}
        note={service.role}
        right={
          <button type="button" className={`${dk.btn} ${dk.btnSmall}`} onClick={onEvery}>
            Every service
          </button>
        }
      >
        <dl className={s.facts}>
          <Fact name="How it is">{describeState(reading, data.until)}</Fact>
          {running?.version && (
            <Fact name="Running">
              {running.version}
              {running.uptime_s != null && `, up ${formatUptime(running.uptime_s)}`}
            </Fact>
          )}
          <Fact name="Last 24 hours">
            {measured === 0 ? "nothing measured" : `${measured.toLocaleString("en-US")} measured, ${failed === 0 ? "none" : failed.toLocaleString("en-US")} failed`}
          </Fact>
          {memory?.p50 != null && <Fact name="Memory">{took(memory, formatMemory, window)}</Fact>}
          {cpu?.p50 != null && <Fact name="Processor">{took(cpu, (percent) => `${formatCpu(percent)} of a core`, window)}</Fact>}
          <Fact name="Open alerts">{alerts.length || "none"}</Fact>
        </dl>
      </Block>
      {(alerts.length > 0 || answers) && (
        <div className={s.two}>
          {alerts.length > 0 && <OpenAlerts alerts={alerts} now={now} window={window} />}
          {answers && <Slowest service={service.key} />}
        </div>
      )}
    </>
  )
}

/** What its container took of something in the last 24 hours, and a way to its days. */
function took(metric: Lately, format: (value: number) => string, window: MetricsWindow): ReactNode {
  return (
    <>
      <Link to={metricHref(metric, window)} className={s.textLink}>
        {format(metric.p50!)}
      </Link>
      {metric.longest != null && `, ${format(metric.longest)} at most`}
    </>
  )
}

function Fact({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className={s.fact}>
      <dt className={s.factKey}>{name}</dt>
      <dd className={s.factVal}>{children}</dd>
    </div>
  )
}

function Slowest({ service }: { service: string }) {
  const query = useLatency(WINDOW, service)
  // While another service's load, the last one's are still there
  const routes = query.data?.service === service ? query.data.routes : null
  return (
    <Block
      title="Slowest routes"
      note="by p95, the last 24 hours"
      right={
        <Link to={`${latencyHref(WINDOW, service)}&sort=p95`} className={s.textLink}>
          All its routes
        </Link>
      }
    >
      {routes === null ? (
        <p className={s.empty}>{query.error ? `Could not load them: ${query.error.message}` : "Loading its routes"}</p>
      ) : routes.length === 0 ? (
        <p className={s.empty}>No requests in the last 24 hours.</p>
      ) : (
        <Routes routes={sortRoutes(routes, "p95").slice(0, SLOWEST)} />
      )}
    </Block>
  )
}

function Routes({ routes }: { routes: RouteLatency[] }) {
  return (
    <div className={s.bleed}>
      <table className={s.table}>
        <thead>
          <tr>
            <th scope="col">Route</th>
            <th scope="col" className={s.num}>Requests</th>
            <th scope="col" className={s.num}>p50</th>
            <th scope="col" className={s.num}>p95</th>
            <th scope="col" className={s.num}>5xx</th>
          </tr>
        </thead>
        <tbody>
          {routes.map((route) => (
            <tr key={`${route.method} ${route.route}`}>
              <th scope="row">
                <span className={l.routeName}>
                  <span className={l.method}>{route.method}</span>
                  <Link to={routeHref(route, WINDOW)} className={`${s.nameLink} ${l.path}`}>
                    {route.route}
                  </Link>
                </span>
              </th>
              <td className={s.num}>{route.requests.toLocaleString("en-US")}</td>
              <td className={s.num}>{formatMs(route.p50_ms)}</td>
              <td className={s.num}>{formatMs(route.p95_ms)}</td>
              <td className={`${s.num} ${route.errors > 0 ? s.bad : ""}`}>{route.errors > 0 ? route.errors.toLocaleString("en-US") : "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
