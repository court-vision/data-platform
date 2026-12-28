import { createBrowserRouter, RouterProvider } from "react-router"

import { AppShell } from "@/components/shell/AppShell"
import { Moved } from "@/components/shell/Moved"
import { TokenGate } from "@/components/shell/TokenGate"
import { DeskFrame } from "@/desk/DeskFrame"
import { useToken } from "@/lib/token"
import { AiSpend } from "@/routes/AiSpend"
import { Availability } from "@/routes/Availability"
import { CHECKS, Data } from "@/routes/Data"
import { Latency } from "@/routes/Latency"
import { LatencyRoute } from "@/routes/LatencyRoute"
import { Message } from "@/routes/Message"
import { MessageCall } from "@/routes/MessageCall"
import { Messages } from "@/routes/Messages"
import { Metric } from "@/routes/Metric"
import { Model } from "@/routes/Model"
import { ModelChance } from "@/routes/ModelChance"
import { ModelIdeas } from "@/routes/ModelIdeas"
import { ModelVersions } from "@/routes/ModelVersions"
import { NotFound } from "@/routes/NotFound"
import { ALERTS, Overview } from "@/routes/Overview"
import { PipelineDetail } from "@/routes/PipelineDetail"
import { Projections } from "@/routes/Projections"
import { QualityRun } from "@/routes/QualityRun"
import { Website } from "@/routes/Website"

/** The gate lives inside the router, so a deep link survives signing in. */
function Root() {
  const token = useToken()
  return token === null ? <TokenGate /> : <AppShell />
}

// Client-side routes. main_public.py answers any path outside /v1 and /assets
// with index.html, so a hard refresh on a deep link lands back here.
const router = createBrowserRouter([
  {
    element: <Root />,
    children: [
      { index: true, element: <Overview /> },
      { path: "data", element: <Data /> },
      { path: "pipelines/:name", element: <PipelineDetail /> },
      { path: "quality", element: <Moved to="/data" part={CHECKS} renamed={{ limit: "runs" }} /> },
      { path: "quality/runs/:runId", element: <QualityRun /> },
      { path: "projections", element: <Projections /> },
      { path: "model", element: <Model /> },
      { path: "model/chance", element: <ModelChance /> },
      { path: "model/ideas", element: <ModelIdeas /> },
      { path: "model/versions", element: <ModelVersions /> },
      { path: "latency", element: <Latency /> },
      { path: "latency/route", element: <LatencyRoute /> },
      { path: "metrics", element: <Moved to="/" part={ALERTS} /> },
      { path: "metrics/:service/:name", element: <Metric /> },
      { path: "website", element: <Website /> },
      { path: "availability", element: <Availability /> },
      { path: "ai-spend", element: <AiSpend /> },
      { path: "messages", element: <Messages /> },
      { path: "messages/:document/:name", element: <Message /> },
      { path: "messages/:document/calls/*", element: <MessageCall /> },
      { path: "*", element: <NotFound /> },
    ],
  },
])

/** Every page renders inside the desk frame: its tokens, its theme, its toasts. */
export function App() {
  return (
    <DeskFrame>
      <RouterProvider router={router} />
    </DeskFrame>
  )
}
