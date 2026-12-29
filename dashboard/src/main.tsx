import "@fontsource-variable/geist"
import "@fontsource-variable/geist-mono"
// The logo's wordmark (700) and the Neutral pair's display face (600).
import "@fontsource/chakra-petch/600.css"
import "@fontsource/chakra-petch/700.css"
// The faces a theme can set as its --desk-sans (fonts.ts in the frontend): Space
// Grotesk for Chalk, Barlow Semi Condensed for Blacktop, Fraunces (every axis,
// for its soft one) for Harvest and Hearth, Nunito for Peppermint and Evergreen,
// which also set Berkshire Swash as their --display-face (names and titles).
// A browser fetches a face's file only when a theme draws with it.
import "@fontsource-variable/space-grotesk"
import "@fontsource/barlow-semi-condensed/400.css"
import "@fontsource/barlow-semi-condensed/500.css"
import "@fontsource/barlow-semi-condensed/600.css"
import "@fontsource-variable/fraunces/full.css"
import "@fontsource-variable/nunito"
import "@fontsource/berkshire-swash/400.css"
import "@/index.css"

import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { StrictMode } from "react"
import { createRoot } from "react-dom/client"

import { App } from "@/App"
import { wasCutOff } from "@/lib/api"

const queryClient = new QueryClient({
  defaultOptions: {
    queries: { staleTime: 10_000, refetchOnWindowFocus: (query) => !wasCutOff(query.state.error) },
  },
})

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </StrictMode>,
)
