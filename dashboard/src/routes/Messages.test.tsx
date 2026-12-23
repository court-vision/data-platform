import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter, Route, Routes } from "react-router"

import { registryQuery } from "@/hooks/useRegistry"
import { REGISTRY } from "@/lib/messages.fixture"
import type { Registry } from "@/lib/registry"
import { Message } from "@/routes/Message"
import { MessageCall } from "@/routes/MessageCall"
import { Messages } from "@/routes/Messages"
import { pressed } from "@/test-helpers"

// No DOM and no network: the pages render to markup from a registry put in the query cache.

function render(path: string, registry: Registry = REGISTRY): string {
  const client = new QueryClient()
  client.setQueryData(registryQuery.queryKey, registry)
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <Routes>
          <Route path="/messages" element={<Messages />} />
          <Route path="/messages/:document/:name" element={<Message />} />
          <Route path="/messages/:document/calls/*" element={<MessageCall />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

/** The markup's words, its tags gone. */
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ")
/** The rows of the list, from its controls on. */
const list = (html: string) => text(html.slice(html.indexOf('class="controls"')))

describe("the list", () => {
  test("counts what there is, who has reported, and who is behind on what it uses", () => {
    const page = text(render("/messages"))
    expect(page).toContain("Messages 11 in 2 of 3 contracts")
    expect(page).toContain("Calls 5 4 routes, 1 command")
    expect(page).toContain("Readers 3 no word yet from writer")
    expect(page).toContain("Behind 1 1 in what it uses")
  })

  test("each contract has its readers, the commit each pins, and what it has missed", () => {
    const page = text(render("/messages"))
    expect(page).toContain("worker 1111111 7 changes behind, 2 of what it uses")
    expect(page).toContain("relay 2222222 current")
    expect(page).toContain("frontend writes its own file from the newest")
    expect(page).toContain("Going away: read_sheet , SchedulePickup.slot")
  })

  test("a contract that isn't there yet and a reader that hasn't reported say so", () => {
    const page = text(render("/messages?doc=drafts"))
    expect(page).toContain("drafts hasn't published it yet")
    expect(page).toContain("writer (Python) hasn't reported which ones yet")
    expect(page).toContain("drafts hasn't published this contract yet.")
  })

  test("a message's row says which way it goes", () => {
    const page = list(render("/messages"))
    expect(page).toContain("SchedulePickup A pickup to make. 4 fields backend ⇄ worker")
    expect(page).toContain("Sheet 1 field backend → relay")
    expect(page).toContain("TeamResp 1 field backend → nobody known")
    expect(render("/messages")).toContain('role="img" aria-label="to and from"')
  })

  test("the address narrows it: a contract, a program, a search, the calls", () => {
    const calls = render("/messages?doc=api&view=calls")
    expect(calls).toMatch(pressed("Calls"))
    expect(calls).toMatch(pressed("api"))
    expect(list(calls)).toContain("get_player GET /v1/players/{id} nothing PlayerResp frontend")
    expect(list(calls)).not.toContain("write_pickup")

    const relay = list(render("/messages?who=relay"))
    expect(relay).toContain("only relay's")
    expect(relay).toContain("PlayerRow")
    expect(relay).not.toContain("PickupAnswer")

    expect(list(render("/messages?doc=api&who=nobody"))).toMatch(/no known use .*TeamResp/)
    expect(list(render("/messages?q=refused"))).toContain("Outcome")
  })

  test("a search that finds only calls points at them", () => {
    const html = render("/messages?q=pickup+write")
    expect(list(html)).toContain("Nothing here matches. 1 call does")
    expect(html).toContain('href="/messages?q=pickup+write&amp;view=calls"')
  })

  test("a link keeps what else is on screen, and leaves out the view a page opens on", () => {
    expect(render("/messages?q=messages")).toContain('href="/messages?q=messages&amp;doc=flows"')
    expect(render("/messages?q=zzz&view=calls&doc=api")).toContain('href="/messages?q=zzz&amp;view=calls&amp;who=worker"')
  })

  test("a line of the drawing opens a contract at its reader, and a box narrows to one program and back", () => {
    expect(render("/messages")).toContain('href="/messages?doc=flows&amp;who=worker"')
    expect(render("/messages")).toMatch(/class="box"[^>]*href="\/messages\?who=worker"|href="\/messages\?who=worker"[^>]*class="box"/)
    expect(render("/messages?who=worker")).toMatch(/title="Show everything again"/)
  })
})

describe("one message", () => {
  test("its fields, each with its type, what it may be and what it is", () => {
    const html = render("/messages/flows/SchedulePickup")
    const page = text(html)
    expect(page).toContain("player_id PlayerId who to add, by espn_id")
    expect(html).toContain('<code class="code">espn_id</code>')
    expect(html).toContain('href="/messages/flows/PlayerId"')
    expect(page).toContain("drops PlayerId [] | null may be null, or left out · at most 3 items")
    expect(page).toContain("tries int may be left out: 5 · at least 1, at most 50")
    expect(page).toContain("slot text deprecated")
  })

  test("who sends it and who reads it, in which calls, and what a pin has missed", () => {
    const page = text(render("/messages/flows/SchedulePickup"))
    expect(page).toContain("Sent by backend its own contract In Pickup/schedule worker 1111111")
    expect(page).toContain("Changed since that commit: drops is new, title is gone In write_pickup")
    expect(text(render("/messages/flows/PlayerRow"))).toContain("Met inside Row None of the calls its code names carries it")
  })

  test("a set of words, a choice of messages and an id are each said as what they are", () => {
    expect(text(render("/messages/flows/Outcome"))).toContain("One of these words 2 Word What it means stored it waits for its time refused")
    expect(text(render("/messages/flows/Row"))).toContain("One of these messages 1 told apart by its kind")
    expect(text(render("/messages/flows/PlayerId"))).toContain("Written as int")
  })

  test("a name that isn't there is a 404 with a way back", () => {
    expect(render("/messages/flows/Nope")).toContain("No message called Nope in flows")
    expect(render("/messages/nope/Nope")).toContain('href="/messages"')
  })
})

describe("one call", () => {
  test("a command, whose name has a slash: who sends it, who handles it, and both messages written out", () => {
    const page = text(render("/messages/flows/calls/Pickup/schedule"))
    expect(page).toContain("a command, sent through Restate")
    expect(page).toMatch(/Sent by backend its own contract .*Handled by worker 1111111/)
    expect(page).toContain("Takes SchedulePickup")
    expect(page).toContain("Answers PickupAnswer")
  })

  test("a route: its address, what may follow the ?, and that it is going away", () => {
    const page = text(render("/messages/flows/calls/read_sheet"))
    expect(page).toContain("deprecated GET /v1/sheet")
    expect(page).toContain("After the ? 1 Field Type What it is day date may be left out")
    expect(page).toContain("Called by Nobody whose code is known.")
    expect(page).toContain("Takes nothing")
  })

  test("a name that isn't there is a 404", () => {
    expect(render("/messages/flows/calls/nope")).toContain("No call named nope in flows")
  })
})
