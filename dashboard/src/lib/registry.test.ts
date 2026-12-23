import { afterEach, beforeEach, expect, test } from "bun:test"

import { REGISTRY } from "@/lib/messages.fixture"
import { loadRegistry } from "@/lib/registry"

const RAW = "https://raw.githubusercontent.com/court-vision/typestry/"
const real = globalThis.fetch
let asked: Array<{ file: string; init?: RequestInit }> = []
let files: Record<string, unknown> = {}

beforeEach(() => {
  asked = []
  const { newest, ...pinned } = REGISTRY.schemas.flows
  files = {
    "refs/heads/main/catalog/index.json": { documents: REGISTRY.documents },
    "refs/heads/main/catalog/flows.json": REGISTRY.catalogs.flows,
    "refs/heads/api/main/catalog/api.json": REGISTRY.catalogs.api,
    "refs/heads/uses/gofer/uses/gofer.json": REGISTRY.uses.gofer,
    "refs/heads/uses/frontend/uses/frontend.json": REGISTRY.uses.frontend,
    "refs/heads/main/schemas/flows.json": newest,
    ...Object.fromEntries(Object.entries(pinned).map(([commit, schema]) => [`${commit}/schemas/flows.json`, schema])),
  }
  globalThis.fetch = (async (url: string, init?: RequestInit) => {
    const file = url.slice(RAW.length)
    asked.push({ file, init })
    return file in files ? Response.json(files[file]) : new Response("404: Not Found", { status: 404 })
  }) as unknown as typeof fetch
})

afterEach(() => {
  globalThis.fetch = real
})

test("reads what the table says there is, each contract from its own branch, and only the commits that are pinned", async () => {
  expect(await loadRegistry()).toEqual(REGISTRY)
  expect(asked.map(({ file }) => file)).toContain("refs/heads/drafts/main/catalog/drafts.json")
  expect(asked.filter(({ file }) => file.includes("schemas/"))).toHaveLength(3)
})

test("GitHub is never sent the pipeline token, and is asked again for a branch but not for a commit", async () => {
  await loadRegistry()
  for (const { file, init } of asked) {
    expect(init?.headers).toBeUndefined()
    expect(init?.cache).toBe(file.startsWith("refs/heads/") ? "no-cache" : "force-cache")
  }
})

test("a registry that can't be read is an error, not an empty page", async () => {
  delete files["refs/heads/main/catalog/index.json"]
  expect(loadRegistry()).rejects.toThrow("The registry has no catalog")
  globalThis.fetch = (async () => new Response("", { status: 503 })) as unknown as typeof fetch
  expect(loadRegistry()).rejects.toThrow("GitHub answered 503 for catalog/index.json")
})
