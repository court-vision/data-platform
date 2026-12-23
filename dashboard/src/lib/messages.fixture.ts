/** A small registry for the tests: a kept contract with a command, one behind on it, a live one of the same service, and one nobody has published. */
import type { Catalog, Registry, Schema, Uses } from "@/lib/registry"

const OLD = "1111111aaaaaaa"
const NOW = "2222222bbbbbbb"

const flows: Catalog = {
  document: "flows",
  title: "The flows",
  says: "What the backend and its flows say to each other.",
  calls: [
    { name: "Pickup/schedule", kind: "command", says: "Store the pickup. Then wait.", takes: "SchedulePickup", answers: "PickupAnswer" },
    { name: "write_pickup", kind: "route", at: "POST /v1/pickups/{id}/write", takes: "SchedulePickup", answers: "PickupResp" },
    { name: "read_sheet", kind: "route", at: "GET /v1/sheet", deprecated: true, query: [{ name: "day", type: "date", optional: true }], answers: "Sheet" },
  ],
  types: [
    {
      name: "SchedulePickup",
      kind: "message",
      says: "A pickup to make. The board has checked it.",
      fields: [
        { name: "player_id", type: "PlayerId", says: "who to add, by `espn_id`" },
        { name: "drops", type: "PlayerId[] | null", null: true, optional: true, limits: { maxItems: 3 } },
        { name: "tries", type: "int", default: 5, limits: { minimum: 1, maximum: 50 } },
        { name: "slot", type: "text", deprecated: true },
      ],
    },
    { name: "PlayerId", kind: "id", type: "int", says: "a player in ESPN's numbering", limits: { exclusiveMinimum: 0 } },
    { name: "PickupAnswer", kind: "message", fields: [{ name: "outcome", type: "Outcome" }] },
    { name: "PickupResp", kind: "message", fields: [{ name: "status", type: "text" }, { name: "data", type: "PickupAnswer" }] },
    { name: "Outcome", kind: "words", says: "What came of it.", words: { stored: "it waits for its time", refused: "" } },
    { name: "Sheet", kind: "message", fields: [{ name: "rows", type: "{text: Row}" }] },
    { name: "Row", kind: "choice", by: "kind", cases: { player: "PlayerRow" } },
    { name: "PlayerRow", kind: "message", fields: [{ name: "player_id", type: "PlayerId" }] },
  ],
}

const api: Catalog = {
  document: "api",
  title: "The API",
  says: "",
  calls: [
    { name: "get_player_v1_players__id__get", kind: "route", at: "GET /v1/players/{id}", query: [{ name: "view", type: "View", optional: true }], answers: "PlayerResp" },
    { name: "get_team_v1_teams__id__get", kind: "route", at: "GET /v1/teams/{id}", answers: "TeamResp" },
  ],
  types: [
    { name: "PlayerResp", kind: "message", fields: [{ name: "status", type: "text" }, { name: "data", type: "Player" }] },
    { name: "Player", kind: "message", says: "One player.", fields: [{ name: "name", type: "text" }] },
    { name: "View", kind: "words", words: { season: "", week: "" } },
    { name: "TeamResp", kind: "message", fields: [{ name: "data", type: "text" }] },
  ],
}

const object = (properties: Record<string, unknown>, required: string[] = []) => ({ type: "object", properties, required })

const old: Schema = {
  webhooks: { "Pickup/schedule": { post: { description: "Store it." } } },
  paths: { "/v1/pickups/{id}/write": { post: { operationId: "write_pickup" } } },
  components: {
    schemas: {
      SchedulePickup: object({ player_id: { type: "integer" }, tries: { type: "integer", description: "how many" }, title: { type: "string" } }, ["player_id"]),
      PlayerId: { type: "integer" },
      PickupAnswer: object({}),
      PickupResp: object({}),
      Outcome: { enum: ["stored"] },
      Dropped: object({}),
      ValidationError: object({}),
    },
  },
}

const newest: Schema = {
  webhooks: { "Pickup/schedule": { post: { description: "Store the pickup. Then wait." } } },
  paths: { "/v1/pickups/{id}/write": { post: { operationId: "write_pickup" } }, "/v1/sheet": { get: { operationId: "read_sheet" } } },
  components: {
    schemas: {
      SchedulePickup: object({ tries: { description: "how many times", type: "integer" }, player_id: { type: "integer" }, drops: { type: "array" } }, ["player_id"]),
      PlayerId: { type: "integer" },
      PickupAnswer: object({}),
      PickupResp: object({}),
      Outcome: { enum: ["stored", "refused"] },
      Sheet: object({}),
      Row: object({}),
      PlayerRow: object({}),
    },
  },
}

const uses: Record<string, Uses | null> = {
  gofer: {
    reader: "gofer",
    programs: [
      { name: "worker", reads: [{ document: "flows", pinned: OLD, names: ["Pickup/schedule", "write_pickup", "SchedulePickup", "Dropped"] }] },
      { name: "relay", reads: [{ document: "flows", pinned: NOW, names: ["Sheet"] }] },
    ],
  },
  frontend: { reader: "frontend", programs: [{ name: "frontend", reads: [{ document: "api", pinned: null, names: ["Player"] }] }] },
  writer: null,
}

export const REGISTRY: Registry = {
  documents: [
    { name: "flows", service: "backend", readers: { gofer: "go" }, kept: true, why: "A journal keeps each one.", branch: "main" },
    { name: "api", service: "backend", readers: { frontend: "typescript" }, kept: false, why: "Only a page calls it.", branch: "api/main" },
    { name: "drafts", service: "drafts", readers: { writer: "python" }, kept: false, why: "Asked and used at once.", branch: "drafts/main" },
  ],
  catalogs: { flows, api, drafts: null },
  uses,
  schemas: { flows: { newest, [OLD]: old, [NOW]: newest } },
}
