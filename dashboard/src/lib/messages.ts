/**
 * The Messages page's model: from the registry's files (registry.ts) to who sends each message and who
 * reads it. No React and no fetching, so each rule is tested on its own.
 *
 * Nobody writes down who reads what. A reader's CI reports the names its code uses, and the rest follows:
 * a program that names a message meets every message inside it, one that names a call meets what the call
 * takes and answers, and which end it is on is the call's to say.
 */
import type { Call, Catalog, DocumentRow, Field, Registry, Schema, TypeDef, Uses } from "@/lib/registry"

/** What changed in a contract, or in one message of it, since a commit, wording aside: the names of its types and calls, or of its fields. */
export interface Drift {
  changed: string[]
  added: string[]
  gone: string[]
}

/** A program that reads a document: a service of its own, or a repo that is one program. */
export interface Program {
  name: string
  reader: string
  /** The commit it pins. Null: it keeps a file of its own. */
  pinned: string | null
  /** The contract as that commit has it. */
  old: Schema | null
  /** What changed since. Null when that can't be told. */
  drift: Drift | null
  /** What its code names, also what the newest contract no longer has. */
  named: Set<string>
  calls: Set<string>
  /** Every type it meets, and the one it is inside of there (none: its code names it, or a call carries it). */
  meets: Map<string, string | null>
}

export interface Contract {
  row: DocumentRow
  /** Null: its service hasn't published it yet. */
  catalog: Catalog | null
  /** The newest, as a pin is compared with. */
  newest: Schema | null
  types: Map<string, TypeDef>
  /** The calls that carry each type, whole or inside another, and which way. */
  carries: Map<string, Carry[]>
  programs: Program[]
  /** The readers whose CI hasn't said what they use. */
  silent: string[]
}

export type Way = "takes" | "answers"

export interface Carry {
  call: Call
  way: Way
}

export type Page = { contracts: Contract[] }

/* ---------------------------------------------------------------- types in words */

export interface Token {
  text: string
  /** The type it names. */
  type?: string
  /** The document that has it, where that is another one than the text's. */
  of?: string
}

/**
 * `{text: Player[]} | null` in pieces, each name of a type apart. A word in quotes names none, and
 * `billing/Invoice` is another document's type, handed on in this one.
 */
export function tokens(text: string, known: { has(name: string): boolean }): Token[] {
  const found: Token[] = []
  for (const [piece] of text.matchAll(/"(?:\\.|[^"\\])*"|[a-z][a-z0-9-]*\/[A-Z]\w*|[A-Za-z_]\w*|[^A-Za-z_"]+/g)) {
    const [, of, type] = piece.match(/^([a-z][a-z0-9-]*)\/([A-Z]\w*)$/) ?? []
    if (of) found.push({ text: piece, type, of })
    else if (known.has(piece)) found.push({ text: piece, type: piece })
    else if (found.length > 0 && !found[found.length - 1].type) found[found.length - 1].text += piece
    else found.push({ text: piece })
  }
  return found
}

/** The types of its own document that a text names. */
export function named(text: string | undefined, known: { has(name: string): boolean }): string[] {
  return text ? [...new Set(tokens(text, known).flatMap((token) => (token.of ? [] : token.type ?? [])))] : []
}

/** What a type is made of, one level down. */
export function inside(type: TypeDef, known: { has(name: string): boolean }): string[] {
  if (type.kind === "message") return [...new Set(type.fields.flatMap((field) => named(field.type, known)))]
  return type.kind === "choice" ? Object.values(type.cases) : []
}

/** Every type met from these, each with the one it was first met inside of. */
function meet(from: Iterable<string>, types: Map<string, TypeDef>): Map<string, string | null> {
  const met = new Map<string, string | null>([...from].filter((name) => types.has(name)).map((name) => [name, null]))
  for (const [name] of met) {     // a Map's loop also visits what is added during it
    for (const part of inside(types.get(name)!, types)) {
      if (types.has(part) && !met.has(part)) met.set(part, name)
    }
  }
  return met
}

const LIMITS: Record<string, (value: unknown) => string> = {
  minimum: (n) => `at least ${n}`,
  exclusiveMinimum: (n) => `more than ${n}`,
  maximum: (n) => `at most ${n}`,
  exclusiveMaximum: (n) => `less than ${n}`,
  multipleOf: (n) => `a multiple of ${n}`,
  minLength: (n) => `at least ${counted(n, "character")}`,
  maxLength: (n) => `at most ${counted(n, "character")}`,
  minItems: (n) => `at least ${counted(n, "item")}`,
  maxItems: (n) => `at most ${counted(n, "item")}`,
  minProperties: (n) => `at least ${counted(n, "key")}`,
  maxProperties: (n) => `at most ${counted(n, "key")}`,
  uniqueItems: () => "no repeats",
  keys: (keys) => `its keys: ${(keys as string[]).join(", ")}`,
  pattern: (pattern) => `matches ${pattern}`,
}

function counted(n: unknown, one: string): string {
  return `${n} ${one}${n === 1 ? "" : "s"}`
}

/** What a value has to be beyond its type: "at least 1, at most 50". */
export function limitsOf(limits: Record<string, unknown> | undefined): string {
  return Object.entries(limits ?? {}).flatMap(([key, value]) => LIMITS[key]?.(value) ?? []).join(", ")
}

/** What a type is, in two words: "9 fields", "an id". */
export function madeOf(type: TypeDef): string {
  if (type.kind === "message") return counted(type.fields.length, "field")
  if (type.kind === "words") return counted(Object.keys(type.words).length, "word")
  return type.kind === "id" ? "an id" : `one of ${Object.keys(type.cases).length}`
}

/** What a field may be instead of its type, in words. */
export function mayBe(field: Field): string {
  if (field.default !== undefined) return `left out: ${JSON.stringify(field.default)}`
  if (field.optional) return field.null ? "null, or left out" : "left out"
  return field.null ? "null" : ""
}

/** A call's name as its code has it: FastAPI makes one from the function's, the path and the method where none is given. */
export function callLabel(call: Call): string {
  const [method, path] = call.at?.split(" ") ?? []
  const made = path && `${path.replace(/\W/g, "_")}_${method.toLowerCase()}`
  return made && call.name.endsWith(made) && call.name.length > made.length ? call.name.slice(0, -made.length) : call.name
}

/** The first sentence of what is said of a thing: a row of a list has room for one. */
export function firstSentence(says: string | undefined): string {
  return says?.match(/^.*?[.!?](?=\s|$)/)?.[0] ?? says ?? ""
}

/* ---------------------------------------------------------------- what changed since a pin */

const WORDING = new Set(["description", "title", "x-enum-descriptions", "example", "examples", "summary"])

/** A schema's meaning as one text: no wording, and the same whatever order its keys are in. */
function meaning(schema: unknown, names = false): string {
  if (Array.isArray(schema)) return `[${schema.map((item) => meaning(item)).join()}]`
  if (schema === null || typeof schema !== "object") return JSON.stringify(schema) ?? ""
  return `{${Object.entries(schema)
    .filter(([key]) => names || !WORDING.has(key))      // among a message's fields, `title` is a field
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([key, value]) => `${key}:${meaning(value, key === "properties")}`)
    .join()}}`
}

/** A document's types and calls, each by its name in the catalog, with what it means. */
function parts(schema: Schema): Map<string, string> {
  const found = new Map(Object.entries(schema.components?.schemas ?? {}).map(([name, type]) => [name, meaning(type)]))
  for (const [name, item] of Object.entries(schema.webhooks ?? {})) found.set(name, meaning(item))
  for (const [path, methods] of Object.entries(schema.paths ?? {})) {
    for (const [method, call] of Object.entries(methods)) {
      const id = (call as { operationId?: string }).operationId
      if (id) found.set(id, `${method} ${path} ${meaning(call)}`)
    }
  }
  return found
}

/** What `newest` changed since `old`, of the types and calls that `counts` says are the contract's. */
export function driftOf(old: Schema, newest: Schema, counts: (name: string) => boolean): Drift {
  const [before, after] = [parts(old), parts(newest)]
  const { changed, added, gone } = compared(before, after)
  return { changed: changed.filter(counts), added: added.filter(counts), gone: gone.filter((name) => !FRAMEWORK.has(name)) }
}

function compared(before: Map<string, string>, after: Map<string, string>): Drift {
  const all = [...new Set([...before.keys(), ...after.keys()])].sort()
  return {
    changed: all.filter((name) => before.has(name) && after.has(name) && before.get(name) !== after.get(name)),
    added: all.filter((name) => !before.has(name)),
    gone: all.filter((name) => !after.has(name)),
  }
}

/** What changed inside one type since a program's pin: a message's fields, a set of words' words. Null: nothing did. */
export function driftIn(contract: Contract, program: Program, type: string): (Drift & { isNew: boolean }) | null {
  if (!program.drift || ![...program.drift.changed, ...program.drift.added].includes(type)) return null
  const pieces = (schema: Schema | null) => {
    const { properties = {}, enum: words = [], required = [] } = (schema?.components?.schemas?.[type] ?? {}) as { properties?: object; enum?: unknown[]; required?: string[] }
    return new Map([
      ...Object.entries(properties).map(([name, field]) => [name, `${meaning(field)} ${required.includes(name)}`] as const),
      ...words.map((word) => [String(word), ""] as const),
    ])
  }
  return { ...compared(pieces(program.old), pieces(contract.newest)), isNew: program.drift.added.includes(type) }
}

/** FastAPI's own answer to a bad body: in the document, and nobody's contract. */
const FRAMEWORK = new Set(["HTTPValidationError", "ValidationError"])

export function driftSize(drift: Drift): number {
  return drift.changed.length + drift.added.length + drift.gone.length
}

/** The changes since a program's pin that it would meet: of what it uses, or new inside of that. */
export function driftMet(program: Program): string[] {
  if (!program.drift) return []
  const { changed, added, gone } = program.drift
  const met = (name: string) => program.meets.has(name) || program.calls.has(name)
  return [...changed.filter(met), ...gone.filter((name) => program.named.has(name)), ...added.filter((name) => program.meets.has(name))]
}

/* ---------------------------------------------------------------- the model */

/** The types in a call's query. */
function asks(call: Call, types: Map<string, TypeDef>): string[] {
  return (call.query ?? []).flatMap((field) => named(field.type, types))
}

function carriesOf(catalog: Catalog, types: Map<string, TypeDef>): Map<string, Carry[]> {
  const found = new Map<string, Carry[]>()
  for (const call of catalog.calls) {
    for (const way of ["takes", "answers"] as const) {
      const from = [...named(call[way], types), ...(way === "takes" ? asks(call, types) : [])]
      for (const name of meet(from, types).keys()) {
        const all = found.get(name) ?? []
        found.set(name, [...all, { call, way }])
      }
    }
  }
  return found
}

function programOf(
  reads: Uses["programs"][number]["reads"][number],
  who: { name: string; reader: string },
  contract: Omit<Contract, "programs" | "silent">,
  old: Schema | null,
): Program {
  const { catalog, types, newest } = contract
  const names = new Set(reads.names)
  const own = reads.pinned === null
  const ends = (call: Call) => [...named(call.takes, types), ...named(call.answers, types)]
  /** An answer is an envelope (`status`, `message`, `data`), and the code may name only what is in it. */
  const data = (call: Call) =>
    named(call.answers, types).flatMap((name) => {
      const type = types.get(name)!
      return type.kind === "message" ? named(type.fields.find((field) => field.name === "data")?.type, types) : []
    })
  // A page's own file is of an API that only it calls, so to name what a call takes or answers is to make it.
  const calls = (catalog?.calls ?? []).filter(
    (call) => names.has(call.name) || (call.at !== undefined && names.has(call.at)) || (own && [...ends(call), ...data(call)].some((name) => names.has(name))),
  )
  const drift = old && newest ? driftOf(old, newest, (name) => types.has(name) || !!catalog?.calls.some((call) => call.name === name)) : null
  return {
    ...who,
    pinned: reads.pinned,
    old,
    drift,
    named: names,
    calls: new Set(calls.map((call) => call.name)),
    meets: meet([...names, ...calls.flatMap((call) => [...ends(call), ...asks(call, types)])], types),
  }
}

export function buildPage(registry: Registry): Page {
  return {
    contracts: registry.documents.map((row) => {
      const catalog = registry.catalogs[row.name] ?? null
      const types = new Map(catalog?.types.map((type) => [type.name, type]))
      const schemas = registry.schemas[row.name] ?? {}
      const contract = { row, catalog, types, newest: schemas.newest ?? null, carries: catalog ? carriesOf(catalog, types) : new Map<string, Carry[]>() }
      const readers = Object.keys(row.readers)
      return {
        ...contract,
        silent: readers.filter((reader) => !registry.uses[reader]),
        programs: readers.flatMap((reader) =>
          (registry.uses[reader]?.programs ?? []).flatMap((program) =>
            program.reads
              .filter((reads) => reads.document === row.name)
              .map((reads) => programOf(reads, { name: program.name, reader }, contract, (reads.pinned && schemas[reads.pinned]) || null)),
          ),
        ),
      }
    }),
  }
}

/* ---------------------------------------------------------------- one message */

/** Someone at one end of a message. `program` is null for the service whose contract it is. */
export interface Party {
  name: string
  program: Program | null
  calls: Call[]
}

/** Who sends a message and who reads it, by the calls that carry it. */
export function ends(contract: Contract, type: string): { sends: Party[]; reads: Party[] } {
  const carries = contract.carries.get(type) ?? []
  const [sends, reads]: [Party[], Party[]] = [[], []]
  const put = (side: Party[], name: string, program: Program | null, call: Call | null) => {
    let party = side.find((p) => p.name === name)
    if (!party) side.push((party = { name, program, calls: [] }))
    if (call && !party.calls.includes(call)) party.calls.push(call)
  }
  for (const { call, way } of carries) put(ownerSends(call, way) ? sends : reads, contract.row.service, null, call)
  for (const program of contract.programs) {
    if (!program.meets.has(type)) continue
    const own = carries.filter(({ call }) => program.calls.has(call.name))
    for (const { call, way } of own.length > 0 ? own : passedOn(contract, program, carries)) {
      put(ownerSends(call, way) ? reads : sends, program.name, program, own.length > 0 ? call : null)
    }
  }
  return { sends, reads }
}

/** For a program that makes none of the calls that carry a message, and has it from another one: the calls that carry what its code names. */
function passedOn({ carries, types }: Contract, program: Program, all: Carry[]): Carry[] {
  const messages = [...program.named].filter((name) => types.get(name)?.kind === "message")
  const some = all.filter(({ call, way }) => messages.some((name) => carries.get(name)?.some((carry) => carry.call === call && carry.way === way)))
  return some.length > 0 ? some : all
}

/** Which way a message goes between the service whose contract it is and everyone else: `backend → flows`. */
export interface Between {
  owner: string
  /** By the way it goes, seen from the owner. Nobody known at the other end: one way, and no names. */
  others: Array<{ way: "→" | "←" | "⇄"; names: string[] }>
}

export function between(contract: Contract, type: string): Between {
  const { sends, reads } = ends(contract, type)
  const owner = contract.row.service
  const [from, to] = [sends, reads].map((side) => side.map((party) => party.name))
  const others = [...new Set([...to, ...from])].filter((name) => name !== owner)
  const arrow = (out: boolean, back: boolean) => (out && back ? "⇄" : back ? "←" : "→")
  if (others.length === 0) return { owner, others: [{ way: arrow(from.includes(owner), to.includes(owner)), names: [] }] }
  const by = (["→", "⇄", "←"] as const).map((way) => ({ way, names: others.filter((name) => arrow(to.includes(name), from.includes(name)) === way) }))
  return { owner, others: by.filter(({ names }) => names.length > 0) }
}

/** The service whose contract it is answers a route and sends a command. */
function ownerSends(call: Call, way: Way): boolean {
  return (call.kind === "route") === (way === "answers")
}

/** The programs that make a call, or handle the command. */
export function callers(contract: Contract, call: Call): Program[] {
  return contract.programs.filter((program) => program.calls.has(call.name))
}

/** The types that hold this one, one level up. */
export function holders(contract: Contract, type: string): string[] {
  return [...contract.types.values()].filter((other) => inside(other, contract.types).includes(type)).map((other) => other.name)
}

/** What is marked as going away: types' fields and calls. */
export function deprecations(contract: Contract): Array<{ label: string; to: string }> {
  const doc = contract.row.name
  return [
    ...(contract.catalog?.calls ?? []).filter((call) => call.deprecated).map((call) => ({ label: callLabel(call), to: callPath(doc, call.name) })),
    ...[...contract.types.values()].flatMap((type) =>
      (type.kind === "message" ? type.fields : []).filter((field) => field.deprecated).map((field) => ({ label: `${type.name}.${field.name}`, to: typePath(doc, type.name) })),
    ),
  ]
}

/* ---------------------------------------------------------------- the list */

export interface Hits {
  contract: Contract
  calls: Call[]
  types: TypeDef[]
}

/** Stands for a program's name in a search: what no program that reads the contract is known to use. */
export const NOBODY = "nobody"

/** Whether a program, or nobody, has to do with a type or a call. The service whose contract it is has all of it. */
function concerns(contract: Contract, who: string | null): { type: (name: string) => boolean; call: (name: string) => boolean } {
  const { row, programs, silent } = contract
  if (!who || who === row.service) return { type: () => true, call: () => true }
  if (who === NOBODY) {
    const told = contract.catalog !== null && silent.length === 0      // a reader that hasn't reported may use any of it
    return {
      type: (name) => told && !programs.some((program) => program.meets.has(name)),
      call: (name) => told && !programs.some((program) => program.calls.has(name)),
    }
  }
  const own = programs.filter((program) => program.name === who)
  return { type: (name) => own.some((program) => program.meets.has(name)), call: (name) => own.some((program) => program.calls.has(name)) }
}

/** What a document has for a search and for one program (or NOBODY): its calls, and its types. All of the words have to be there. */
export function search(contract: Contract, q: string, who: string | null = null): Hits {
  const words = q.toLowerCase().split(/\s+/).filter(Boolean)
  const has = (...texts: Array<string | undefined>) => {
    const text = texts.join(" ").toLowerCase()
    return words.every((word) => text.includes(word))
  }
  const of = concerns(contract, who)
  const types = [...contract.types.values()].filter(
    (type) =>
      of.type(type.name) &&
      has(type.name, type.says, ...(type.kind === "message" ? type.fields.map((field) => field.name) : type.kind === "words" ? Object.keys(type.words) : [])),
  )
  const calls = (contract.catalog?.calls ?? []).filter((call) => of.call(call.name) && has(call.name, call.at, call.says, call.takes, call.answers))
  return { contract, calls, types: words.length > 0 ? nameFirst(types, words) : types }
}

/** The ones whose name has the words, before those that only hold them. */
function nameFirst(types: TypeDef[], words: string[]): TypeDef[] {
  const rank = (type: TypeDef) => (words.every((word) => type.name.toLowerCase().includes(word)) ? 0 : 1)
  return [...types].sort((a, b) => rank(a) - rank(b))
}

export const typePath = (document: string, type: string) => `/messages/${document}/${encodeURIComponent(type)}`
export const callPath = (document: string, call: string) => `/messages/${document}/calls/${call}`

/** "3 changes behind", "current", "its own file". */
export function pinLabel(program: Program): string {
  if (program.pinned === null) return "its own file"
  if (!program.drift) return "can't tell how far behind"
  const size = driftSize(program.drift)
  return size === 0 ? "current" : `${counted(size, "change")} behind`
}
