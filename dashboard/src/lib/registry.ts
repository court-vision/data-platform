/**
 * The type registry, read as it is on GitHub: github.com/court-vision/typestry, which is public. Its
 * `catalog/` is written for this page (gen/catalog.py there), so a contract is here minutes after it is
 * merged and nothing of it is kept in this repo. Never through `apiFetch`, which
 * takes a refusal for the end of the sign-in here.
 */

/** A row of the registry's table of documents (`catalog/index.json`). */
export interface DocumentRow {
  name: string
  /** Whose it is. */
  service: string
  /** The repos that read it, and what each is written in. */
  readers: Record<string, string>
  /** In a journal or passed on, against asked and answered at once. */
  kept: boolean
  why: string
  /** The registry's branch that has its newest. */
  branch: string
}

export interface Field {
  name: string
  /** In no language's words: `text`, `int`, `Player[]`, `{text: Player} | null`. A capitalised name is a type of the document's, and `billing/Invoice` is another's. */
  type: string
  says?: string
  /** It may be left out. */
  optional?: true
  null?: true
  deprecated?: true
  /** What it reads as when left out, where that isn't null or its type's empty value. */
  default?: string | number | boolean
  limits?: Record<string, unknown>
}

export type TypeDef = { name: string; says?: string } & (
  | { kind: "message"; fields: Field[] }
  | { kind: "id"; type: string; limits?: Record<string, unknown> }
  | { kind: "words"; words: Record<string, string> }
  | { kind: "choice"; by: string; cases: Record<string, string> }
)

/** A route a service answers, or a command it sends through Restate. */
export interface Call {
  name: string
  kind: "route" | "command"
  /** A route's method and path. */
  at?: string
  says?: string
  deprecated?: true
  /** What may follow a route's ?. */
  query?: Field[]
  takes?: string
  answers?: string
}

/** `catalog/<document>.json` */
export interface Catalog {
  document: string
  title: string
  says: string
  calls: Call[]
  types: TypeDef[]
}

/** `uses/<reader>.json`: what a reader's CI found in its code (gen/uses.py there). */
export interface Uses {
  reader: string
  programs: Array<{
    name: string
    /** `names`: the types and calls its code names. `pinned`: null when it keeps a file of its own. */
    reads: Array<{ document: string; pinned: string | null; names: string[] }>
  }>
}

/** The parts of an OpenAPI document that a pin is compared by. */
export interface Schema {
  paths?: Record<string, Record<string, unknown>>
  webhooks?: Record<string, Record<string, unknown>>
  components?: { schemas?: Record<string, unknown> }
}

export interface Registry {
  documents: DocumentRow[]
  /** By document. Null: its branch isn't there yet. */
  catalogs: Record<string, Catalog | null>
  /** By reader. Null: its CI hasn't reported. */
  uses: Record<string, Uses | null>
  /** The schema a pin has and the newest, by document, then by commit (`newest` for the last). */
  schemas: Record<string, Record<string, Schema | null>>
}

const RAW = "https://raw.githubusercontent.com/court-vision/typestry"
export const REPO = "https://github.com/court-vision/typestry"

/** A file of the registry's, or null when there is none. */
async function file<T>(ref: string, path: string, cache: RequestCache): Promise<T | null> {
  const res = await fetch(`${RAW}/${ref}/${path}`, { cache })
  if (res.status === 404) return null
  if (!res.ok) throw new Error(`GitHub answered ${res.status} for ${path}`)
  return (await res.json()) as T
}

/** The newest on a branch, asked again each time (GitHub's own copy is up to 5 minutes old). */
const newest = <T>(branch: string, path: string) => file<T>(`refs/heads/${branch}`, path, "no-cache")

/** What a commit has never changes. */
const asOf = <T>(commit: string, path: string) => file<T>(commit, path, "force-cache")

async function byKey<T>(keys: Iterable<string>, load: (key: string) => Promise<T>): Promise<Record<string, T>> {
  return Object.fromEntries(await Promise.all([...new Set(keys)].map(async (key) => [key, await load(key)] as const)))
}

/** The whole registry: the table, then what the table says there is, then the commits its readers pin. */
export async function loadRegistry(): Promise<Registry> {
  const table = await newest<{ documents: DocumentRow[] }>("main", "catalog/index.json")
  if (!table) throw new Error("The registry has no catalog")
  const { documents } = table
  const row = (name: string) => documents.find((d) => d.name === name)!

  const [catalogs, uses] = await Promise.all([
    byKey(documents.map((d) => d.name), (name) => newest<Catalog>(row(name).branch, `catalog/${name}.json`)),
    byKey(documents.flatMap((d) => Object.keys(d.readers)), (reader) => newest<Uses>(`uses/${reader}`, `uses/${reader}.json`)),
  ])

  const pins: Record<string, Set<string>> = {}
  for (const found of Object.values(uses)) {
    for (const reads of found?.programs.flatMap((program) => program.reads) ?? []) {
      if (reads.pinned) (pins[reads.document] ??= new Set()).add(reads.pinned)
    }
  }
  const schemas = await byKey(Object.keys(pins).filter((name) => documents.some((d) => d.name === name)), async (name) => ({
    newest: await newest<Schema>(row(name).branch, `schemas/${name}.json`),
    ...(await byKey(pins[name], (commit) => asOf<Schema>(commit, `schemas/${name}.json`))),
  }))
  return { documents, catalogs, uses, schemas }
}
