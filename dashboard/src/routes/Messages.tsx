import { X } from "lucide-react"
import { Fragment, type ReactNode } from "react"
import { Link, useNavigate, useSearchParams } from "react-router"

import { Block, Choice, Head, Notice, Page, SearchBox, Sep, SheetSkeleton, Tag, Tiles, type TileSpec } from "@/components/blocks"
import { MessageFlow } from "@/components/MessageFlow"
import { DeprecatedChip, KeptChip, Pin, Said, TypeText } from "@/components/messageParts"
import { usePageContext } from "@/components/shell/pageContext"
import { useNow } from "@/hooks/useNow"
import { useRegistry } from "@/hooks/useRegistry"
import {
  between,
  callers,
  callLabel,
  callPath,
  deprecations,
  driftMet,
  driftSize,
  firstSentence,
  madeOf,
  NOBODY,
  search,
  typePath,
  type Contract,
  type Hits,
  type Page as Registry,
} from "@/lib/messages"
import { REPO, type Call, type TypeDef } from "@/lib/registry"
import { relativeTime } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "@/components/sheet.module.css"
import m from "@/components/messages.module.css"

const VIEWS = [
  { key: "messages", label: "Messages" },
  { key: "calls", label: "Calls" },
] as const
type View = (typeof VIEWS)[number]["key"]

/** Of each contract, while more than one is listed. */
const FEW = 8
/** Of each contract that a search finds something in. */
const FOUND = 40

/**
 * Every message that crosses a service, read from the type registry. What is on screen is in the URL: one contract
 * (`doc`), one program's end of things (`who`), messages or calls (`view`) and the search (`q`).
 */
export function Messages() {
  usePageContext("Messages")
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const { page, error, isFetching, dataUpdatedAt } = useRegistry()

  const doc = page?.contracts.find((c) => c.row.name === params.get("doc"))?.row.name ?? null
  const who = params.get("who")
  const view: View = params.get("view") === "calls" ? "calls" : "messages"
  const q = params.get("q") ?? ""

  /** This page with some of what is on screen changed; what is unset is left out of the URL. */
  const link: LinkTo = (change) => changed(new URLSearchParams(params), change)
  /**
   * The same, now. From the address bar and not from this render: the router draws a change when it has time, so a
   * search typed right after a click would put back what the click took away.
   */
  const go = (change: Change) => navigate(changed(new URLSearchParams(window.location.search), change), { replace: true, preventScrollReset: true })

  return (
    <Page>
      <Head
        title="Messages"
        sub="Every message that crosses a service: who sends it, who reads it, and whether a reader is behind. Read as you open the page from the contracts the services publish, and from what each reader's CI finds in its code, so nobody keeps this list."
        actions={
          <>
            <a href={REPO} target="_blank" rel="noreferrer" className={`${dk.btn} ${dk.btnSmall}`}>
              typestry on GitHub
            </a>
            {dataUpdatedAt > 0 && <ReadAt at={dataUpdatedAt} fetching={isFetching} />}
          </>
        }
      />

      {error && (
        <Notice>
          Could not read the registry: {error.message}
          {page && " Showing what was read before."}
        </Notice>
      )}

      {!page ? (
        error ? null : <SheetSkeleton label="Reading the registry" rows={10} />
      ) : (
        <>
          <Tiles tiles={tilesOf(page)} />
          <Block title="Who talks to whom" label="Who talks to whom">
            <MessageFlow page={page} doc={doc} who={who} link={link} />
          </Block>
          <Contracts page={page} doc={doc} link={link} />
          <Listing page={page} doc={doc} who={who} view={view} q={q} link={link} go={go} />
        </>
      )}
    </Page>
  )
}

/** On its own, so that its clock redraws one line and not the lists. */
function ReadAt({ at, fetching }: { at: number; fetching: boolean }) {
  const now = useNow(10_000)
  return <p className={s.refresh}>{fetching ? "reading…" : `read ${relativeTime(new Date(at).toISOString(), now)}`}</p>
}

interface Change {
  doc?: string | null
  who?: string | null
  view?: View
  q?: string
}
type LinkTo = (change: Change) => string

function changed(params: URLSearchParams, change: Change): string {
  for (const [key, value] of Object.entries(change)) {
    if (value && !(key === "view" && value === VIEWS[0].key)) params.set(key, value)
    else params.delete(key)
  }
  return params.size > 0 ? `/messages?${params}` : "/messages"
}

function plural(n: number, one: string): string {
  return `${n.toLocaleString("en-US")} ${one}${n === 1 ? "" : "s"}`
}

function tilesOf({ contracts }: Registry): TileSpec[] {
  const programs = contracts.flatMap((c) => c.programs)
  const readers = new Set(programs.map((p) => p.name))
  const silent = [...new Set(contracts.flatMap((c) => c.silent))]
  const behind = programs.filter((p) => p.drift && driftSize(p.drift) > 0)
  const met = behind.filter((p) => driftMet(p).length > 0)
  const calls = contracts.flatMap((c) => c.catalog?.calls ?? [])
  const published = contracts.filter((c) => c.catalog).length
  const commands = calls.filter((call) => call.kind === "command").length
  return [
    { label: "Messages", value: contracts.reduce((sum, c) => sum + c.types.size, 0).toLocaleString("en-US"), note: `in ${published < contracts.length ? `${published} of ` : ""}${plural(contracts.length, "contract")}` },
    { label: "Calls", value: calls.length.toLocaleString("en-US"), note: `${plural(calls.length - commands, "route")}, ${plural(commands, "command")}` },
    {
      label: "Readers",
      value: readers.size,
      note: silent.length > 0 ? `no word yet from ${silent.join(", ")}` : "all have reported",
    },
    {
      label: "Behind",
      value: behind.length,
      tone: met.length > 0 ? "warn" : behind.length > 0 ? undefined : "up",
      note: behind.length === 0 ? (silent.length > 0 ? "of the ones that reported" : "every pin has the newest") : met.length > 0 ? `${met.length} in what ${met.length === 1 ? "it uses" : "they use"}` : "in nothing they use",
    },
  ]
}

/* ---------------------------------------------------------------- the contracts */

function Contracts({ page, doc, link }: { page: Registry; doc: string | null; link: LinkTo }) {
  return (
    <Block title="Contracts" count={page.contracts.length}>
      <div className={s.bleed}>
        <table className={`${s.table} ${m.contracts}`}>
          <thead>
            <tr>
              <th scope="col">Contract</th>
              <th scope="col" className={s.num}>
                Calls
              </th>
              <th scope="col" className={s.num}>
                Messages
              </th>
              <th scope="col" className={s.num} title="Messages that no reader's code is known to use">
                No known use
              </th>
              <th scope="col">Read by</th>
            </tr>
          </thead>
          <tbody>
            {page.contracts.map((contract) => (
              <ContractRow key={contract.row.name} contract={contract} open={doc === contract.row.name} link={link} />
            ))}
          </tbody>
        </table>
      </div>
    </Block>
  )
}

function ContractRow({ contract, open, link }: { contract: Contract; open: boolean; link: LinkTo }) {
  const { row, catalog, types, programs, silent } = contract
  const unused = search(contract, "", NOBODY).types.length
  const going = deprecations(contract)
  return (
    <tr data-open={open || undefined}>
      <th scope="row" className={s.top}>
        <span className={s.chips}>
          <Link to={link({ doc: open ? null : row.name, who: null })} className={s.nameLink} aria-current={open || undefined} preventScrollReset>
            {row.name}
          </Link>
          <KeptChip row={row} />
        </span>
        <span className={m.why}>{row.why}</span>
        {going.length > 0 && (
          <span className={m.why}>
            Going away:{" "}
            {going.map(({ label, to }, i) => (
              <span key={label}>
                {i > 0 && ", "}
                <Link to={to} className={`${s.textLink} ${s.mono}`}>
                  {label}
                </Link>
              </span>
            ))}
          </span>
        )}
      </th>
      {catalog ? (
        <>
          <td className={`${s.num} ${s.top}`} data-label="calls">
            {catalog.calls.length}
          </td>
          <td className={`${s.num} ${s.top}`} data-label="messages">
            {types.size}
          </td>
          <td className={`${s.num} ${s.top}`} data-label="no known use">
            {silent.length > 0 ? (
              <span className={s.muted} title="Known once every reader has reported">
                ?
              </span>
            ) : unused > 0 ? (
              <Link to={link({ doc: row.name, who: NOBODY })} className={s.textLink} preventScrollReset>
                {unused}
              </Link>
            ) : (
              0
            )}
          </td>
        </>
      ) : (
        <td colSpan={3} className={`${s.top} ${s.muted}`}>
          {row.service} hasn't published it yet
        </td>
      )}
      <td className={s.top}>
        <ul className={m.readers}>
          {programs.map((program) => (
            <li key={program.name}>
              <Link to={link({ doc: row.name, who: program.name })} className={s.nameLink} preventScrollReset>
                {program.name}
              </Link>
              <Pin contract={contract} program={program} />
            </li>
          ))}
          {silent.map((reader) => (
            <li key={reader} className={s.muted}>
              {reader} ({LANGUAGES[row.readers[reader]] ?? row.readers[reader]}) hasn't reported which ones yet
            </li>
          ))}
        </ul>
      </td>
    </tr>
  )
}

const LANGUAGES: Record<string, string> = { go: "Go", python: "Python", rust: "Rust", typescript: "TypeScript" }

/* ---------------------------------------------------------------- the list */

function Listing({ page, doc, who, view, q, link, go }: { page: Registry; doc: string | null; who: string | null; view: View; q: string; link: LinkTo; go: (change: Change) => void }) {
  const chosen = page.contracts.filter((c) => !doc || c.row.name === doc)
  const hits = chosen.map((contract) => search(contract, q, who)).filter((hit) => hit.contract.catalog)
  const sizeOf = (hit: Hits) => (view === "calls" ? hit.calls : hit.types).length
  const some = hits.filter((hit) => sizeOf(hit) > 0)
  const total = hits.reduce((sum, hit) => sum + sizeOf(hit), 0)
  const other = hits.reduce((sum, hit) => sum + (view === "calls" ? hit.types : hit.calls).length, 0)
  /** A program with nothing to do with a contract isn't carried over to it. */
  const stays = (name: string) =>
    who === NOBODY || page.contracts.some((c) => (!name || c.row.name === name) && (c.row.service === who || c.programs.some((program) => program.name === who)))
  const most = some.length === 1 ? Infinity : q ? FOUND : FEW
  return (
    <Block
      title={view}
      count={total.toLocaleString("en-US")}
      right={<SearchBox label="Search the contracts" placeholder="A name, a field, a route" value={q} onChange={(value) => go({ q: value })} />}
    >
      <div className={m.controls}>
        <Choice label="Show" options={VIEWS} value={view} onChange={(value) => go({ view: value })} />
        <Choice
          label="Contract"
          options={[{ key: "", label: "All" }, ...page.contracts.map((c) => ({ key: c.row.name, label: c.row.name }))]}
          value={doc ?? ""}
          onChange={(value) => go({ doc: value || null, who: stays(value) ? who : null })}
        />
        {who && (
          <Link to={link({ who: null })} className={m.only} title="Show everyone's" preventScrollReset>
            {who === NOBODY ? "no known use" : `only ${who}'s`}
            <X size={11} aria-hidden />
          </Link>
        )}
      </div>
      {total === 0 ? (
        <p className={s.empty}>
          {doc && chosen[0] && !chosen[0].catalog
            ? `${chosen[0].row.service} hasn't published this contract yet.`
            : "Nothing here matches."}{" "}
          {other > 0 && (
            <Link to={link({ view: view === "calls" ? "messages" : "calls" })} className={s.textLink} preventScrollReset>
              {plural(other, view === "calls" ? "message" : "call")} {other === 1 ? "does" : "do"}
            </Link>
          )}
        </p>
      ) : (
        <div className={s.bleed}>
          <table className={`${s.table} ${m.list}`}>
            <thead>
              {view === "calls" ? (
                <tr>
                  <th scope="col">Call</th>
                  <th scope="col">Takes</th>
                  <th scope="col">Answers</th>
                  <th scope="col">Used by</th>
                </tr>
              ) : (
                <tr>
                  <th scope="col">Message</th>
                  <th scope="col">Made of</th>
                  <th scope="col">Between</th>
                </tr>
              )}
            </thead>
            {some.map((hit) => {
              const { name } = hit.contract.row
              const size = sizeOf(hit)
              return (
                <tbody key={name}>
                  {some.length > 1 && (
                    <tr className={m.group}>
                      <th scope="rowgroup" colSpan={view === "calls" ? 4 : 3}>
                        {name}
                        <span className={s.muted}> {size}</span>
                      </th>
                    </tr>
                  )}
                  {view === "calls"
                    ? hit.calls.slice(0, most).map((call) => <CallRow key={call.name} contract={hit.contract} call={call} />)
                    : hit.types.slice(0, most).map((type) => <TypeRow key={type.name} contract={hit.contract} type={type} />)}
                  {size > most && (
                    <tr>
                      <td colSpan={view === "calls" ? 4 : 3}>
                        <Link to={link({ doc: name })} className={s.textLink} preventScrollReset>
                          All {size} of {name}
                        </Link>
                      </td>
                    </tr>
                  )}
                </tbody>
              )
            })}
          </table>
        </div>
      )}
    </Block>
  )
}

function CallRow({ contract, call }: { contract: Contract; call: Call }) {
  return (
    <tr>
      <th scope="row" className={s.top}>
        <span className={s.chips}>
          <Link to={callPath(contract.row.name, call.name)} className={s.nameLink}>
            {callLabel(call)}
          </Link>
          {call.kind === "command" && <Tag title="Sent through Restate, which journals it">command</Tag>}
          {call.deprecated && <DeprecatedChip />}
        </span>
        {call.at && <span className={s.under}>{call.at}</span>}
        <Line says={call.says} />
      </th>
      <td className={s.top} data-label="takes">
        <TypeText contract={contract} text={call.takes} />
      </td>
      <td className={s.top} data-label="answers">
        <TypeText contract={contract} text={call.answers} />
      </td>
      <td className={s.top} data-label="used by">
        <Names names={callers(contract, call).map((p) => p.name)} contract={contract} />
      </td>
    </tr>
  )
}

function TypeRow({ contract, type }: { contract: Contract; type: TypeDef }) {
  return (
    <tr>
      <th scope="row" className={s.top}>
        <Link to={typePath(contract.row.name, type.name)} className={s.nameLink}>
          {type.name}
        </Link>
        <Line says={type.says} />
      </th>
      <td className={`${s.top} ${s.nowrap} ${m.madeOf}`}>{madeOf(type)}</td>
      <td className={s.top}>
        <Way contract={contract} type={type.name} />
      </td>
    </tr>
  )
}

const SPOKEN = { "→": "to", "←": "from", "⇄": "to and from" }

/** `data-platform → clock · live-wire`, and read aloud as that. */
function Way({ contract, type }: { contract: Contract; type: string }) {
  const { owner, others } = between(contract, type)
  return (
    <>
      {owner}
      {others.map(({ way, names }) => (
        <Fragment key={way}>
          <span className={m.way} role="img" aria-label={SPOKEN[way]}>
            {way}
          </span>
          <Names names={names} contract={contract} />
        </Fragment>
      ))}
    </>
  )
}

function Line({ says }: { says: string | undefined }): ReactNode {
  return says ? (
    <span className={m.line1}>
      <Said>{firstSentence(says)}</Said>
    </span>
  ) : null
}

/** Who is at one end. Nobody known: said as that, or as not yet known when a reader hasn't reported. */
function Names({ names, contract }: { names: string[]; contract: Contract }) {
  if (names.length === 0) return <span className={s.muted}>{contract.silent.length > 0 ? "not known yet" : "nobody known"}</span>
  return names.map((name, i) => (
    <Fragment key={name}>
      {i > 0 && (
        <>
          {" "}
          <Sep />{" "}
        </>
      )}
      <span className={s.nowrap}>{name}</span>
    </Fragment>
  ))
}
