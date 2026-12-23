import { Link, useParams } from "react-router"

import { Block, Head, Lost, Notice, Page, Sep, SheetSkeleton, Tag } from "@/components/blocks"
import { KeptChip, Pin, Said, Shape } from "@/components/messageParts"
import { usePageContext } from "@/components/shell/pageContext"
import { useRegistry } from "@/hooks/useRegistry"
import { callLabel, callPath, driftIn, ends, holders, madeOf, typePath, type Contract, type Party } from "@/lib/messages"
import { REPO } from "@/lib/registry"
import s from "@/components/sheet.module.css"
import m from "@/components/messages.module.css"

/** One message: what it is made of, who sends it, who reads it, and what a pin has missed of it. */
export function Message() {
  const { document = "", name = "" } = useParams()
  const { page, error } = useRegistry()
  const contract = page?.contracts.find((c) => c.row.name === document)
  const type = contract?.types.get(name)
  usePageContext(page && !type ? "Not found" : name)
  const back = { to: `/messages?doc=${encodeURIComponent(document)}`, label: "Messages" }

  if (page && (!contract || !type)) {
    return <Lost title={`No message called ${name} in ${document}`} back={{ to: contract ? back.to : "/messages", label: "Back to messages" }} />
  }
  if (!contract || !type) {
    return (
      <Page>
        <Head back={back} title={name} />
        {error ? <Notice>Could not read the registry: {error.message}</Notice> : <SheetSkeleton label="Reading the registry" tiles={false} />}
      </Page>
    )
  }

  const { sends, reads } = ends(contract, name)
  const inside = holders(contract, name)
  const { row } = contract
  return (
    <Page>
      <Head
        back={back}
        title={name}
        chips={<KeptChip row={row} />}
        meta={
          <>
            <Link to={back.to} className={s.textLink}>
              {row.name}
            </Link>
            {row.service !== row.name && (
              <>
                <Sep />
                <span>{row.service}'s contract</span>
              </>
            )}
            <Sep />
            <span>{madeOf(type)}</span>
            <Sep />
            <a href={`${REPO}/blob/${row.branch}/schemas/${row.name}.json`} target="_blank" rel="noreferrer" className={s.textLink}>
              its schema on GitHub
            </a>
          </>
        }
        sub={<Said>{type.says}</Said>}
      />

      <div className={s.two}>
        <Side title="Sent by" side={sends} contract={contract} type={name} />
        <Side title="Read by" side={reads} contract={contract} type={name} />
      </div>

      <Shape contract={contract} type={type} />

      {inside.length > 0 && (
        <Block title="Inside of" count={inside.length}>
          <ul className={m.words}>
            {inside.map((other) => (
              <li key={other}>
                <Link to={typePath(row.name, other)} className={`${s.textLink} ${s.mono}`}>
                  {other}
                </Link>
              </li>
            ))}
          </ul>
        </Block>
      )}
    </Page>
  )
}

/** Calls named before the rest are folded. */
const FEW = 6

function Side({ title, side, contract, type }: { title: string; side: Party[]; contract: Contract; type: string }) {
  return (
    <Block title={title}>
      {side.length === 0 && contract.silent.length === 0 && <p className={s.empty}>Nobody whose code is known.</p>}
      <ul className={m.parties}>
        {side.map((party) => (
          <PartyItem key={party.name} party={party} contract={contract} type={type} />
        ))}
        {contract.silent.map((reader) => (
          <li key={reader} className={s.muted}>
            {reader} hasn't reported which ones it uses yet
          </li>
        ))}
      </ul>
    </Block>
  )
}

function PartyItem({ party, contract, type }: { party: Party; contract: Contract; type: string }) {
  const { name, program, calls } = party
  const within = program?.meets.get(type)
  const missed = program && driftIn(contract, program, type)
  return (
    <li>
      <span className={m.party}>
        <strong>{name}</strong>
        {program ? <Pin contract={contract} program={program} /> : <Tag>its own contract</Tag>}
      </span>
      {missed && (
        <span className={`${m.fact} ${s.warn}`}>
          {missed.isNew ? "New since that commit" : `Changed since that commit: ${changes(missed)}`}
        </span>
      )}
      {within && (
        <span className={m.fact}>
          Met inside{" "}
          <Link to={typePath(contract.row.name, within)} className={`${s.textLink} ${s.mono}`}>
            {within}
          </Link>
        </span>
      )}
      {calls.length > 0 && (
        <span className={m.fact}>
          In{" "}
          {calls.slice(0, FEW).map((call, i) => (
            <span key={call.name}>
              {i > 0 && ", "}
              <Link to={callPath(contract.row.name, call.name)} className={`${s.textLink} ${s.mono}`}>
                {callLabel(call)}
              </Link>
            </span>
          ))}
          {calls.length > FEW && ` and ${calls.length - FEW} more`}
        </span>
      )}
      {program && calls.length === 0 && <span className={m.fact}>None of the calls its code names carries it</span>}
    </li>
  )
}

/** "plays_due is new, sheet changed": what a pin has missed of one message. */
function changes({ added, changed, gone }: { added: string[]; changed: string[]; gone: string[] }): string {
  const all = [...added.map((name) => `${name} is new`), ...changed.map((name) => `${name} changed`), ...gone.map((name) => `${name} is gone`)]
  return all.length > 0 ? all.join(", ") : "its rules"
}
