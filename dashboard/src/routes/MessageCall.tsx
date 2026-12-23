import { Link, useParams } from "react-router"

import { Block, Head, Lost, Notice, Page, Sep, SheetSkeleton, Tag } from "@/components/blocks"
import { DeprecatedChip, Fields, KeptChip, Pin, Said, Shape, TypeText } from "@/components/messageParts"
import { usePageContext } from "@/components/shell/pageContext"
import { useRegistry } from "@/hooks/useRegistry"
import { callers, callLabel, named, type Contract } from "@/lib/messages"
import s from "@/components/sheet.module.css"
import m from "@/components/messages.module.css"

/** One call: a route a service answers or a command it sends, with what it takes and answers written out. */
export function MessageCall() {
  // The rest of the path: a command's name has a / of its own (Pickup/schedule)
  const { document = "", "*": name = "" } = useParams()
  const { page, error } = useRegistry()
  const contract = page?.contracts.find((c) => c.row.name === document)
  const call = contract?.catalog?.calls.find((c) => c.name === name)
  usePageContext(call ? callLabel(call) : page ? "Not found" : name)
  const back = { to: `/messages?doc=${encodeURIComponent(document)}&view=calls`, label: "Messages" }

  if (page && (!contract || !call)) {
    return <Lost title={`No call named ${name} in ${document}`} back={{ to: contract ? back.to : "/messages", label: "Back to messages" }} />
  }
  if (!contract || !call) {
    return (
      <Page>
        <Head back={back} title={name} />
        {error ? <Notice>Could not read the registry: {error.message}</Notice> : <SheetSkeleton label="Reading the registry" tiles={false} />}
      </Page>
    )
  }

  const { row } = contract
  const by = callers(contract, call)
  const command = call.kind === "command"
  return (
    <Page>
      <Head
        back={back}
        title={callLabel(call)}
        chips={
          <>
            <KeptChip row={row} />
            {call.deprecated && <DeprecatedChip />}
          </>
        }
        meta={
          <>
            <span>{call.at ?? "a command, sent through Restate"}</span>
            <Sep />
            <Link to={back.to} className={s.textLink}>
              {row.name}
            </Link>
          </>
        }
        sub={<Said>{call.says}</Said>}
      />

      <div className={s.two}>
        <Block title={command ? "Sent by" : "Called by"}>
          {command ? <Owner contract={contract} /> : <By contract={contract} by={by} />}
        </Block>
        <Block title={command ? "Handled by" : "Answered by"}>
          {command ? <By contract={contract} by={by} /> : <Owner contract={contract} />}
        </Block>
      </div>

      {call.query && (
        <Block title="After the ?" count={call.query.length}>
          <Fields contract={contract} fields={call.query} label="What may follow the ?" />
        </Block>
      )}
      <End title="Takes" text={call.takes} contract={contract} />
      <End title="Answers" text={call.answers} contract={contract} />
    </Page>
  )
}

function Owner({ contract }: { contract: Contract }) {
  return (
    <ul className={m.parties}>
      <li>
        <span className={m.party}>
          <strong>{contract.row.service}</strong>
          <Tag>its own contract</Tag>
        </span>
      </li>
    </ul>
  )
}

function By({ contract, by }: { contract: Contract; by: ReturnType<typeof callers> }) {
  if (by.length === 0 && contract.silent.length === 0) return <p className={s.empty}>Nobody whose code is known.</p>
  return (
    <ul className={m.parties}>
      {by.map((program) => (
        <li key={program.name}>
          <span className={m.party}>
            <strong>{program.name}</strong>
            <Pin contract={contract} program={program} />
          </span>
        </li>
      ))}
      {contract.silent.map((reader) => (
        <li key={reader} className={s.muted}>
          {reader} hasn't reported which ones it uses yet
        </li>
      ))}
    </ul>
  )
}

/** What goes one way. When that is one message, its fields too. */
function End({ title, text, contract }: { title: string; text: string | undefined; contract: Contract }) {
  const names = named(text, contract.types)
  const type = names.length === 1 ? contract.types.get(names[0]) : undefined
  if (type && type.kind === "message") {
    return (
      <section aria-label={title}>
        <Block title={title} right={<TypeText contract={contract} text={text} />} text={type.says && <Said>{type.says}</Said>}>
          <Fields contract={contract} fields={type.fields} label={`${title}: ${type.name}`} />
        </Block>
      </section>
    )
  }
  return (
    <>
      <Block title={title}>
        <p className={s.blockText}>
          <TypeText contract={contract} text={text} />
        </p>
      </Block>
      {type && <Shape contract={contract} type={type} />}
    </>
  )
}
