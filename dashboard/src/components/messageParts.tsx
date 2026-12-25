import { Fragment } from "react"
import { Link } from "react-router"

import { Block, Chip, Tag } from "@/components/blocks"
import { limitsOf, mayBe, driftMet, driftSize, pinLabel, tokens, typePath, type Contract, type Program } from "@/lib/messages"
import { REPO, type DocumentRow, type Field, type TypeDef } from "@/lib/registry"
import s from "@/components/sheet.module.css"
import m from "@/components/messages.module.css"

/** What several pages of the registry's say the same way: a type, a description, a pin, a type's shape. */

/** A type as it is said, each message in it a link to that message. */
export function TypeText({ contract, text }: { contract: Contract; text: string | undefined }) {
  if (!text) return <span className={s.muted}>nothing</span>
  return (
    <span className={m.type}>
      {tokens(text, contract.types).map((token, i) =>
        token.type ? (
          <Link key={i} to={typePath(token.of ?? contract.row.name, token.type)} className={s.textLink}>
            {token.text}
          </Link>
        ) : (
          <Fragment key={i}>{token.text}</Fragment>
        ),
      )}
    </span>
  )
}

/** A description from the code, its `names` set as code. */
export function Said({ children }: { children: string | undefined }) {
  if (!children) return null
  return children.split(/`([^`]+)`/).map((piece, i) =>
    i % 2 === 1 ? (
      <code key={i} className={m.code}>
        {piece}
      </code>
    ) : (
      <Fragment key={i}>{piece}</Fragment>
    ),
  )
}

/** Whether a message outlives its call: outlined as its line in the drawing is. */
export function KeptChip({ row }: { row: DocumentRow }) {
  return (
    <span className={`${s.tag} ${m.kept}`} data-kept={row.kept} title={row.why}>
      {row.kept ? "kept" : "live"}
    </span>
  )
}

/** The commit a program pins, how far that is behind, and whether what it uses has changed since. */
export function Pin({ contract, program }: { contract: Contract; program: Program }) {
  const { row } = contract
  if (program.pinned === null) return <span className={s.muted}>writes its own file from the newest</span>
  const behind = program.drift !== null && driftSize(program.drift) > 0
  const met = driftMet(program).length
  return (
    <span className={m.pin}>
      <a href={`${REPO}/blob/${program.pinned}/schemas/${row.name}.json`} target="_blank" rel="noreferrer" className={`${s.textLink} ${s.mono}`}>
        {program.pinned.slice(0, 7)}
      </a>
      {behind ? (
        <a
          href={`${REPO}/compare/${program.pinned}...${row.branch}`}
          target="_blank"
          rel="noreferrer"
          className={m.behind}
          data-tone={met > 0 ? "warn" : "quiet"}
          title={`${program.drift!.changed.length} changed, ${program.drift!.added.length} new, ${program.drift!.gone.length} gone since that commit`}
        >
          {pinLabel(program)}
          {met > 0 ? `, ${met} of what it uses` : ""}
        </a>
      ) : (
        <span className={s.muted}>{pinLabel(program)}</span>
      )}
    </span>
  )
}

export function DeprecatedChip() {
  return <Chip tone="warn">deprecated</Chip>
}

/** A message's fields, or a route's query. */
export function Fields({ contract, fields, label }: { contract: Contract; fields: Field[]; label: string }) {
  return (
    <div className={s.bleed}>
      <table className={`${s.table} ${m.fields}`} aria-label={label}>
        <thead>
          <tr>
            <th scope="col">Field</th>
            <th scope="col">Type</th>
            <th scope="col">What it is</th>
          </tr>
        </thead>
        <tbody>
          {fields.map((field) => {
            const rules = [mayBe(field) && `may be ${mayBe(field)}`, limitsOf(field.limits)].filter(Boolean).join(" · ")
            return (
              <tr key={field.name}>
                <th scope="row" className={`${s.top} ${s.mono}`}>
                  <span data-gone={field.deprecated}>{field.name}</span>
                </th>
                <td className={s.top}>
                  <TypeText contract={contract} text={field.type} />
                  {rules && <span className={s.under}>{rules}</span>}
                </td>
                <td className={s.top}>
                  {field.deprecated && <DeprecatedChip />} <Said>{field.says}</Said>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}

/** What a type is made of: its fields, its words, its cases, or what an id is. */
export function Shape({ contract, type, title }: { contract: Contract; type: TypeDef; title?: string }) {
  if (type.kind === "message") {
    return (
      <Block title={title ?? "Fields"} count={type.fields.length}>
        {type.fields.length > 0 ? <Fields contract={contract} fields={type.fields} label={`Fields of ${type.name}`} /> : <p className={s.empty}>It has no fields.</p>}
      </Block>
    )
  }
  if (type.kind === "id") {
    return (
      <Block title={title ?? "An id"}>
        <p className={s.blockText}>
          Written as <TypeText contract={contract} text={type.type} />, under a name of its own so that one kind of id is never passed for another.
          {type.limits && ` It is ${limitsOf(type.limits)}.`}
        </p>
      </Block>
    )
  }
  const rows: Array<[string, React.ReactNode]> =
    type.kind === "words"
      ? Object.entries(type.words).map(([word, says]) => [word, <Said key={word}>{says}</Said>])
      : Object.entries(type.cases).map(([word, of]) => [word, <TypeText key={word} contract={contract} text={of} />])
  const bare = type.kind === "words" && !Object.values(type.words).some(Boolean)
  return (
    <Block
      title={title ?? (type.kind === "words" ? "One of these words" : "One of these messages")}
      count={rows.length}
      note={type.kind === "choice" ? `told apart by its ${type.by}` : undefined}
    >
      {bare ? (
        <ul className={m.words}>
          {rows.map(([word]) => (
            <li key={word}>
              <Tag>{word}</Tag>
            </li>
          ))}
        </ul>
      ) : (
        <div className={s.bleed}>
          <table className={`${s.table} ${m.fields}`}>
            <thead>
              <tr>
                <th scope="col">{type.kind === "words" ? "Word" : type.by}</th>
                <th scope="col">{type.kind === "words" ? "What it means" : "The message"}</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(([word, says]) => (
                <tr key={word}>
                  <th scope="row" className={`${s.top} ${s.mono}`}>
                    {word}
                  </th>
                  <td className={s.top}>{says}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}
