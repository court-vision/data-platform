import { Check, ChevronRight, Loader2, Undo2 } from "lucide-react"
import { Fragment, useState, type ReactNode } from "react"

import { Block, Chip, Pop, Sep } from "@/components/blocks"
import { Change, Scoreboard } from "@/components/IdeaBlocks"
import type { VersionMove } from "@/hooks/useModel"
import { figureLabel, markOf, seasonsText, verdictWord, WHENS } from "@/lib/ideas"
import { formatCentral } from "@/lib/time"
import {
  trialNights,
  versionName,
  versionState,
  weightName,
  weightText,
  type ModelVersion,
  type ModelVersions,
  type ModelVersionTrial,
} from "@/lib/versions"
import dk from "@/from-frontend/components/desk/desk.module.css"
import s from "./sheet.module.css"
import i from "./ideas.module.css"

/** What a press asks for: a version's number, and whether to adopt it or go back from it. */
export type OnMove = (id: number, move: VersionMove) => void

/** A press that changes the live prices, confirmed first. */
function MoveButton({ label, title, text, icon, busy, onConfirm }: {
  label: string
  title: string
  text: string
  icon: ReactNode
  busy: boolean
  onConfirm: () => void
}) {
  const [open, setOpen] = useState(false)
  return (
    <Pop
      open={open}
      onOpenChange={setOpen}
      trigger={
        <button type="button" className={`${dk.btn} ${dk.btnSmall}`} disabled={busy} aria-label={title}>
          {busy ? <Loader2 size={12} className={dk.spin} aria-hidden /> : icon}
          {label}
        </button>
      }
    >
      <div className={s.popForm}>
        <div>
          <p className={s.popTitle}>{title}</p>
          <p className={s.popText}>{text}</p>
        </div>
        <button
          type="button"
          className={`${dk.btn} ${dk.btnPrimary}`}
          onClick={() => {
            setOpen(false)
            onConfirm()
          }}
        >
          {icon} {label}
        </button>
      </div>
    </Pop>
  )
}

/** Which numbers the engine prices from, and the way back from them. */
export function InForceBlock({ data, busy, onMove }: { data: ModelVersions; busy: boolean; onMove: OnMove }) {
  const now = data.versions.find((version) => version.in_force)
  return (
    <Block
      title="In force"
      right={
        now && (
          <MoveButton
            label="Go back"
            title={`Go back to ${versionName(data.before)}`}
            text="Every price is worked out again on them. This version stays in the list and can be adopted again."
            icon={<Undo2 size={12} aria-hidden />}
            busy={busy}
            onConfirm={() => onMove(now.id, "drop")}
          />
        )
      }
    >
      <p className={i.why}>
        {now ? (
          <>
            Version {now.id}, fitted {formatCentral(now.created_at)} on {seasonsText(now)}
            {now.adopted_at &&
              (now.adopted_by === "trial"
                ? `. It went live by itself ${formatCentral(now.adopted_at)}, after a week beside the numbers before it`
                : ` and adopted ${formatCentral(now.adopted_at)}`)}
            .
          </>
        ) : (
          "The numbers the engine was built with. No refit of them has been adopted."
        )}
      </p>
      <p className={i.facts}>
        <span title="The file of numbers this build of the engine carries">built with {data.file}</span>
      </p>
    </Block>
  )
}

/** How many of the numbers a refit moved are shown before the rest are asked for. */
const FURTHEST = 12

function MovedNumbers({ version }: { version: ModelVersion }) {
  const [all, setAll] = useState(false)
  const shown = all ? version.moved : version.moved.slice(0, FURTHEST)
  if (version.moved.length === 0) return <p className={i.boardHead}>It moved nothing: every number came back as it was.</p>
  return (
    <>
      <p className={i.boardHead}>What it moved, the furthest first</p>
      <dl className={i.moved}>
        {shown.map((number) => (
          <div key={number.name} className={i.groupRow}>
            <dt>{weightName(number.name)}</dt>
            <dd className={i.movedTo}>
              {weightText(number.was)} <span className={i.none}>to</span> {weightText(number.now)}
            </dd>
          </div>
        ))}
      </dl>
      {version.moved.length > FURTHEST && (
        <button type="button" className={`${dk.btn} ${dk.btnSmall} ${i.more}`} onClick={() => setAll(!all)}>
          {all ? `The ${FURTHEST} furthest` : `All ${version.moved.length}`}
        </button>
      )}
    </>
  )
}

/** How a refit did on the nights since it was made, beside the numbers in force. */
function Trial({ trial }: { trial: ModelVersionTrial }) {
  return (
    <p className={i.facts}>
      <span>
        On new games, {trialNights(trial)}: {trial.nights.length} of {trial.takes} nights, {trial.lines.toLocaleString()} lines
      </span>
      {trial.board.map((mark) => (
        <Fragment key={mark.figure}>
          <Sep />
          <span>
            {figureLabel(mark.figure).toLowerCase()} <Change figure={mark.figure} held={mark} label={`${figureLabel(mark.figure)}, on new games`} />
          </span>
        </Fragment>
      ))}
    </p>
  )
}

/** Every refit, a row each, one of them open on its whole scoreboard and what it moved. */
export function RefitsBlock({ data, open, busy, onOpen, onMove }: {
  data: ModelVersions
  open: number | null
  busy: boolean
  onOpen: (id: number | null) => void
  onMove: OnMove
}) {
  const columns = WHENS.length + 4
  return (
    <Block
      title="Every refit"
      count={data.versions.length}
      text="How much smaller the typical miss in points is than with the version in force at the time, on seasons the refit had not seen: each season is priced on numbers fitted without it. A refit passes when it is better at something, and worse at nothing and for no group of players by more than 0.2%. One that passes is tried on a week of new nights beside the live numbers, and goes live by itself unless it does harm there. Adopt puts it live without the wait."
    >
      {data.versions.length === 0 ? (
        <p className={s.empty}>The model has not been fitted again yet. The first refit starts by itself after the next morning's scores.</p>
      ) : (
        <div className={s.bleed}>
          <table className={s.table} style={{ minWidth: "64rem" }}>
            <thead>
              <tr>
                <th scope="col">Version</th>
                {WHENS.map((when) => (
                  <th key={when.key} scope="col" className={s.num}>
                    {when.label}
                  </th>
                ))}
                <th scope="col">Verdict</th>
                <th scope="col">State</th>
                <th scope="col">
                  <span className={i.hidden}>Adopt</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {data.versions.map((version) => {
                const on = open === version.id
                const word = verdictWord({ kind: "new" }, version)
                const state = versionState(version)
                return (
                  <Fragment key={version.id}>
                    <tr className={i.row} data-open={on || undefined}>
                      <th scope="row">
                        <button type="button" className={i.toggle} aria-expanded={on} onClick={() => onOpen(on ? null : version.id)}>
                          <ChevronRight size={13} aria-hidden />
                          <span>
                            Version {version.id}
                            <span className={s.under}>
                              {formatCentral(version.created_at)} · against {versionName(version.held_to)}
                            </span>
                          </span>
                        </button>
                      </th>
                      {WHENS.map((when) => (
                        <td key={when.key} className={s.num}>
                          <Change figure="points" held={markOf(version, when.key, "points")} label={`Points, ${when.label.toLowerCase()}`} />
                        </td>
                      ))}
                      <td>
                        <Chip tone={word.tone}>{word.label}</Chip>
                      </td>
                      <td>
                        <Chip tone={state.tone} title={state.why}>
                          {state.label}
                        </Chip>
                      </td>
                      <td className={s.num}>
                        {state.adoptable && (
                          <MoveButton
                            label="Adopt"
                            title={`Adopt version ${version.id}`}
                            text="Every price is worked out again on its numbers, in a few seconds. Go back undoes it."
                            icon={<Check size={12} aria-hidden />}
                            busy={busy}
                            onConfirm={() => onMove(version.id, "adopt")}
                          />
                        )}
                      </td>
                    </tr>
                    {on && (
                      <tr>
                        <td colSpan={columns} className={i.detailCell}>
                          <div className={i.detail}>
                            <p className={i.facts}>
                              <span>
                                {version.nights.toLocaleString()} nights and {version.lines.toLocaleString()} lines, {seasonsText(version)}
                              </span>
                              <Sep />
                              <span>{state.why.charAt(0).toLowerCase() + state.why.slice(1)}</span>
                            </p>
                            {version.trial && <Trial trial={version.trial} />}
                            <Scoreboard {...version} />
                            <MovedNumbers version={version} />
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </Block>
  )
}
