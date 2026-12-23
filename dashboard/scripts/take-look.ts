/**
 * Takes the look from Court Vision's frontend, whose desks this dashboard is
 * drawn like: the themes and the shared pieces' stylesheet, the logo, the fall
 * leaves and the tooltip.
 *
 *   bun scripts/take-look.ts
 *
 * The files are the frontend's own, downloaded at COMMIT into
 * src/from-frontend/ (git ignores it) under the paths they have there, so no
 * copy of them is kept here. `dev`, `build`, `typecheck` and `test` run this
 * first; when the folder already holds that commit it downloads nothing.
 *
 * To take a newer look, set COMMIT to a commit of court-vision/frontend.
 */
import { mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs"
import { dirname, join } from "node:path"

const COMMIT = "b0129ffa1bd9539447df796a16bc6fead17c1c00"

const FILES = [
  "components/brand/Logo.tsx",
  "components/brand/logo.module.css",
  "components/brand/mark.ts",
  "components/desk/FallLeaves.tsx",
  "components/desk/Tooltip.tsx",
  "components/desk/desk.module.css",
  "components/desk/themes.ts",
  "lib/tooltip.ts",
]

const TRIES = 4

const folder = join(import.meta.dir, "..", "src", "from-frontend")
const stamp = join(folder, ".taken")
/** What the folder holds once it is whole: the commit, then its files. */
const wanted = [COMMIT, ...FILES].join("\n")

async function download(file: string): Promise<string> {
  const url = `https://raw.githubusercontent.com/court-vision/frontend/${COMMIT}/src/${file}`
  for (let attempt = 1; ; attempt++) {
    let problem: string
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(15_000) })
      if (response.ok) return await response.text()
      problem = `HTTP ${response.status}`
      if (response.status === 404) attempt = TRIES // no such commit or file: asking again won't help
    } catch (error) {
      problem = String(error)
    }
    if (attempt >= TRIES) throw new Error(`${url}: ${problem}`)
    await Bun.sleep(attempt * 1000)
  }
}

function taken(): string | null {
  try {
    return readFileSync(stamp, "utf8")
  } catch {
    return null
  }
}

/** Puts a file in place whole: another command may have taken the same one just before, and be reading it. */
function place(path: string, text: string) {
  mkdirSync(dirname(path), { recursive: true })
  writeFileSync(`${path}.${process.pid}`, text)
  renameSync(`${path}.${process.pid}`, path)
}

const before = taken()
if (before !== wanted) {
  try {
    const texts = await Promise.all(FILES.map(download))
    FILES.forEach((file, i) => place(join(folder, file), texts[i]))
    const gone = before?.split("\n").slice(1).filter((file) => !FILES.includes(file)) ?? []
    gone.forEach((file) => rmSync(join(folder, file), { force: true }))
    place(stamp, wanted) // last, so a run cut short is not taken for a whole one
    console.log(`took ${FILES.length} files from court-vision/frontend at ${COMMIT.slice(0, 7)}`)
  } catch (error) {
    console.error(`could not take the frontend's look: ${error instanceof Error ? error.message : error}`)
    process.exit(1)
  }
}
