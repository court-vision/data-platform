import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { environmentManager, QueryClient, QueryObserver } from "@tanstack/react-query"

import { ApiError, every, retryRead, wasCutOff } from "@/lib/api"

const TOO_MUCH = new ApiError(504, "That was too much to read at once, so it was stopped.", "TOO_SLOW_TO_READ")
const after = (error: Error | null) => ({ state: { error } })

// Without a window, TanStack Query takes itself to be on a server, where nothing is asked for again
beforeAll(() => environmentManager.setIsServer(() => false))
afterAll(() => environmentManager.setIsServer(() => typeof window === "undefined"))

describe("a read that the server cut off", () => {
  test("isn't tried again, and other failures are, twice", () => {
    expect([0, 1, 2].map((failures) => retryRead(failures, TOO_MUCH))).toEqual([false, false, false])
    expect([0, 1, 2].map((failures) => retryRead(failures, new ApiError(502, "Bad Gateway")))).toEqual([true, true, false])
    expect(retryRead(0, new ApiError(401, "Unauthorized"))).toBe(false)
  })

  test("ends the asking again, or puts it off", () => {
    expect(every(60_000)(after(null))).toBe(60_000)
    expect(every(60_000)(after(new ApiError(503, "Away")))).toBe(60_000)
    expect(every(60_000)(after(TOO_MUCH))).toBe(false)
    expect(every(15_000, 300_000)(after(TOO_MUCH))).toBe(300_000)
  })

  test("is asked for once by a page that stays open", async () => {
    const asks = async (error: Error) => {
      let asked = 0
      const client = new QueryClient()
      const observer = new QueryObserver(client, {
        queryKey: ["one"],
        queryFn: () => {
          asked++
          return Promise.reject(error)
        },
        refetchInterval: every(5),
        retry: false,
      })
      const leave = observer.subscribe(() => {})
      await Bun.sleep(60)
      leave()
      client.clear()
      return asked
    }
    expect(await asks(TOO_MUCH)).toBe(1)
    expect(await asks(new ApiError(503, "Away"))).toBeGreaterThan(2)
  })

  test("is told from every other failure", () => {
    expect([null, new Error("offline"), new ApiError(500, "Oops"), TOO_MUCH].map(wasCutOff)).toEqual([false, false, false, true])
  })
})
