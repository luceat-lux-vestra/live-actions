import { afterEach, describe, expect, it, vi } from "vitest"
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react"
import { FailureAnalytics } from "./FailureAnalytics"
import { LabelDemand } from "./LabelDemand"
import type { FailureAnalyticsResponse, LabelDemandResponse } from "../api/types"
import { HttpError } from "../api/requestError"

const { getFailureAnalytics, getLabelDemand } = vi.hoisted(() => ({
  getFailureAnalytics: vi.fn(), getLabelDemand: vi.fn(),
}))
vi.mock("../api/client", () => ({ getFailureAnalytics, getLabelDemand }))
vi.mock("recharts", () => {
  const Stub = () => null
  return { ResponsiveContainer: Stub, BarChart: Stub, Bar: Stub, AreaChart: Stub, Area: Stub, XAxis: Stub, YAxis: Stub, Tooltip: Stub, CartesianGrid: Stub }
})
const failures = (n: number): FailureAnalyticsResponse => ({
  summary: { total_completed: n, total_failed: 0, total_cancelled: 0, failure_rate: 0, top_failing_jobs: [] }, trend: [],
})
const labels = (label: string): LabelDemandResponse => ({
  summary: [{ label, total_jobs: 1, running: 1, queued: 0, avg_queue_seconds: 0 }], trend: [],
})

const totalCompletedCard = () => {
  const card = screen.getByText("Total Completed").parentElement
  if (!card) throw new Error("Total Completed card is absent")
  return within(card)
}

describe("analytics scope response races — audit", () => {
  afterEach(() => {cleanup(); vi.resetAllMocks()})
  it("does not show a previous repository failure result after a newer scope", async () => {
    let resolveA!: (value: FailureAnalyticsResponse) => void
    getFailureAnalytics.mockImplementationOnce(() => new Promise(resolve => { resolveA=resolve }))
      .mockResolvedValueOnce(failures(22))
    const {rerender} = render(<FailureAnalytics ready repo="owner/a" />)
    const previous = getFailureAnalytics.mock.calls[0][2] as AbortSignal
    rerender(<FailureAnalytics ready repo="owner/b" />)
    expect(previous.aborted).toBe(true)
    expect(await screen.findByText("22")).toBeInTheDocument()
    await act(async () => { resolveA(failures(11)); await Promise.resolve() })
    expect(totalCompletedCard().getByText("22")).toBeInTheDocument()
    expect(screen.queryByText("11")).not.toBeInTheDocument()
  })
  it("does not show a previous repository label result after a newer scope", async () => {
    let resolveA!: (value: LabelDemandResponse) => void
    getLabelDemand.mockImplementationOnce(() => new Promise(resolve => { resolveA=resolve }))
      .mockResolvedValueOnce(labels("new-scope-arm64"))
    const {rerender} = render(<LabelDemand ready repo="owner/a" />)
    const previous = getLabelDemand.mock.calls[0][2] as AbortSignal
    rerender(<LabelDemand ready repo="owner/b" />)
    expect(previous.aborted).toBe(true)
    expect((await screen.findAllByText("new-scope-arm64")).length).toBeGreaterThan(0)
    await act(async () => { resolveA(labels("old-scope-arm64")); await Promise.resolve() })
    expect(screen.queryAllByText("new-scope-arm64").length).toBeGreaterThan(0)
    expect(screen.queryAllByText("old-scope-arm64")).toHaveLength(0)
  })
  it("hides the old result while a different period loads, and requests it once", async () => {
    let resolveWeek!: (value: FailureAnalyticsResponse) => void
    getFailureAnalytics.mockResolvedValueOnce(failures(22))
      .mockImplementationOnce(() => new Promise(resolve => { resolveWeek=resolve }))
    const {unmount} = render(<FailureAnalytics ready repo="owner/a" />)
    expect(await screen.findByText("22")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "1d" })).toHaveAttribute("aria-pressed", "true")
    expect(screen.getByRole("button", { name: "1w" })).toHaveAttribute("type", "button")
    fireEvent.click(screen.getByRole("button",{ name:"1w" }))
    expect(screen.getByRole("button", { name: "1d" })).toHaveAttribute("aria-pressed", "false")
    expect(screen.getByRole("button", { name: "1w" })).toHaveAttribute("aria-pressed", "true")
    expect(screen.queryByText("22")).not.toBeInTheDocument()
    expect(screen.getByRole("status")).toHaveTextContent("Loading analytics")
    await waitFor(() => expect(getFailureAnalytics).toHaveBeenCalledTimes(2))
    expect(getFailureAnalytics).toHaveBeenLastCalledWith("week","owner/a",expect.any(AbortSignal))
    await act(async () => {resolveWeek(failures(33));await Promise.resolve()})
    expect(screen.getByText("33")).toBeInTheDocument()
    const latest=getFailureAnalytics.mock.calls[1][2] as AbortSignal
    unmount()
    expect(latest.aborted).toBe(true)
  })
  it("a failed new repository read is unknown, not old data or a false zero", async () => {
    getFailureAnalytics.mockResolvedValueOnce(failures(22)).mockRejectedValueOnce(new HttpError(503, "secret-url-token"))
    const {rerender}=render(<FailureAnalytics ready repo="owner/a" />)
    expect(await screen.findByText("22")).toBeInTheDocument()
    rerender(<FailureAnalytics ready repo="owner/b" />)
    const alert = await screen.findByRole("alert")
    expect(alert).toHaveTextContent("Could not load analytics")
    expect(alert).toHaveTextContent("HTTP 503")
    expect(alert).not.toHaveTextContent("secret-url-token")
    for (const message of screen.getAllByText("No loaded result for this scope")) {
      expect(message).toHaveClass("text-gray-400")
    }
    expect(screen.queryByText("22")).not.toBeInTheDocument()
    expect(totalCompletedCard().getByText("—")).toBeInTheDocument()
  })
  it("does not revive cached failure counts after A succeeds, B fails, then A reloads", async () => {
    let resolveA!: (value: FailureAnalyticsResponse) => void
    const pendingA = new Promise<FailureAnalyticsResponse>(resolve => { resolveA = resolve })
    getFailureAnalytics.mockResolvedValueOnce(failures(22))
      .mockRejectedValueOnce(new Error("B unavailable"))
      .mockReturnValueOnce(pendingA)
    const { rerender } = render(<FailureAnalytics ready repo="owner/a" />)
    expect(await screen.findByText("22")).toBeInTheDocument()
    rerender(<FailureAnalytics ready repo="owner/b" />)
    expect(await screen.findByRole("alert")).toHaveTextContent("Could not load analytics")
    rerender(<FailureAnalytics ready repo="owner/a" />)
    expect(screen.getByRole("status")).toHaveTextContent("Loading analytics")
    expect(screen.queryByText("22")).not.toBeInTheDocument()
    expect(totalCompletedCard().getByText("—")).toBeInTheDocument()
    await act(async () => { resolveA(failures(33)); await pendingA })
    expect(totalCompletedCard().getByText("33")).toBeInTheDocument()
  })
  it("preserves the populated failure row and links", async () => {
    const result = failures(10)
    result.summary.total_failed = 3
    result.summary.failure_rate = 30
    result.summary.top_failing_jobs = [{
      name: "build-linux", html_url: "https://github.com/owner/repo/actions/runs/42",
      failures: 3, total: 10, failure_rate: 30,
    }]
    getFailureAnalytics.mockResolvedValueOnce(result)
    render(<FailureAnalytics ready repo="owner/repo" />)
    const row = await screen.findByRole("row", { name: /build-linux/ })
    expect(within(row).getByRole("link", { name: "build-linux" })).toHaveAttribute("href", result.summary.top_failing_jobs[0].html_url)
    expect(within(row).getByText("3")).toBeInTheDocument()
    expect(within(row).getByText("10")).toBeInTheDocument()
    expect(within(row).getByText("30.0%")).toBeInTheDocument()
  })
  it("uses readable unknown placeholders and preserves a safe label diagnostic", async () => {
    getLabelDemand.mockRejectedValueOnce(new TypeError("private request URL"))
    render(<LabelDemand ready repo="owner/a" />)
    const alert = await screen.findByRole("alert")
    expect(alert).toHaveTextContent("Network or response transfer failed")
    expect(alert).not.toHaveTextContent("private request URL")
    for (const message of screen.getAllByText("No loaded result for this scope")) {
      expect(message).toHaveClass("text-gray-400")
    }
  })
  it("exposes the label trend period selection for assistive technology", () => {
    render(<LabelDemand ready={false} repo="" />)
    expect(screen.getByRole("button", { name: "1d" })).toHaveAttribute("aria-pressed", "true")
    const week = screen.getByRole("button", { name: "1w" })
    expect(week).toHaveAttribute("type", "button")
    fireEvent.click(week)
    expect(week).toHaveAttribute("aria-pressed", "true")
    expect(screen.getByRole("button", { name: "1d" })).toHaveAttribute("aria-pressed", "false")
  })
  it("describes the first-label grouping without claiming a job counts once per label", () => {
    render(<LabelDemand ready={false} repo="" />)
    expect(screen.getByText(/within the selected period.*first recorded runner label/)).toBeInTheDocument()
  })

})
