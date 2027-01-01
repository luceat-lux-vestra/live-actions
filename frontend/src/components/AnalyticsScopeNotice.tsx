export const AnalyticsScopeNotice = ({ errorReason, loaded }: { errorReason: string | null; loaded: boolean }) => {
  if (errorReason) {
    return <p role="alert" className="text-sm text-amber-400">Could not load analytics for this repository and period. {errorReason}. Retrying automatically.</p>
  }
  if (!loaded) {
    return <p role="status" className="text-sm text-gray-400">Loading analytics for this repository and period…</p>
  }
  return null
}
