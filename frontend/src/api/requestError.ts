// Shared with the JSON request client. The status text is deliberately not
// included in the safe user-facing description.
export class HttpError extends Error {
  constructor(readonly status: number, statusText: string) {
    super(`${status} ${statusText}`)
  }
}

const describeHttpStatus = (status: number): string =>
  Number.isInteger(status) && status >= 100 && status <= 599 ? `HTTP ${status}` : 'HTTP request failed'

// Only fixed categories and a validated numeric HTTP status may reach the UI.
// Never include a raw message, URL, response body or credential.
export const describeRequestError = (error: unknown): string => {
  if (error instanceof HttpError) return describeHttpStatus(error.status)
  if (error instanceof DOMException && error.name === 'TimeoutError') return 'Request timed out'
  if (error instanceof SyntaxError) return 'Invalid JSON response'
  if (error instanceof TypeError) return 'Network or response transfer failed'
  return 'Unexpected request failure'
}
