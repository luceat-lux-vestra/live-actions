import { describe, expect, it } from 'vitest'
import { describeRequestError, HttpError } from './requestError'

describe('safe request failure descriptions', () => {
  it.each([
    [new DOMException('secret timeout endpoint', 'TimeoutError'), 'Request timed out'],
    [new TypeError('secret network URL'), 'Network or response transfer failed'],
    [new SyntaxError('secret JSON body'), 'Invalid JSON response'],
    [new HttpError(429, 'secret HTTP text'), 'HTTP 429'],
    [new HttpError(999, 'secret HTTP text'), 'HTTP request failed'],
    [new Error('secret credential'), 'Unexpected request failure'],
    ['secret arbitrary rejection', 'Unexpected request failure'],
  ])('returns only the approved reason category', (error, expected) => {
    expect(describeRequestError(error)).toBe(expected)
  })
})
