import { afterEach, describe, expect, it, vi } from 'vitest'
import { getCheckRunOptions, getRepositories } from './client'

describe('CSRF refresh cancellation', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('cancels an in-flight CSRF refresh without starting another request', async () => {
    const controller = new AbortController()
    const fetchMock = vi.fn()
      .mockResolvedValueOnce({ status: 403 })
      .mockImplementationOnce((_url: string, options: RequestInit) => {
        return new Promise((_resolve, reject) => {
          options.signal?.addEventListener('abort', () => {
            reject(new DOMException('Request aborted', 'AbortError'))
          }, { once: true })
        })
      })
    vi.stubGlobal('fetch', fetchMock)

    const request = getCheckRunOptions(controller.signal)
    // Attach the rejection assertion before aborting.
    const rejected = expect(request).rejects.toMatchObject({ name: 'AbortError' })
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2))
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/csrf', {
      credentials: 'same-origin',
      signal: controller.signal,
    })
    controller.abort()
    await rejected
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

  it('still refreshes and retries ordinary requests without a signal', async () => {
    const fetchMock = vi.fn()
      .mockResolvedValueOnce({ status: 403 })
      .mockResolvedValueOnce({ json: async () => ({ token: 'fresh-token' }) })
      .mockResolvedValueOnce({ ok: true, json: async () => ({ repositories: [] }) })
    vi.stubGlobal('fetch', fetchMock)

    await expect(getRepositories()).resolves.toEqual({ repositories: [] })
    expect(fetchMock).toHaveBeenCalledTimes(3)
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/csrf', {
      credentials: 'same-origin',
      signal: undefined,
    })
    expect(fetchMock).toHaveBeenNthCalledWith(3, '/api/repositories', expect.objectContaining({
      headers: expect.objectContaining({ 'X-CSRF-Token': 'fresh-token' }),
    }))
  })
})
