import { describe, expect, it } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { externalView, formatHashRoute, parseHashRoute, routeForPage, useHashNavigation } from './useHashNavigation'

describe('hash route contract', () => {
  it('round-trips each allowed page and both applied filter types', () => {
    for (const page of ['dashboard', 'failures', 'labels', 'external-checks'] as const) {
      const route = routeForPage(page)
      expect(parseHashRoute(formatHashRoute(route))).toEqual(route)
    }
    const checks = { ...externalView('checks'), repositoryId: '9223372036854775807', appId: '-1', status: 'in_progress', includeNative: true }
    expect(parseHashRoute(formatHashRoute(checks))).toEqual(checks)
    const statuses = { ...externalView('statuses'), repositoryId: '12', contextName: 'quality/검토 + 🔍', stateFilter: 'pending' }
    expect(parseHashRoute(formatHashRoute(statuses))).toEqual(statuses)
    expect(parseHashRoute(formatHashRoute(externalView('reviews')))).toEqual(externalView('reviews'))
  })

  it('preserves question marks within raw and percent-encoded external filter values', () => {
    const expected = { ...externalView('statuses'), contextName: 'quality?region?internal', stateFilter: 'pending' }
    expect(parseHashRoute('#/external-checks?tab=statuses&context=quality?region?internal&state=pending')).toEqual(expected)
    expect(parseHashRoute(formatHashRoute(expected))).toEqual(expected)
    expect(parseHashRoute('#/external-checks?status=custom?state')).toEqual({ ...externalView('checks'), status: 'custom?state' })
  })

  it('bounds and defaults invalid external filter parameters and unknown routes', () => {
    expect(parseHashRoute('#//invalid.example')).toEqual(routeForPage('dashboard'))
    expect(parseHashRoute('')).toEqual(routeForPage('dashboard'))
    expect(parseHashRoute('#/external-checks?tab=not-a-tab&repo=12')).toEqual(externalView('checks'))
    expect(parseHashRoute('#/external-checks?repo=12&repo=13&app=9223372036854775808&native=true')).toEqual(externalView('checks'))
    expect(parseHashRoute(`#/external-checks?tab=statuses&context=${encodeURIComponent('x'.repeat(513))}`)).toEqual(externalView('statuses'))
    expect(parseHashRoute(`#/external-checks?status=${encodeURIComponent('😀'.repeat(128))}`)).toEqual({ ...externalView('checks'), status: '😀'.repeat(128) })
    expect(parseHashRoute(`#/external-checks?status=${encodeURIComponent('😀'.repeat(129))}`)).toEqual(externalView('checks'))
  })
})


describe('hash navigation event ownership', () => {
  it('synchronizes in-app routes without restoring drafts and deduplicates paired browser events', () => {
    window.history.replaceState(null, '', '/#/external-checks')
    const first = renderHook(() => useHashNavigation())
    const second = renderHook(() => useHashNavigation())
    try {
      const route = { ...externalView('checks'), status: 'in_progress' }
      act(() => first.result.current.navigate(route))
      expect(first.result.current.route).toEqual(route)
      expect(second.result.current.route).toEqual(route)
      expect(first.result.current.restoration).toBe(0)
      expect(second.result.current.restoration).toBe(0)

      act(() => {
        window.history.replaceState(null, '', '/#/external-checks?repo=0&status=in_progress')
        window.dispatchEvent(new PopStateEvent('popstate'))
        window.dispatchEvent(new HashChangeEvent('hashchange'))
      })
      expect(first.result.current.route).toEqual(route)
      expect(second.result.current.route).toEqual(route)
      expect(first.result.current.restoration).toBe(1)
      expect(second.result.current.restoration).toBe(1)

      // A direct fragment edit that has no paired popstate still restores.
      act(() => {
        window.history.replaceState(null, '', '/#/external-checks?status=queued')
        window.dispatchEvent(new HashChangeEvent('hashchange'))
      })
      expect(first.result.current.route).toEqual({ ...route, status: 'queued' })
      expect(second.result.current.route).toEqual({ ...route, status: 'queued' })
      expect(first.result.current.restoration).toBe(2)
      expect(second.result.current.restoration).toBe(2)
    } finally {
      first.unmount()
      second.unmount()
      window.history.replaceState(null, '', '/')
    }
  })
})
