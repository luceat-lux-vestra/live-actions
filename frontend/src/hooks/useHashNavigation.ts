import { useCallback, useEffect, useRef, useState } from 'react'

export type Page = 'dashboard' | 'failures' | 'labels' | 'external-checks'
export type ActivitySource = 'checks' | 'statuses' | 'reviews'

export type CheckRunsView = {
  page: 'external-checks'
  source: 'checks'
  repositoryId: string
  appId: string
  status: string
  includeNative: boolean
}

export type CommitStatusesView = {
  page: 'external-checks'
  source: 'statuses'
  repositoryId: string
  contextName: string
  stateFilter: string
}

export type ExternalView = CheckRunsView | CommitStatusesView | { page: 'external-checks'; source: 'reviews' }
export type NavigationRoute = { page: Exclude<Page, 'external-checks'> } | ExternalView
export type NavigationUpdate = NavigationRoute | ((current: NavigationRoute) => NavigationRoute)

const appNavigationEvent = 'live-actions:hash-navigation'

const maxInt64 = 9223372036854775807n

export function externalView(source: 'checks'): CheckRunsView
export function externalView(source: 'statuses'): CommitStatusesView
export function externalView(source: 'reviews'): Extract<ExternalView, { source: 'reviews' }>
export function externalView(source: ActivitySource): ExternalView
export function externalView(source: ActivitySource): ExternalView {
  switch (source) {
    case 'statuses': return { page: 'external-checks', source, repositoryId: '0', contextName: '', stateFilter: '' }
    case 'reviews': return { page: 'external-checks', source }
    case 'checks':
    default: return { page: 'external-checks', source: 'checks', repositoryId: '0', appId: '0', status: '', includeNative: false }
  }
}

export function routeForPage(page: Page): NavigationRoute {
  return page === 'external-checks' ? externalView('checks') : { page }
}

function onlyParameter(params: URLSearchParams, key: string): string {
  const values = params.getAll(key)
  return values.length === 1 ? values[0] : ''
}

function repositoryOrAppId(value: string, allowUnclassified = false): string {
  if (allowUnclassified && value === '-1') return value
  if (!/^(0|[1-9][0-9]{0,18})$/.test(value) || BigInt(value) > maxInt64) return '0'
  return value
}

function boundedText(value: string, maxLength: number, trim: boolean): string {
  if (!value.trim() || Array.from(value).length > maxLength) return ''
  return trim ? value.trim() : value
}

function parseExternal(params: URLSearchParams): ExternalView {
  const source = onlyParameter(params, 'tab')
  const repositoryId = repositoryOrAppId(onlyParameter(params, 'repo'))
  if (source === 'reviews') return externalView('reviews')
  if (source === 'statuses') {
    return {
      ...externalView('statuses'),
      repositoryId,
      contextName: boundedText(onlyParameter(params, 'context'), 512, false),
      stateFilter: boundedText(onlyParameter(params, 'state'), 128, true),
    }
  }
  if (source !== '' && source !== 'checks') return externalView('checks')
  return {
    ...externalView('checks'),
    repositoryId,
    appId: repositoryOrAppId(onlyParameter(params, 'app'), true),
    status: boundedText(onlyParameter(params, 'status'), 128, true),
    includeNative: onlyParameter(params, 'native') === '1',
  }
}

// A fragment stays in browser history without exposing applied filters to
// the server as navigation URLs. No pathname or network route is changed.
export function parseHashRoute(hash: string): NavigationRoute {
  if (!hash.startsWith('#/') || hash.length > 12000) return routeForPage('dashboard')
  const queryStart = hash.indexOf('?')
  const page = queryStart === -1 ? hash.slice(2) : hash.slice(2, queryStart)
  const query = queryStart === -1 ? '' : hash.slice(queryStart + 1)
  switch (page) {
    case 'dashboard': case 'failures': case 'labels': return { page }
    case 'external-checks': return parseExternal(new URLSearchParams(query))
    default: return routeForPage('dashboard')
  }
}

function appendFilter(params: URLSearchParams, key: string, value: string, defaultValue = '') {
  if (value !== defaultValue) params.set(key, value)
}

function appendCheckFilters(params: URLSearchParams, view: CheckRunsView) {
  appendFilter(params, 'repo', view.repositoryId, '0')
  appendFilter(params, 'app', view.appId, '0')
  appendFilter(params, 'status', view.status)
  appendFilter(params, 'native', view.includeNative ? '1' : '')
}

function appendStatusFilters(params: URLSearchParams, view: CommitStatusesView) {
  appendFilter(params, 'repo', view.repositoryId, '0')
  appendFilter(params, 'context', view.contextName)
  appendFilter(params, 'state', view.stateFilter)
}

export function formatHashRoute(route: NavigationRoute): string {
  const path = `#/${route.page}`
  if (route.page !== 'external-checks') return path
  const params = new URLSearchParams()
  appendFilter(params, 'tab', route.source, 'checks')
  switch (route.source) {
    case 'checks': appendCheckFilters(params, route); break
    case 'statuses': appendStatusFilters(params, route); break
    case 'reviews':
    default: break
  }
  const query = params.toString()
  return query ? `${path}?${query}` : path
}

export function useHashNavigation() {
  const [navigation, setNavigation] = useState(() => ({
    route: parseHashRoute(window.location.hash),
    restoration: 0,
  }))
  const observedFragment = useRef(window.location.hash)

  useEffect(() => {
    function restoreLocation() {
      // A real traversal is a new restoration even when its applied route
      // equals the previous one. Drafts belong to the observed history entry.
      const fragment = window.location.hash
      observedFragment.current = fragment
      const next = parseHashRoute(fragment)
      setNavigation(previous => ({ route: next, restoration: previous.restoration + 1 }))
    }
    function readHashChange() {
      // Browser traversal dispatches popstate before the paired hashchange.
      // A direct fragment edit without popstate still restores the view.
      if (window.location.hash !== observedFragment.current) restoreLocation()
    }
    function readAppNavigation() {
      const fragment = window.location.hash
      observedFragment.current = fragment
      const next = parseHashRoute(fragment)
      setNavigation(previous => formatHashRoute(previous.route) === formatHashRoute(next)
        ? previous
        : { ...previous, route: next })
    }
    window.addEventListener('popstate', restoreLocation)
    window.addEventListener('hashchange', readHashChange)
    window.addEventListener(appNavigationEvent, readAppNavigation)
    readHashChange()
    return () => {
      window.removeEventListener('popstate', restoreLocation)
      window.removeEventListener('hashchange', readHashChange)
      window.removeEventListener(appNavigationEvent, readAppNavigation)
    }
  }, [])

  const navigate = useCallback((update: NavigationUpdate) => {
    // The URL is the synchronous source of truth even while React is
    // scheduling a restoration. Derive partial updates from that route.
    const current = parseHashRoute(window.location.hash)
    const next = typeof update === 'function' ? update(current) : update
    const canonical = parseHashRoute(formatHashRoute(next))
    const hash = formatHashRoute(canonical)
    if (formatHashRoute(current) === hash) return

    // pushState changes only this fragment and does not emit the native
    // restoration events. Notify all mounted navigation consumers explicitly.
    window.history.pushState(null, '', hash)
    observedFragment.current = hash
    setNavigation(previous => ({ ...previous, route: canonical }))
    window.dispatchEvent(new Event(appNavigationEvent))
  }, [])
  return { ...navigation, navigate }
}
