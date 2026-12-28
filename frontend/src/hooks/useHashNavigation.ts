import { useCallback, useEffect, useState } from 'react'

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

const maxInt64 = 9223372036854775807n

export function externalView(source: 'checks'): CheckRunsView
export function externalView(source: 'statuses'): CommitStatusesView
export function externalView(source: 'reviews'): Extract<ExternalView, { source: 'reviews' }>
export function externalView(source: ActivitySource): ExternalView
export function externalView(source: ActivitySource): ExternalView {
  switch (source) {
    case 'checks': return { page: 'external-checks', source, repositoryId: '0', appId: '0', status: '', includeNative: false }
    case 'statuses': return { page: 'external-checks', source, repositoryId: '0', contextName: '', stateFilter: '' }
    case 'reviews': return { page: 'external-checks', source }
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
  const [page, query = '', extra] = hash.slice(2).split('?')
  if (extra !== undefined) return routeForPage('dashboard')
  switch (page) {
    case 'dashboard': case 'failures': case 'labels': return { page }
    case 'external-checks': return parseExternal(new URLSearchParams(query))
    default: return routeForPage('dashboard')
  }
}

export function formatHashRoute(route: NavigationRoute): string {
  const path = '#/' + route.page
  if (route.page !== 'external-checks') return path
  const params = new URLSearchParams()
  if (route.source !== 'checks') params.set('tab', route.source)
  if (route.source !== 'reviews' && route.repositoryId !== '0') params.set('repo', route.repositoryId)
  if (route.source === 'checks') {
    if (route.appId !== '0') params.set('app', route.appId)
    if (route.status) params.set('status', route.status)
    if (route.includeNative) params.set('native', '1')
  }
  if (route.source === 'statuses') {
    if (route.contextName) params.set('context', route.contextName)
    if (route.stateFilter) params.set('state', route.stateFilter)
  }
  const query = params.toString()
  return query ? path + '?' + query : path
}

export function useHashNavigation() {
  const [route, setRoute] = useState(() => parseHashRoute(window.location.hash))
  useEffect(() => {
    function readLocation() {
      const next = parseHashRoute(window.location.hash)
      setRoute(previous => formatHashRoute(previous) === formatHashRoute(next) ? previous : next)
    }
    window.addEventListener('hashchange', readLocation)
    window.addEventListener('popstate', readLocation)
    readLocation()
    return () => {
      window.removeEventListener('hashchange', readLocation)
      window.removeEventListener('popstate', readLocation)
    }
  }, [])

  const navigate = useCallback((next: NavigationRoute) => {
    const canonical = parseHashRoute(formatHashRoute(next))
    const hash = formatHashRoute(canonical)
    if (window.location.hash !== hash) window.location.hash = hash
    setRoute(previous => formatHashRoute(previous) === hash ? previous : canonical)
  }, [])
  return { route, navigate }
}
