export interface FrontendUrlAllowlistParseResult {
  urls: string[]
  invalidEntry: string | null
}

export function formatFrontendUrlAllowlist(urls: string[] | null | undefined): string {
  if (!Array.isArray(urls)) {
    return ''
  }
  return urls
    .map((entry) => String(entry || '').trim())
    .filter((entry) => entry.length > 0)
    .join('\n')
}

export function parseFrontendUrlAllowlist(raw: string): FrontendUrlAllowlistParseResult {
  const urls: string[] = []
  const seen = new Set<string>()
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim()
    if (!trimmed) {
      continue
    }
    if (trimmed.includes('#') || trimmed.includes('?') || /\s/.test(trimmed)) {
      return { urls: [], invalidEntry: trimmed }
    }
    let parsed: URL
    try {
      parsed = new URL(trimmed)
    } catch {
      return { urls: [], invalidEntry: trimmed }
    }
    if (
      (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') ||
      !parsed.hostname
    ) {
      return { urls: [], invalidEntry: trimmed }
    }
    const schemeSepIdx = trimmed.indexOf('://')
    const afterScheme =
      schemeSepIdx >= 0 ? trimmed.slice(schemeSepIdx + 3) : ''
    const authority = afterScheme.split(/[/?#]/)[0] || ''
    if (
      !authority ||
      authority.includes('@') ||
      authority.includes('*') ||
      authority.includes('%') ||
      authority.endsWith(':') ||
      parsed.username !== '' ||
      parsed.password !== '' ||
      parsed.search !== '' ||
      parsed.hash !== ''
    ) {
      return { urls: [], invalidEntry: trimmed }
    }
    const normalized = trimmed.replace(/\/+$/, '')
    if (!seen.has(normalized)) {
      seen.add(normalized)
      urls.push(normalized)
    }
  }
  return { urls, invalidEntry: null }
}
