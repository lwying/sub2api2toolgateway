import { describe, expect, it } from 'vitest'
import {
  formatFrontendUrlAllowlist,
  parseFrontendUrlAllowlist
} from '../frontendUrlAllowlist'

describe('frontendUrlAllowlist helpers', () => {
  describe('formatFrontendUrlAllowlist', () => {
    it('returns empty string for null, undefined, or empty list', () => {
      expect(formatFrontendUrlAllowlist(null)).toBe('')
      expect(formatFrontendUrlAllowlist(undefined)).toBe('')
      expect(formatFrontendUrlAllowlist([])).toBe('')
    })

    it('trims entries, skips blanks, and joins with newlines', () => {
      expect(
        formatFrontendUrlAllowlist([
          '  https://app.example.com  ',
          '',
          '   ',
          'http://localhost:5173/console'
        ])
      ).toBe('https://app.example.com\nhttp://localhost:5173/console')
    })
  })

  describe('parseFrontendUrlAllowlist', () => {
    it('parses valid http/https origins with ports, paths, IPv4/IPv6, CRLF, and strips trailing slashes', () => {
      const result = parseFrontendUrlAllowlist(
        [
          '',
          '  https://app.example.com/  ',
          'http://localhost:5173///',
          'https://sub.example.com:8443/portal/',
          'http://127.0.0.1:8080',
          'http://[::1]:3000/app/'
        ].join('\r\n')
      )

      expect(result).toEqual({
        urls: [
          'https://app.example.com',
          'http://localhost:5173',
          'https://sub.example.com:8443/portal',
          'http://127.0.0.1:8080',
          'http://[::1]:3000/app'
        ],
        invalidEntry: null
      })
    })

    it('deduplicates entries after trailing-slash normalization while preserving order', () => {
      const result = parseFrontendUrlAllowlist(
        [
          'https://a.example.com/',
          'https://b.example.com',
          'https://a.example.com',
          'https://a.example.com///',
          'https://b.example.com/'
        ].join('\n')
      )

      expect(result).toEqual({
        urls: ['https://a.example.com', 'https://b.example.com'],
        invalidEntry: null
      })
    })

    it('returns empty list for blank or whitespace-only input', () => {
      expect(parseFrontendUrlAllowlist('')).toEqual({ urls: [], invalidEntry: null })
      expect(parseFrontendUrlAllowlist('   \r\n\t\n  ')).toEqual({
        urls: [],
        invalidEntry: null
      })
    })

    it.each([
      ['missing scheme', 'app.example.com'],
      ['unsupported ftp scheme', 'ftp://app.example.com'],
      ['javascript scheme', 'javascript:alert(1)'],
      ['file scheme', 'file:///etc/passwd'],
      ['missing host', 'https://'],
      ['empty authority with path', 'https:///portal'],
      ['query string', 'https://app.example.com?next=/login'],
      ['fragment hash', 'https://app.example.com#section'],
      ['inline whitespace', 'https://a.example.com https://b.example.com'],
      ['whitespace in path', 'https://app.example.com/my app'],
      ['userinfo username', 'https://user@app.example.com'],
      ['userinfo credentials', 'https://user:pass@app.example.com'],
      ['wildcard host', 'https://*.example.com'],
      ['percent-encoded authority', 'https://app%2eexample.com'],
      ['trailing colon without port', 'https://app.example.com:'],
      ['trailing colon with path', 'https://app.example.com:/console'],
      ['non-numeric port', 'https://app.example.com:abc'],
      ['out-of-range port', 'https://app.example.com:70000']
    ])('rejects invalid entry (%s): %s', (_label, invalidLine) => {
      const result = parseFrontendUrlAllowlist(
        `https://valid.example.com\n  ${invalidLine}  \nhttps://after.example.com`
      )
      expect(result).toEqual({
        urls: [],
        invalidEntry: invalidLine
      })
    })
  })
})
