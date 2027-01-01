import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { Components } from './components'
import { ComponentFieldGuide } from './component-field-guide'
import { LocaleProvider, LOCALE_STORAGE_KEY } from '../i18n'

// Registry-shaped, local fixture; no broker or node access.
const schema = {
  type: 'object',
  required: ['topic'],
  properties: {
    topic: { type: 'string', description: 'Topic to read' },
    qos: { type: 'integer', enum: [0, 1, 2], default: 0 },
    tls: {
      type: 'object',
      required: ['enabled'],
      properties: {
        enabled: { type: 'boolean', default: false, description: 'Use TLS' },
        cert: { type: ['string', 'null'], default: null },
      },
    },
    points: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          kind: { type: 'string', enum: ['coil', 'holding'] },
          inner: { type: 'object', properties: { deep: { type: 'string' } } },
        },
      },
    },
  },
}
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  localStorage.removeItem(LOCALE_STORAGE_KEY)
})

describe('component field guide', () => {
  it.each([
    {
      locale: 'en',
      allowed: 'Allowed values',
      noDefault: 'No declared default',
      required: 'Required in parent',
      raw: 'Configuration schema',
      fields: 'Fields',
      def: 'Default',
    },
    {
      locale: 'zh',
      allowed: '可选值',
      noDefault: '未声明默认值',
      required: '父对象内必填',
      raw: '配置模式',
      fields: '字段',
      def: '默认值',
    },
  ])('renders registry metadata and retains the complete raw schema in $locale', async (l) => {
    localStorage.setItem(LOCALE_STORAGE_KEY, l.locale)
    const fetch = vi.fn(async () => ({
      ok: true,
      json: async () => [{ kind: 'input', name: 'example-input', schema }],
    }))
    vi.stubGlobal('fetch', fetch)
    render(
      <LocaleProvider>
        <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
          <Components onError={vi.fn()} />
        </QueryClientProvider>
      </LocaleProvider>,
    )
    expect(await screen.findByText(l.fields + ' · 4')).toBeVisible()
    const term = (name: string) => screen.getByText(name, { selector: 'dt > code' }).closest('dt')!
    const description = (name: string) => term(name).nextElementSibling!
    expect(description('topic')).toHaveTextContent('Topic to read')
    expect(description('topic')).toHaveTextContent(l.noDefault)
    expect(description('qos')).toHaveTextContent(l.def + ': 0')
    expect(description('qos')).toHaveTextContent(l.allowed + ': 0, 1, 2')
    expect(term('tls.enabled')).toHaveTextContent(l.required)
    expect(description('tls.enabled')).toHaveTextContent('Use TLS')
    expect(description('tls.enabled')).toHaveTextContent(l.def + ': false')
    expect(description('tls.cert')).toHaveTextContent(l.def + ': null')
    expect(term('tls.cert')).toHaveTextContent('string | null')
    expect(description('points[].kind')).toHaveTextContent('"coil", "holding"')
    expect(screen.queryByText('points[].inner.deep', { selector: 'code' })).not.toBeInTheDocument()
    const raw = screen.getByText(l.raw, { selector: 'summary' })
    fireEvent.click(raw)
    const pre = raw.parentElement!.querySelector('pre')!
    expect(pre).toBeVisible()
    expect(JSON.parse(pre.textContent!)).toEqual(schema)
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it.each([
    { locale: 'en', min: 'Minimum', max: 'Maximum' },
    { locale: 'zh', min: '最小值', max: '最大值' },
  ])('shows only numeric bounds declared by the registry in $locale', ({ locale, min, max }) => {
    localStorage.setItem(LOCALE_STORAGE_KEY, locale)
    // batch.count and amqp09.prefetch_count have these inclusive bounds in the registry.
    render(
      <LocaleProvider>
        <ComponentFieldGuide
          schema={{
            properties: {
              count: { type: 'integer', minimum: 1 },
              prefetch_count: { type: 'integer', minimum: 0, maximum: 65535 },
              queue: { type: 'string' },
            },
          }}
        />
      </LocaleProvider>,
    )
    const metadata = (name: string) =>
      screen.getByText(name, { selector: 'dt > code' }).closest('dt')!.nextElementSibling!
    expect(metadata('count')).toHaveTextContent(min + ': 1')
    expect(metadata('prefetch_count')).toHaveTextContent(min + ': 0')
    expect(metadata('prefetch_count')).toHaveTextContent(max + ': 65535')
    expect(metadata('count')).not.toHaveTextContent(max)
    expect(metadata('queue')).not.toHaveTextContent(min)
    expect(metadata('queue')).not.toHaveTextContent(max)
  })

  it.each([
    {},
    null,
    { oneOf: [{ type: 'object', properties: { option: { type: 'string' } } }] },
    { properties: [] },
  ])('does not invent fields for empty or alternative schemas', (s) => {
    const { container } = render(<ComponentFieldGuide schema={s} />)
    expect(container).toBeEmptyDOMElement()
  })
})

it.each([
  { locale: 'en', buffer: 'buffer', codec: 'codec', temporary: 'temporary' },
  { locale: 'zh', buffer: '缓冲区', codec: '编解码器', temporary: '临时存储' },
])('can browse every registered kind outside the Job palette in $locale', async (l) => {
  localStorage.setItem(LOCALE_STORAGE_KEY, l.locale)
  const rows = [
    { kind: 'buffer', name: 'session_window' },
    { kind: 'codec', name: 'debezium_json' },
    { kind: 'temporary', name: 'redis' },
  ]
  vi.stubGlobal(
    'fetch',
    vi.fn(async () => ({ ok: true, json: async () => rows })),
  )
  render(
    <LocaleProvider>
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <Components onError={vi.fn()} />
      </QueryClientProvider>
    </LocaleProvider>,
  )
  for (const [label, entry] of [
    [l.buffer, 'session_window'],
    [l.codec, 'debezium_json'],
    [l.temporary, 'redis'],
  ]) {
    fireEvent.click(await screen.findByRole('tab', { name: label }))
    expect(await screen.findByRole('heading', { name: entry })).toBeVisible()
  }
})
