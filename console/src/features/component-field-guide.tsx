import { useT } from '../i18n'

// Surface only metadata supplied by the registry. Composed schemas, refs and
// deeper structures stay available in the unchanged raw schema.
function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {}
}

function fieldsOf(schema: unknown) {
  const { properties, required } = record(schema)
  return Object.entries(record(properties)).map(([name, value]) => ({
    name,
    spec: record(value),
    required: Array.isArray(required) && required.includes(name),
  }))
}

function FieldRows({ fields, prefix }: { fields: ReturnType<typeof fieldsOf>; prefix?: string }) {
  const t = useT()
  if (!fields.length) return null
  return (
    <dl className="field-guide">
      {fields.map(({ name, spec, required }) => {
        const type = Array.isArray(spec.type)
          ? spec.type.filter((item) => typeof item === 'string').join(' | ')
          : typeof spec.type === 'string'
            ? spec.type
            : ''
        return (
          <div key={name}>
            <dt>
              <code>
                {prefix}
                {name}
              </code>
              <small>{type || '—'}</small>
              <span>
                {t(required ? (prefix ? 'components.requiredInParent' : 'work.required') : 'work.optional')}
              </span>
            </dt>
            <dd>
              {typeof spec.description === 'string' && spec.description && <p>{spec.description}</p>}
              <div className="field-guide-meta">
                {Array.isArray(spec.enum) && spec.enum.length > 0 && (
                  <span>
                    {t('components.allowedValues')}:{' '}
                    <code>{spec.enum.map((option) => JSON.stringify(option)).join(', ')}</code>
                  </span>
                )}
                {typeof spec.minimum === 'number' && (
                  <span>
                    {t('components.minimum')}: <code>{spec.minimum}</code>
                  </span>
                )}
                {typeof spec.maximum === 'number' && (
                  <span>
                    {t('components.maximum')}: <code>{spec.maximum}</code>
                  </span>
                )}
                {Object.hasOwn(spec, 'default') ? (
                  <span>
                    {t('components.defaultValue')}: <code>{JSON.stringify(spec.default)}</code>
                  </span>
                ) : (
                  <span>{t('components.noDefault')}</span>
                )}
              </div>
              {prefix === undefined && (
                <>
                  <FieldRows fields={fieldsOf(spec)} prefix={`${name}.`} />
                  <FieldRows fields={fieldsOf(spec.items)} prefix={`${name}[].`} />
                </>
              )}
            </dd>
          </div>
        )
      })}
    </dl>
  )
}

export function ComponentFieldGuide({ schema }: { schema: unknown }) {
  const t = useT()
  const fields = fieldsOf(schema)
  if (!fields.length) return null
  return (
    <details open>
      <summary>
        {t('work.fields')} · {fields.length}
      </summary>
      <FieldRows fields={fields} />
    </details>
  )
}
