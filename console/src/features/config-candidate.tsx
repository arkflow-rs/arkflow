import { useRef, useState } from 'react'
import { toast } from 'sonner'
import { hubCandidateBody } from '../api'
import { useT } from '../i18n'

// A Hub candidate lives in this editor only; the global draft API belongs to standalone mode.
// File reads are local. Never use a previously selected node's file or the redacted snapshot.
export function HubCandidateActions({
  disabled,
  title,
  onCreate,
}: {
  disabled: boolean
  title?: string
  onCreate: (yaml: string) => void
}) {
  const t = useT()
  const input = useRef<HTMLInputElement>(null)
  const [reading, setReading] = useState(false)
  const load = async (source: HTMLInputElement) => {
    const file = source.files?.[0]
    source.value = ''
    if (!file || disabled || reading) return
    if (file.size > 1024 * 1024) {
      toast.error(t('config.fileTooLarge'))
      return
    }
    setReading(true)
    try {
      const yaml = await file.text()
      // The control unmounts when the node changes or a proposal opens.
      if (input.current !== source || source.disabled) return
      if (!yaml.trim() || yaml.includes('\0')) {
        toast.error(t('config.invalidFile'))
        return
      }
      if (hubCandidateBody({ format: 'yaml', content: yaml }) === undefined) {
        toast.error(t('config.requestTooLarge'))
        return
      }
      onCreate(yaml)
    } catch {
      if (input.current === source) toast.error(t('config.invalidFile'))
    } finally {
      setReading(false)
    }
  }
  return (
    <>
      <button type="button" disabled={disabled || reading} title={title} onClick={() => onCreate('')}>
        {t('config.newCandidate')}
      </button>
      <input
        hidden
        type="file"
        ref={input}
        aria-label={t('config.importYaml')}
        accept=".yaml,.yml"
        disabled={disabled}
        onChange={(event) => void load(event.currentTarget)}
      />
      <button
        type="button"
        disabled={disabled || reading}
        title={title}
        onClick={() => input.current?.click()}
      >
        {reading ? t('common.loading') : t('config.importYaml')}
      </button>
    </>
  )
}
