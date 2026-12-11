import { useState } from 'react'
import { Check, PencilLine, ShieldCheck, X } from 'lucide-react'
import type { Approval, Decision, JsonMap } from '../api/client'

type Props = {
  approval: Approval
  busy: boolean
  onResume: (decision: Decision) => Promise<void>
}

function display(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value ?? null, null, 2)
}

export default function HitlCard({ approval, busy, onResume }: Props) {
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries(approval.editable_fields.map(key => [key, display(approval.current_values[key])])),
  )
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const disabled = busy || submitting
  const changed = approval.editable_fields.some(key => values[key] !== display(approval.current_values[key]))

  async function submit(action: Decision['action']) {
    setError('')
    const edits: JsonMap = {}
    if (action === 'edit') {
      for (const key of approval.editable_fields) {
        const original = approval.current_values[key]
        if (values[key] === display(original)) continue
        try {
          if (typeof original === 'string') edits[key] = values[key]
          else edits[key] = JSON.parse(values[key])
        } catch {
          setError(`${key} 需要有效的 JSON 值。`)
          return
        }
      }
    }
    setSubmitting(true)
    try {
      await onResume(action === 'edit' ? { action, edits } : { action })
    } catch (err) {
      setError(err instanceof Error ? err.message : '提交审批失败。')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <section className="fp-approval" aria-label="人工审批">
      <div className="fp-approval-header"><ShieldCheck size={19} /><h3>{approval.title}</h3></div>
      {approval.description && <p>{approval.description}</p>}
      {approval.editable_fields.map(key => (
        <label key={key} className="fp-field">
          <span>{key}</span>
          <textarea className="fp-code-input" value={values[key]} disabled={disabled} spellCheck={false}
            rows={Math.max(3, Math.min(8, values[key].split('\n').length + 1))}
            onChange={event => setValues({ ...values, [key]: event.target.value })} />
        </label>
      ))}
      {error && <p role="alert" className="fp-error">{error}</p>}
      <div className="fp-approval-actions">
        <button type="button" className={changed ? 'fp-button' : 'fp-button fp-primary'} disabled={disabled || changed}
          onClick={() => void submit('approve')}><Check size={15} />批准继续</button>
        {approval.editable_fields.length > 0 && <button type="button"
          className={changed ? 'fp-button fp-primary' : 'fp-button'} disabled={disabled || !changed}
          onClick={() => void submit('edit')}><PencilLine size={14} />保存修改并继续</button>}
        <button type="button" className="fp-button fp-reject" disabled={disabled}
          onClick={() => void submit('reject')}><X size={15} />拒绝终止</button>
      </div>
    </section>
  )
}
