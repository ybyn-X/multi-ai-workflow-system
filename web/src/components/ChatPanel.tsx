import { lazy, Suspense, useEffect, useMemo, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import {
  Activity, Braces, Check, CircleAlert, ClipboardList, Code2,
  FileText, GitFork, Loader2, Play, Plus, Settings2, ShieldCheck, Sparkles, UserRound, Workflow as WorkflowIcon,
} from 'lucide-react'
import type { Decision, Graph, InputField, JsonMap, Run, RunEvent, Workflow } from '../api/client'
import HitlCard from './HitlCard'
import './chat.css'

const ReportMarkdown = lazy(async () => {
  const [{ default: Markdown }, { default: gfm }] = await Promise.all([import('react-markdown'), import('remark-gfm')])
  return { default: ({ text }: { text: string }) => <Markdown remarkPlugins={[gfm]}>{text}</Markdown> }
})

type Props = {
  workflow: Workflow
  graph: Graph | null
  run: Run | null
  events: RunEvent[]
  busy: boolean
  onStart: (inputs: JsonMap) => Promise<void>
  onResume: (decision: Decision) => Promise<void>
  onNew: () => void
}

function readable(value: unknown): string {
  if (typeof value === 'string') return value
  return JSON.stringify(value, null, 2) ?? ''
}

function isMap(value: unknown): value is JsonMap {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function startValue(field: InputField) {
  if (field.type === 'checkbox') return field.default === true ? 'true' : 'false'
  return field.default == null ? '' : readable(field.default)
}

function InputsForm({ workflow, busy, onStart }: Pick<Props, 'workflow' | 'busy' | 'onStart'>) {
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries(workflow.input_fields.map(field => [field.name, startValue(field)])),
  )
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)

  async function submit(event: FormEvent) {
    event.preventDefault()
    setError('')
    const inputs: JsonMap = {}
    for (const field of workflow.input_fields) {
      const raw = values[field.name]
      try {
        if (!raw.trim()) {
          if (field.required) throw new Error(`请填写${field.label}。`)
          continue
        }
        if (field.type === 'checkbox') inputs[field.name] = raw === 'true'
        else if (field.type === 'number') {
          const value = Number(raw)
          if (!Number.isFinite(value)) throw new Error(`请为${field.label}输入有效数字。`)
          inputs[field.name] = value
        } else if (field.type === 'json') {
          try { inputs[field.name] = JSON.parse(raw) }
          catch { throw new Error(`${field.label}需要有效的 JSON。`) }
        } else if (field.type === 'select') {
          inputs[field.name] = field.options?.find(option => readable(option) === raw)
        } else inputs[field.name] = raw
      } catch (err) {
        setError(err instanceof Error ? err.message : '请检查输入。')
        document.getElementById(`workflow-input-${field.name}`)?.focus()
        return
      }
    }
    setSubmitting(true)
    try { await onStart(inputs) }
    catch (err) { setError(err instanceof Error ? err.message : '创建运行失败。') }
    finally { setSubmitting(false) }
  }

  return <form className="fp-form-card" onSubmit={submit}>
    <div className="fp-form-heading"><span className="fp-icon-square"><Settings2 size={18} /></span><h3>运行输入</h3></div>
    <fieldset className="fp-fields" disabled={busy || submitting}>
      {workflow.input_fields.map(field => {
        const id = `workflow-input-${field.name}`
        const title = <span>{field.label}{field.required && <b className="fp-required" aria-label="必填"> *</b>}</span>
        const common = { id, name: field.name, required: field.required, placeholder: field.placeholder || undefined,
          value: values[field.name] }
        const update = (value: string) => setValues(previous => ({ ...previous, [field.name]: value }))
        if (field.type === 'checkbox') return <label key={id} htmlFor={id} className="fp-check-field">
          <input id={id} type="checkbox" name={field.name} checked={values[field.name] === 'true'}
            onChange={e => update(String(e.target.checked))} />{title}
        </label>
        return <label key={id} htmlFor={id} className="fp-field">
          {title}
          {field.type === 'select'
            ? <select {...common} onChange={e => update(e.target.value)}>
              <option value="" disabled={field.required}>请选择</option>
              {field.options?.map((option, i) => <option key={i} value={readable(option)}>{readable(option)}</option>)}
            </select>
            : field.type === 'textarea' || field.type === 'json'
            ? <textarea {...common} rows={4} className={field.type === 'json' ? 'fp-code-input' : ''}
                onChange={e => update(e.target.value)} />
            : <input {...common} type={field.type === 'number' ? 'number' : 'text'} step={field.type === 'number' ? 'any' : undefined}
                onChange={e => update(e.target.value)} />}
        </label>
      })}
    </fieldset>
    {error && <p role="alert" className="fp-error">{error}</p>}
    <div className="fp-form-footer">
      <button type="submit" className="fp-button fp-primary" disabled={busy || submitting}>
        {submitting ? <Loader2 size={16} className="fp-spin" /> : <Play size={15} fill="currentColor" />}启动运行
      </button>
    </div>
  </form>
}

type TimelineRow = {
  id: number; kind: 'node' | 'review' | 'decision'; name: string; timestamp: string;
  status: string; text: string; output?: JsonMap; duration?: number; error?: string
}

function timeline(events: RunEvent[]) {
  const rows: TimelineRow[] = []
  const latest = new Map<string, TimelineRow>()
  for (const event of events) {
    const data = event.data
    const name = String(data.node_id || '')
    const timestamp = String(data.timestamp || '')
    if (event.type === 'interrupt' || event.type === 'approval_decision') {
      const review = event.type === 'interrupt'
      const text = review ? String(data.title || '等待人工审批')
        : data.action === 'edit' ? '已保存修改并继续' : data.action === 'approve' ? '已批准继续' : '已拒绝终止'
      rows.push({ id: event.id, kind: review ? 'review' : 'decision', name, timestamp, text, status: '' })
      continue
    }
    if (!['node_start', 'node_token', 'node_end', 'node_error'].includes(event.type)) continue
    const key = `${data.namespace || ''}/${name}/${data.checkpoint_id || ''}`
    let row = latest.get(key)
    if (!row || (event.type === 'node_start' && row.status !== 'running')) {
      row = { id: event.id, kind: 'node', name, timestamp, status: 'running', text: '' }
      latest.set(key, row)
      rows.push(row)
    }
    if (event.type === 'node_token') row.text += String(data.token ?? '')
    if (event.type === 'node_end') {
      row.status = 'completed'
      row.output = isMap(data.output) ? data.output : undefined
      if (typeof data.duration_ms === 'number') row.duration = data.duration_ms
    }
    if (event.type === 'node_error') {
      row.status = 'failed'
      row.error = String(data.error || '')
    }
  }
  return rows
}

function showTime(value: string) {
  const date = new Date(value)
  return Number.isFinite(date.getTime()) ? date.toLocaleTimeString('zh-CN', { hour12: false }) : ''
}

function TimelineItem({ row, graph }: { row: TimelineRow; graph: Graph | null }) {
  if (row.kind !== 'node') return <li className="fp-audit">
    <ShieldCheck size={14} /><span>{row.text}</span><time>{showTime(row.timestamp)}</time>
  </li>
  const node = graph?.nodes.find(n => n.id === row.name)
  const Icon = node?.type === 'subgraph' ? GitFork : node?.type === 'agent' || row.text ? Sparkles : Code2
  const output = row.output ?? {}
  const keys = Object.keys(output)
  return <li className={`fp-timeline-item fp-${row.status}`}>
    <span className="fp-timeline-icon"><Icon size={15} /></span>
    <div className="fp-item-body">
      <div className="fp-item-heading"><strong>{node?.name || row.name}</strong>
        {row.status === 'completed' && <Check size={13} className="fp-item-check" />}
        {row.status === 'running' && <Loader2 size={13} className="fp-spin" />}
        <time>{showTime(row.timestamp)}</time>
      </div>
      {row.text ? <div className="fp-token">{row.text}</div>
        : keys.length > 0 && !('final_report' in output) && <details className="fp-output">
          <summary><Braces size={12} />{keys.join(' · ')}</summary><pre>{readable(output)}</pre>
        </details>}
      {row.duration !== undefined && <small className="fp-duration">{row.duration} ms</small>}
      {row.error && <p className="fp-error">{row.error}</p>}
    </div>
  </li>
}

const statusLabels: Record<string, string> = {
  running: '执行中', completed: '已完成', waiting_approval: '待审批', rejected: '已拒绝', failed: '执行失败',
}

function RunFeed({ run, graph, workflow, events, busy, onResume }: Pick<Props, 'graph' | 'workflow' | 'events' | 'busy' | 'onResume'> & { run: Run }) {
  const rows = useMemo(() => timeline(events), [events])
  const report = run.state?.final_report
  const pending = run.pending_interrupt
  return <div className="fp-feed">
    <div className="fp-section-title"><Activity size={16} /><h3>执行记录</h3>
      <span className={`fp-run-status fp-status-${run.status}`}>{statusLabels[run.status] || run.status}</span>
    </div>
    <div className="fp-request"><div className="fp-request-heading"><UserRound size={14} />运行输入</div>
      {Object.entries(run.inputs || {}).map(([key, value]) => <p key={key}>
        <span>{workflow.input_fields.find(f => f.name === key)?.label || key}</span>{readable(value)}
      </p>)}
    </div>
    <ol className="fp-timeline" aria-label="执行时间线">
      {rows.map(row => <TimelineItem key={row.id} row={row} graph={graph} />)}
    </ol>
    {run.status === 'waiting_approval' && pending && <HitlCard key={JSON.stringify([pending.node_id, pending.current_values])}
      approval={pending} busy={busy} onResume={onResume} />}
    {run.error && <div role="alert" className="fp-run-error"><CircleAlert size={17} /><p>{run.error}</p></div>}
    {run.status === 'completed' && typeof report === 'string' && report.trim() && <section className="fp-report">
      <div className="fp-section-title"><FileText size={16} /><h3>最终报告</h3></div>
      <div className="fp-markdown"><Suspense fallback={<p>正在排版报告…</p>}>
        <ReportMarkdown text={report} />
      </Suspense></div>
    </section>}
  </div>
}

export default function ChatPanel({ workflow, graph, run, events, busy, onStart, onResume, onNew }: Props) {
  const scroll = useRef<HTMLDivElement>(null)
  const pinned = useRef(true)
  const approvals = graph?.nodes.filter(node => node.hitl).length ?? 0
  const subgraphs = graph?.nodes.filter(node => node.type === 'subgraph').length ?? 0
  useEffect(() => {
    if (scroll.current) scroll.current.scrollTop = 0
    pinned.current = true
  }, [run?.run_id, workflow.id])
  useEffect(() => {
    if (scroll.current && pinned.current && run && ['running', 'waiting_approval'].includes(run.status))
      scroll.current.scrollTop = scroll.current.scrollHeight
  }, [events.length, run?.status])
  return <section className="fp-chat" aria-label="工作流运行工作区">
    <div className="fp-chat-scroll" ref={scroll} onScroll={e => {
      const box = e.currentTarget
      pinned.current = box.scrollHeight - box.scrollTop - box.clientHeight < 90
    }}>
      <header className="fp-workflow-header">
        <div className="fp-title-line">
          <span className="fp-workflow-mark"><WorkflowIcon size={24} strokeWidth={1.7} /></span>
          <span className="fp-workflow-id">{workflow.id}</span>
          {run && <button type="button" className="fp-button fp-new" onClick={onNew}><Plus size={14} />新建运行</button>}
        </div>
        <h2>{workflow.name}</h2>
        <p className="fp-description">{workflow.description}</p>
        <div className="fp-metadata">
          <span>v{workflow.version}</span>
          <span><GitFork size={13} />{workflow.node_count} 个节点</span>
          {approvals > 0 && <span><ShieldCheck size={13} />{approvals} 个审批点</span>}
          {subgraphs > 0 && <span><WorkflowIcon size={13} />{subgraphs} 个子链路</span>}
        </div>
      </header>
      <div className="fp-chat-content">
        {run
          ? <RunFeed key={run.run_id} workflow={workflow} graph={graph} run={run} events={events} busy={busy} onResume={onResume} />
          : <><div className="fp-section-title fp-start-title"><ClipboardList size={16} /><h3>新建运行</h3></div>
              <InputsForm key={JSON.stringify([workflow.id, workflow.input_fields])} workflow={workflow} busy={busy} onStart={onStart} /></>}
      </div>
    </div>
  </section>
}
