import { useState } from 'react'
import { ChevronDown, Clock3, Crosshair, FileJson2, ListTree, RotateCcw, SlidersHorizontal } from 'lucide-react'
import type { GraphNode, JsonMap, Step } from '../api/client'
import { nodeIcons, nodeTypesText } from './GraphCanvas'

type Props = {
  node: GraphNode | null; steps: Step[]; busy: boolean
  onReplay: (checkpointId: string, overrides: JsonMap) => Promise<void>
}
const statuses: Record<string, string> = {
  running: '执行中', waiting_approval: '待审批', completed: '已完成', failed: '失败', rejected: '已拒绝',
}
type Tab = 'input' | 'output' | 'error'
const tabText: Record<Tab, string> = { input: '输入快照', output: '输出快照', error: '错误' }

function InspectorBody({ node, steps, busy, onReplay }: Props & { node: GraphNode }) {
  const [tab, setTab] = useState<Tab>('input')
  const [choice, setChoice] = useState('')
  const [editing, setEditing] = useState(false)
  const [json, setJson] = useState('{}')
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const candidates = steps.filter(step => (!step.namespace && step.node_id === node.id)
    || (node.type === 'subgraph' && step.namespace?.startsWith(node.id + ':')))
  const own = candidates.filter(step => !step.namespace)
  const recordKey = (item: Step) => `${item.checkpoint_id}/${item.node_id}`
  const step = candidates.find(item => recordKey(item) === choice)
    ?? own[own.length - 1] ?? candidates[candidates.length - 1]
  const Icon = nodeIcons[node.type]
  async function replay() {
    if (!step || submitting) return
    let overrides: JsonMap = {}
    if (editing && json.trim()) {
      try {
        const value: unknown = JSON.parse(json)
        if (value === null || typeof value !== 'object' || Array.isArray(value)) throw Error()
        overrides = value as JsonMap
      } catch {
        setError('状态覆盖需要填写 JSON 对象。')
        return
      }
    }
    setError('')
    setSubmitting(true)
    try { await onReplay(step.checkpoint_id, overrides) }
    catch (cause) { setError(cause instanceof Error ? cause.message : '重跑失败，请重新选择检查点。') }
    finally { setSubmitting(false) }
  }

  return <div className="fp-inspect-body">
    <div className={`fp-inspect-node fp-type-${node.type}`}>
      <span className="fp-node-icon"><Icon size={16} /></span>
      <div><strong>{node.name || node.id}</strong><code>{node.id}</code></div>
      <span className="fp-kind">{nodeTypesText[node.type]}</span>
    </div>
    {!step ? <p className="fp-inspect-note"><Clock3 size={14} />该节点尚无运行快照</p> : <>
      <div className="fp-step-meta">
        <span>{statuses[step.status] || step.status}</span>
        {step.duration_ms !== null && <span><Clock3 size={12} />{step.duration_ms} ms</span>}
        {candidates.length > 1 && <label className="fp-step-picker"><select aria-label="选择节点执行记录" value={recordKey(step)}
          onChange={e => { setChoice(e.target.value); setError(''); setJson('{}') }}>
          {candidates.map((item, index) => <option key={recordKey(item)} value={recordKey(item)}>
            {item.namespace ? item.node_id : node.name || node.id} · {index + 1}
          </option>)}
        </select><ChevronDown size={11} /></label>}
      </div>
      <div className="fp-snap-tabs" role="tablist" aria-label="节点快照">
        {(Object.keys(tabText) as Tab[]).filter(id => id !== 'error' || step.error).map(id =>
          <button type="button" key={id} role="tab" aria-selected={id === tab} onClick={() => setTab(id)}>{tabText[id]}</button>)}
      </div>
      <pre className="fp-snapshot" role="tabpanel" tabIndex={0}>
        {tab === 'error' && step.error ? step.error : JSON.stringify(tab === 'output' ? step.output_snapshot : step.input_snapshot, null, 2)}
      </pre>
      <div className="fp-replay-actions">
        <button type="button" className="fp-edit-overrides" aria-expanded={editing}
          onClick={() => { setEditing(!editing); setError('') }}><SlidersHorizontal size={13} />状态覆盖</button>
        <button type="button" className="fp-replay" disabled={busy || submitting}
          onClick={() => void replay()}><RotateCcw size={13} />{submitting ? '正在启动…' : '从此节点重跑'}</button>
      </div>
      {editing && <label className="fp-json-label"><FileJson2 size={13} />覆盖字段（JSON）
        <textarea rows={3} spellCheck={false} value={json} onChange={e => { setJson(e.target.value); setError('') }} />
      </label>}
      {error && <p className="fp-inspect-error" role="alert">{error}</p>}
    </>}
  </div>
}

export default function NodeInspector(props: Props) {
  return <section className="fp-inspector" aria-label="节点调试">
    <header className="fp-section-header"><h2><ListTree size={17} />节点调试</h2></header>
    {props.node ? <InspectorBody key={props.node.id} {...props} node={props.node} /> :
      <div className="fp-inspect-empty"><Crosshair size={21} strokeWidth={1.5} /><span>点击画布节点查看执行快照</span></div>}
  </section>
}
