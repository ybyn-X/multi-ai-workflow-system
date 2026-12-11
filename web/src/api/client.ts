export type JsonMap = Record<string, unknown>

export interface InputField {
  name: string
  label: string
  type: 'text' | 'textarea' | 'select' | 'number' | 'checkbox' | 'json'
  required: boolean
  default: unknown
  options: unknown[]
  placeholder: string
}

export interface Workflow {
  id: string
  name: string
  description: string
  version: string
  input_fields: InputField[]
  node_count: number
}

export interface GraphNode {
  id: string
  name: string
  type: 'agent' | 'python' | 'subgraph'
  hitl?: { mode: string; title: string; description: string; editable_fields: string[] } | null
  workflow_ref?: string | null
  agent_ref?: string
  handler?: string
  model?: string
  output_key?: string
}

export interface GraphEdge {
  source: string
  target: string
  label?: string
}

export interface Graph {
  nodes: GraphNode[]
  edges: GraphEdge[]
  yaml_source: string
  entry_point: string
}

export interface Approval {
  workflow_id: string
  node_id: string
  mode: string
  title: string
  description: string
  editable_fields: string[]
  current_values: JsonMap
}

export type RunStatus = 'running' | 'waiting_approval' | 'completed' | 'failed' | 'rejected'

export interface RunSummary {
  run_id: string
  workflow_id: string
  status: RunStatus
  created_at: string
  updated_at: string
  summary: string
}

export interface Run extends RunSummary {
  current_node: string | null
  state: JsonMap
  inputs: JsonMap
  pending_interrupt: Approval | null
  error: string | null
  source_run_id?: string
  resumed_from_checkpoint?: string
}

export interface Decision {
  action: 'approve' | 'reject' | 'edit'
  edits?: JsonMap
  comment?: string
}

export interface RunEvent {
  id: number
  type: string
  data: JsonMap
}

export interface Step {
  checkpoint_id: string
  parent_id: string | null
  node_id: string
  workflow_id: string
  namespace: string
  status: string
  started_at: string
  duration_ms: number | null
  input_snapshot: JsonMap
  output_snapshot: JsonMap
  error: string | null
}

export type Inventory = Record<'models' | 'datasources' | 'tools' | 'agents' | 'shared_nodes', string[]>
type RunReceipt = Pick<RunSummary, 'run_id' | 'workflow_id' | 'status'>

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message) }
}

async function response(path: string, init?: RequestInit) {
  const res = await fetch('/api' + path, init)
  if (res.ok) return res
  const payload = await res.json().catch(() => null)
  const detail = payload?.detail
  const message = typeof detail === 'string' ? detail : Array.isArray(detail)
    ? detail.map(issue => issue.msg).join('，') : res.statusText
  throw new ApiError(res.status, message || `请求失败 (${res.status})`)
}

async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  return (await response(path, { signal })).json()
}

async function post<T>(path: string, body?: unknown): Promise<T> {
  const init: RequestInit = { method: 'POST' }
  if (body !== undefined) {
    init.headers = { 'Content-Type': 'application/json' }
    init.body = JSON.stringify(body)
  }
  return (await response(path, init)).json()
}

const runPath = (id: string) => '/runs/' + encodeURIComponent(id)

export const api = {
  workflows: () => get<Workflow[]>('/workflows'),
  graph: (id: string) => get<Graph>(`/workflows/${encodeURIComponent(id)}/graph`),
  registry: () => get<Inventory>('/registry'),
  reload: () => post<{ reloaded: string[]; errors: string[] }>('/workflows/reload'),
  listRuns: (id: string) => get<RunSummary[]>('/runs?workflow_id=' + encodeURIComponent(id)),
  run: (id: string, signal?: AbortSignal) => get<Run>(runPath(id), signal),
  checkpoints: (id: string, signal?: AbortSignal) => get<Step[]>(runPath(id) + '/checkpoints', signal),
  create: (workflow_id: string, inputs: JsonMap) => post<RunReceipt>('/runs', { workflow_id, inputs }),
  resume: (id: string, decision: Decision) => post<RunReceipt>(runPath(id) + '/resume', decision),
  replay: (id: string, checkpoint_id: string, state_overrides: JsonMap) =>
    post<RunReceipt & { resumed_from_checkpoint: string }>(runPath(id) + '/replay', { checkpoint_id, state_overrides }),
}

function parseFrame(frame: string): RunEvent | null {
  let id = 0
  let type = ''
  const data: string[] = []
  for (const line of frame.split(/\r?\n/)) {
    const colon = line.indexOf(':')
    if (colon <= 0) continue
    const field = line.slice(0, colon)
    const value = line.slice(colon + 1).replace(/^ /, '')
    if (field === 'id') id = Number(value)
    if (field === 'event') type = value
    if (field === 'data') data.push(value)
  }
  if (!Number.isSafeInteger(id) || id <= 0 || !type || !data.length) return null
  return { id, type, data: JSON.parse(data.join('\n')) }
}

/** Consume one connection. The caller chooses whether to reconnect after EOF. */
export async function readEvents(
  id: string, after: number, signal: AbortSignal, receive: (batch: RunEvent[]) => void,
) {
  const res = await response(`${runPath(id)}/stream?after=${after}`, {
    headers: { Accept: 'text/event-stream' }, cache: 'no-store', signal,
  })
  if (!res.body) throw new Error('无法读取事件流。')
  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) return
      buffer += decoder.decode(value, { stream: true })
      const frames = buffer.split(/\r?\n\r?\n/)
      buffer = frames.pop() ?? ''
      const events = frames.map(parseFrame).filter((event): event is RunEvent => event !== null)
      if (events.length) receive(events)
    }
  } finally {
    reader.releaseLock()
  }
}
