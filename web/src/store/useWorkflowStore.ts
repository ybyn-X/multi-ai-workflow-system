import { create } from 'zustand'
import { ApiError, api, readEvents } from '../api/client'
import type { Decision, Graph, JsonMap, Run, RunEvent, RunSummary, Step, Workflow } from '../api/client'

interface WorkflowStore {
  workflows: Workflow[]
  workflow: Workflow | null
  graph: Graph | null
  history: RunSummary[]
  run: Run | null
  steps: Step[]
  events: RunEvent[]
  busy: boolean
  error: string | null
  initialize(): Promise<void>
  selectWorkflow(id: string): Promise<void>
  selectRun(id: string): Promise<void>
  newRun(): Promise<void>
  start(inputs: JsonMap): Promise<void>
  resume(decision: Decision): Promise<void>
  replay(checkpointId: string, overrides?: JsonMap): Promise<void>
  reload(): Promise<void>
  clearError(): void
}

const blankRun = () => ({ run: null, events: [], steps: [] })
const message = (error: unknown) => error instanceof Error ? error.message : String(error)
const reconnecting = '与运行的连接中断，正在重新连接。'

function pause(ms: number, signal: AbortSignal) {
  return new Promise<void>(resolve => {
    function finish() {
      clearTimeout(timer)
      signal.removeEventListener('abort', finish)
      resolve()
    }
    const timer = setTimeout(finish, ms)
    if (signal.aborted) finish()
    else signal.addEventListener('abort', finish, { once: true })
  })
}

// Update the inspector while a node is running. The server provides canonical
// snapshots for interrupted nodes, replay and the final run detail at stream EOF.
function liveSteps(previous: Step[], batch: RunEvent[]): Step[] {
  let steps = previous
  for (const event of batch) {
    if (!['node_start', 'node_end', 'node_error'].includes(event.type)) continue
    const data = event.data
    if (typeof data.checkpoint_id !== 'string' || typeof data.node_id !== 'string') continue
    const index = steps.findIndex(s => s.checkpoint_id === data.checkpoint_id && s.node_id === data.node_id)
    const step = index >= 0 ? { ...steps[index] } : {
      node_id: data.node_id, checkpoint_id: data.checkpoint_id, parent_id: null,
      workflow_id: String(data.workflow_id), namespace: String(data.namespace ?? ''),
      started_at: String(data.timestamp), duration_ms: null, status: 'running',
      input_snapshot: {}, output_snapshot: {}, error: null,
    } as Step
    if (data.input_snapshot) step.input_snapshot = data.input_snapshot as JsonMap
    if (event.type !== 'node_start') {
      step.status = event.type === 'node_end' ? 'completed' : 'failed'
      step.output_snapshot = (data.output_snapshot ?? data.output ?? {}) as JsonMap
      step.error = (data.traceback ?? data.error ?? null) as string | null
      step.duration_ms = typeof data.duration_ms === 'number' ? data.duration_ms : null
    }
    if (steps === previous) steps = [...previous]
    if (index < 0) steps.push(step)
    else steps[index] = step
  }
  return steps
}

export const useWorkflowStore = create<WorkflowStore>((set, get) => {
  let version = 0
  let connection: AbortController | undefined

  function begin() {
    connection?.abort()
    set({ busy: true, error: null })
    return ++version
  }

  function failed(token: number, error: unknown) {
    if (token === version) set({ error: message(error), busy: false })
  }

  async function follow(runId: string, token: number) {
    if (token !== version) return
    connection?.abort()
    connection = new AbortController()
    const signal = connection.signal
    let cursor = get().events.at(-1)?.id ?? 0
    let delay = 300
    while (!signal.aborted) {
      try {
        await readEvents(runId, cursor, signal, batch => {
          if (signal.aborted) return
          const fresh = batch.filter(entry => entry.id > cursor)
          if (!fresh.length) return
          cursor = fresh[fresh.length - 1].id
          delay = 300
          const state = get()
          const latest = [...fresh].reverse().find(e => e.type === 'node_start')
          const run = state.run?.status === 'running' && typeof latest?.data.node_id === 'string'
            ? { ...state.run, current_node: latest.data.node_id } : state.run
          set({ run, steps: liveSteps(state.steps, fresh), events: [...state.events, ...fresh],
                error: state.error === reconnecting ? null : state.error })
        })
        const [run, steps] = await Promise.all([api.run(runId, signal), api.checkpoints(runId, signal)])
        const history = await api.listRuns(run.workflow_id)
        if (signal.aborted) return
        set({ run, steps, history, error: get().error === reconnecting ? null : get().error })
        if (run.status !== 'running') return
      } catch (error) {
        if (signal.aborted) return
        if (error instanceof ApiError && error.status < 500 && error.status !== 429) {
          set({ error: error.message })
          return
        }
        set({ error: reconnecting })
        delay = Math.min(delay * 2, 5000)
      }
      await pause(delay, signal)
    }
  }

  async function showRun(runId: string, token: number, keepEvents = false) {
    const [run, steps] = await Promise.all([api.run(runId), api.checkpoints(runId)])
    if (token !== version) return
    const workflow = get().workflows.find(w => w.id === run.workflow_id) ?? null
    const sameWorkflow = workflow?.id === get().workflow?.id
    const [history, graph] = await Promise.all([
      api.listRuns(run.workflow_id), sameWorkflow && get().graph ? get().graph : api.graph(run.workflow_id),
    ])
    if (token !== version) return
    set({ workflow, run, steps, history, graph, events: keepEvents ? get().events : [], busy: false })
    void follow(runId, token)
  }

  async function changeRun(post: () => Promise<{ run_id: string }>, keepEvents = false) {
    if (get().busy) return
    const token = begin()
    try {
      const result = await post()
      if (token === version) await showRun(result.run_id, token, keepEvents)
    } catch (error) {
      failed(token, error)
      const run = get().run
      if (token === version && run?.status === 'running') void follow(run.run_id, token)
    }
  }

  return {
    workflows: [], workflow: null, graph: null, history: [], ...blankRun(), busy: false, error: null,
    clearError: () => set({ error: null }),
    async initialize() {
      if (get().workflow || get().busy) return
      const token = begin()
      try {
        const workflows = await api.workflows()
        if (token !== version) return
        set({ workflows, busy: false })
        if (workflows.length) await get().selectWorkflow(workflows[0].id)
      } catch (error) { failed(token, error) }
    },
    async selectWorkflow(id) {
      const token = begin()
      const workflow = get().workflows.find(w => w.id === id) ?? null
      set({ workflow, graph: null, history: [], ...blankRun() })
      try {
        const [graph, history] = await Promise.all([api.graph(id), api.listRuns(id)])
        if (version === token) set({ graph, history, busy: false })
      } catch (error) { failed(token, error) }
    },
    async selectRun(id) {
      const token = begin()
      set(blankRun())
      try { await showRun(id, token) } catch (error) { failed(token, error) }
    },
    async newRun() {
      begin()
      set({ ...blankRun(), busy: false })
    },
    async start(inputs) {
      const wf = get().workflow
      if (wf) await changeRun(() => api.create(wf.id, inputs))
    },
    async resume(decision) {
      const run = get().run
      if (run) await changeRun(() => api.resume(run.run_id, decision), true)
    },
    async replay(checkpointId, overrides = {}) {
      const run = get().run
      if (run) await changeRun(() => api.replay(run.run_id, checkpointId, overrides))
    },
    async reload() {
      if (get().busy) return
      const token = begin()
      try {
        const result = await api.reload()
        if (result.errors.length) throw new Error(result.errors.join('\n'))
        const workflows = await api.workflows()
        if (token !== version) return
        set({ workflows })
        const workflow = workflows.find(w => w.id === get().workflow?.id)
        if (!workflow) {
          if (workflows.length) await get().selectWorkflow(workflows[0].id)
          else set({ workflow: null, graph: null, history: [], ...blankRun(), busy: false })
          return
        }
        const [graph, history] = await Promise.all([api.graph(workflow.id), api.listRuns(workflow.id)])
        if (token === version) set({ workflow, graph, history, busy: false })
      } catch (error) { failed(token, error) }
      const run = get().run
      if (token === version && run) void follow(run.run_id, token)
    },
  }
})
