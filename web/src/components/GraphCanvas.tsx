import { useMemo, useState } from 'react'
import {
  Background, BackgroundVariant, BaseEdge, Handle, MarkerType, Panel, Position,
  ReactFlow, ReactFlowProvider, useReactFlow,
  type Edge, type EdgeProps, type Node, type NodeProps,
} from '@xyflow/react'
import dagre from 'dagre'
import { Braces, Check, Circle, CircleAlert, Code2, GitFork, Layers3, Maximize, Minus, Plus, ScanLine, ShieldCheck, Sparkles } from 'lucide-react'
import '@xyflow/react/dist/style.css'
import './graph.css'
import type { Graph, GraphNode, Run, RunEvent, Step } from '../api/client'

type Phase = 'pending' | 'running' | 'interrupted' | 'completed' | 'failed'
type Point = { x: number; y: number }
type CanvasNode = Node<{ node?: GraphNode; terminal?: string; phase: Phase }, 'workflow'>
type CanvasEdge = Edge<{ points: Point[]; caption?: string }, 'route'>
const phaseText: Record<Phase, string> = { pending: '待执行', running: '执行中', interrupted: '待审批', completed: '已完成', failed: '失败' }
export const nodeTypesText = { agent: 'Agent', python: 'Python', subgraph: 'Subgraph' }
export const nodeIcons = { agent: Sparkles, python: Code2, subgraph: Layers3 }

function WorkflowNode({ data, selected }: NodeProps<CanvasNode>) {
  const node = data.node
  const ports = <>
    <Handle type="target" position={Position.Top} isConnectable={false} />
    <Handle type="source" position={Position.Bottom} isConnectable={false} />
  </>
  if (!node) return <div className="fp-terminal">{ports}<span />{data.terminal}</div>
  const Icon = nodeIcons[node.type]
  let status = <Circle size={11} />
  if (data.phase === 'completed') status = <Check size={13} />
  if (data.phase === 'failed') status = <CircleAlert size={13} />
  if (data.phase === 'interrupted') status = <ShieldCheck size={13} />
  return <div className={`fp-flow-node fp-type-${node.type} fp-phase-${data.phase} ${selected ? 'is-selected' : ''}`}
    title={`${node.name || node.id} · ${phaseText[data.phase]}`}>
    {ports}<div className="fp-node-icon"><Icon size={18} strokeWidth={1.8} /></div>
    <div className="fp-node-copy"><strong>{node.name || node.id}</strong><small>{nodeTypesText[node.type]}{node.hitl && <span><ShieldCheck size={10} />审批</span>}</small></div>
    <span className="fp-phase-symbol" aria-label={phaseText[data.phase]}>{status}</span>
  </div>
}

// Dagre supplies separate paths for forward, return, and conditional edges.
function RouteEdge({ id, data, markerEnd }: EdgeProps<CanvasEdge>) {
  if (!data?.points.length) return null
  const [first, ...rest] = data.points
  const path = `M ${first.x} ${first.y}` + rest.map(p => ` L ${p.x} ${p.y}`).join('')
  return <g><title>{data.caption || '顺序执行'}</title><BaseEdge id={id} path={path} markerEnd={markerEnd} /></g>
}

const nodeTypes = { workflow: WorkflowNode }
const edgeTypes = { route: RouteEdge }

function layout(graph: Graph) {
  const g = new dagre.graphlib.Graph({ multigraph: true })
  g.setGraph({ rankdir: 'TB', nodesep: 24, ranksep: 23, edgesep: 14, marginx: 10, marginy: 8 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const node of graph.nodes) g.setNode(node.id, { width: 216, height: 49 })
  g.setNode('__start__', { width: 62, height: 22 })
  g.setNode('__end__', { width: 62, height: 22 })
  const links = [{ source: '__start__', target: graph.entry_point, label: '' }, ...graph.edges]
  links.forEach((edge, i) => g.setEdge(edge.source, edge.target, {}, String(i)))
  dagre.layout(g)
  const definitions = new Map(graph.nodes.map(node => [node.id, node]))
  const nodes: CanvasNode[] = g.nodes().map(id => {
    const position = g.node(id)
    const node = definitions.get(id)
    return {
      id, type: 'workflow', width: position.width, height: position.height,
      position: { x: position.x - position.width / 2, y: position.y - position.height / 2 },
      selectable: Boolean(node), focusable: Boolean(node), ariaLabel: node?.name || id,
      data: { node, terminal: id === '__start__' ? '开始' : '结束', phase: 'pending' },
    }
  })
  const edges: CanvasEdge[] = links.map((link, i) => ({
    id: `edge-${i}`, source: link.source, target: link.target, type: 'route',
    markerEnd: { type: MarkerType.ArrowClosed, color: '#a7a9c4', width: 12, height: 12 },
    data: { points: g.edge({ v: link.source, w: link.target, name: String(i) }).points, caption: link.label },
  }))
  return { nodes, edges }
}

function phases(graph: Graph, run: Run | null, steps: Step[], events: RunEvent[]) {
  const result: Record<string, Phase> = {}
  if (!run) return result
  for (const step of steps) {
    if (step.namespace) continue
    if (step.status === 'waiting_approval') result[step.node_id] = 'interrupted'
    else if (step.status === 'running' || step.status === 'completed' || step.status === 'failed') result[step.node_id] = step.status
  }
  for (const { type, data } of events) {
    if (data.namespace || typeof data.node_id !== 'string') continue
    if (type === 'node_start') result[data.node_id] = 'running'
    if (type === 'node_end') result[data.node_id] = 'completed'
    if (type === 'run_error' || type === 'node_error') result[data.node_id] = 'failed'
  }
  const approval = run.pending_interrupt
  if (run.status === 'waiting_approval' && approval) {
    const child = [...steps].reverse().find(step => step.namespace && step.node_id === approval.node_id && step.status === 'waiting_approval')
    const owner = child?.namespace.split(':')[0]
      || graph.nodes.find(node => node.workflow_ref && node.workflow_ref === approval.workflow_id)?.id
    result[owner || approval.node_id] = 'interrupted'
  } else if (run.current_node && run.status === 'failed') result[run.current_node] = 'failed'
  return result
}

function ZoomControls() {
  const view = useReactFlow()
  return <Panel position="bottom-left" className="fp-zoom">
    <button type="button" title="缩小" aria-label="缩小" onClick={() => void view.zoomOut({ duration: 150 })}><Minus size={14} /></button>
    <button type="button" title="放大" aria-label="放大" onClick={() => void view.zoomIn({ duration: 150 })}><Plus size={14} /></button>
    <button type="button" title="适应画布" aria-label="适应画布" onClick={() => void view.fitView({ padding: 0.12, duration: 200, maxZoom: 1.1 })}><Maximize size={13} /></button>
  </Panel>
}

type Props = {
  graph: Graph; run: Run | null; steps: Step[]; events: RunEvent[]
  selected: string | null; onSelect: (nodeId: string) => void
}

export default function GraphCanvas({ graph, run, steps, events, selected, onSelect }: Props) {
  const [view, setView] = useState<'graph' | 'yaml'>('graph')
  const topology = useMemo(() => layout(graph), [graph])
  const nodes = useMemo(() => {
    const states = phases(graph, run, steps, events)
    return topology.nodes.map(node => ({ ...node, selected: node.id === selected,
      data: { ...node.data, phase: states[node.id] || 'pending' as Phase } }))
  }, [topology, graph, run, steps, events, selected])
  return <section className="fp-graph" aria-label="工作流拓扑">
    <header className="fp-section-header"><h2><GitFork size={17} />工作流拓扑</h2>
      <div className="fp-toggle" aria-label="拓扑视图">
        <button type="button" aria-pressed={view === 'graph'} onClick={() => setView('graph')}><ScanLine size={13} />画布</button>
        <button type="button" aria-pressed={view === 'yaml'} onClick={() => setView('yaml')}><Braces size={13} />YAML</button>
      </div></header>
    {view === 'yaml' ? <pre className="fp-yaml">{graph.yaml_source}</pre> :
      <div className="fp-graph-area"><ReactFlowProvider key={graph.yaml_source}><ReactFlow<CanvasNode, CanvasEdge>
        nodes={nodes} edges={topology.edges} nodeTypes={nodeTypes} edgeTypes={edgeTypes}
        fitView fitViewOptions={{ padding: 0.12, maxZoom: 1.1 }} minZoom={0.12} maxZoom={2.25}
        nodesDraggable={false} nodesConnectable={false} edgesFocusable={false} deleteKeyCode={null}
        onNodeClick={(_, node) => { if (node.data.node) onSelect(node.id) }}
        proOptions={{ hideAttribution: true }}>
        <Background variant={BackgroundVariant.Dots} gap={16} size={1} color="#d5d5e1" />
        <Panel position="top-left" className="fp-canvas-count">{graph.nodes.length} 个节点</Panel>
        <ZoomControls />
      </ReactFlow></ReactFlowProvider></div>}
  </section>
}
