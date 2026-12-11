import { Archive, ArrowUpRight, Box, ChevronRight, CircleDot, Clock3, GitFork, Layers3, PanelLeftClose, RefreshCw, Workflow } from 'lucide-react'
import type { RunSummary, Workflow as WorkflowInfo } from '../api/client'

const statusText: Record<string,string> = {
  running: '运行中', waiting_approval: '待审批', completed: '已完成', failed: '失败', rejected: '已拒绝'
}

interface Props {
  workflows: WorkflowInfo[]
  active: string | undefined
  history: RunSummary[]
  runId?: string
  busy: boolean
  onWorkflow: (id: string) => void
  onRun: (id: string) => void
  onRegistry: () => void
  onReload: () => void
  onCollapse: () => void
}

export default function Sidebar(props: Props) {
  return <aside className="fp-sidebar" aria-label="项目导航">
    <div className="fp-brand">
      <span className="fp-brand-mark"><GitFork size={21} strokeWidth={2.4}/></span>
      <div><strong>Flowplane</strong><small>个人 AI 工作流</small></div>
      <button className="fp-side-icon" title="收起侧栏" aria-label="收起侧栏" onClick={props.onCollapse}><PanelLeftClose size={17}/></button>
    </div>
    <nav className="fp-workflows" aria-label="工作流目录">
      <div className="fp-side-heading"><Layers3 size={14}/><h2>工作流目录</h2><span>{props.workflows.length}</span></div>
      {props.workflows.map(w => <button key={w.id} className={'fp-nav-item '+(props.active===w.id?'active':'')}
        onClick={()=>props.onWorkflow(w.id)} aria-current={props.active===w.id?'page':undefined}>
        <span className="fp-nav-icon"><Workflow size={17}/></span>
        <span className="fp-nav-label"><strong>{w.name}</strong><small>{w.id}</small></span>
        {props.active===w.id && <ChevronRight size={14}/>}
      </button>)}
    </nav>
    <section className="fp-history">
      <div className="fp-side-heading"><Clock3 size={14}/><h2>运行历史</h2><span>{props.history.length}</span></div>
      <div className="fp-history-scroll">
        {props.history.length===0 && <p className="fp-history-empty"><Archive size={17}/>暂无运行记录</p>}
        {props.history.map(r => <button key={r.run_id} className={'fp-history-item '+(r.run_id===props.runId?'selected':'')}
          onClick={()=>props.onRun(r.run_id)} title={r.summary}>
          <strong>{r.summary || r.run_id}</strong>
          <small><i className={'fp-status-dot '+r.status}/>{statusText[r.status] || r.status}<time>{new Date(r.created_at).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'})}</time></small>
        </button>)}
      </div>
    </section>
    <div className="fp-side-footer">
      <button onClick={props.onRegistry}><Box size={16}/>共享资产<ArrowUpRight size={14}/></button>
      <button onClick={props.onReload} disabled={props.busy}><RefreshCw size={15}/>重新加载工作流</button>
      <div className="fp-local"><CircleDot size={12}/>本地工作空间</div>
    </div>
  </aside>
}
