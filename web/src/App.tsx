import { useEffect, useRef, useState } from 'react'
import type { CSSProperties, PointerEvent } from 'react'
import { AlertCircle, Boxes, ChevronRight, FolderClosed, Layers3, LoaderCircle, Menu, PanelLeftOpen, X } from 'lucide-react'
import { api, type Graph, type Inventory } from './api/client'
import { useWorkflowStore } from './store/useWorkflowStore'
import Sidebar from './components/Sidebar'
import ChatPanel from './components/ChatPanel'
import GraphCanvas from './components/GraphCanvas'
import NodeInspector from './components/NodeInspector'

const assetNames: Record<string,string> = {
  models: '模型路由', datasources: '数据源', tools: '工具', agents: 'Agent 模板', shared_nodes: '共享程序节点'
}

function relativeScope(namespace:string, path:string[]) {
  const parts=namespace.split('|').filter(Boolean)
  if (!path.every((node, i)=>parts[i]?.split(':')[0]===node)) return null
  return parts.slice(path.length).join('|')
}

function AssetDialog({close}: {close:()=>void}) {
  const ref=useRef<HTMLDialogElement>(null)
  const [assets,setAssets]=useState<Inventory|null>(null)
  const [error,setError]=useState('')
  useEffect(()=>{
    ref.current?.showModal()
    let active=true
    api.registry().then(result=>{if(active) setAssets(result)}).catch(e=>{if(active) setError(String(e))})
    return ()=>{active=false}
  },[])
  return <dialog className="fp-dialog" ref={ref} onClose={close}
    onClick={e=>{if(e.target===ref.current) ref.current?.close()}}>
    <div className="fp-dialog-body">
      <header><Boxes size={22}/><h2>共享资产</h2><button aria-label="关闭共享资产" onClick={()=>ref.current?.close()}><X size={18}/></button></header>
      {error && <p role="alert">{error}</p>}
      {!assets && !error && <p>正在读取注册表…</p>}
      {assets && Object.entries(assets).map(([kind,items])=><section key={kind}>
        <h3>{assetNames[kind] || kind}<small>{items.length}</small></h3>
        <div>{items.map((item:string)=><code key={item}>{item}</code>)}</div>
      </section>)}
    </div>
  </dialog>
}

export default function App() {
  const store=useWorkflowStore()
  const [collapsed,setCollapsed]=useState(false)
  const [mobileNav,setMobileNav]=useState(false)
  const [mobileTab,setMobileTab]=useState('run')
  const [assets,setAssets]=useState(false)
  const [width,setWidth]=useState(460)
  const [selected,setSelected]=useState<string|null>(null)
  const [child,setChild]=useState<{id:string;graph:Graph;path:string[]}|null>(null)
  const [notice,setNotice]=useState('')
  const revision=useRef(0)
  const drag=useRef<{x:number;width:number}|null>(null)
  const graph=child?.graph || store.graph
  const node=graph?.nodes.find(n=>n.id===selected) || null
  const steps=child ? store.steps.flatMap(step=>{
    const namespace=relativeScope(step.namespace,child.path)
    return namespace===null ? [] : [{...step,namespace}]
  }) : store.steps
  const graphEvents=child ? store.events.flatMap(event=>{
    const namespace=relativeScope(String(event.data.namespace || ''),child.path)
    return namespace===null ? [] : [{...event,data:{...event.data,namespace}}]
  }) : store.events
  useEffect(()=>{void store.initialize()},[store.initialize])
  useEffect(()=>{
    revision.current++
    setSelected(null); setChild(null)
  },[store.workflow?.id])
  useEffect(()=>{
    if (!notice) return
    const timer=setTimeout(()=>setNotice(''),2800)
    return ()=>clearTimeout(timer)
  },[notice])
  function resize(e:PointerEvent<HTMLDivElement>) {
    if(drag.current) setWidth(Math.max(420,Math.min(520,drag.current.width+drag.current.x-e.clientX)))
  }
  async function expand(id:string,nodeId:string) {
    const token=++revision.current
    try {
      const view=await api.graph(id)
      if(token===revision.current){setChild({id,graph:view,path:[...(child?.path || []),nodeId]}); setSelected(null)}
    } catch(e){setNotice(String(e))}
  }
  async function reload() {
    await store.reload()
    if(!useWorkflowStore.getState().error){setChild(null); setNotice('工作流与共享资产已重新加载')}
  }
  return <div className={'fp-app '+(collapsed?'nav-collapsed ':'')+(mobileNav?'mobile-nav ':'')+'mobile-'+mobileTab}
    style={{'--graph-width':width+'px'} as CSSProperties}>
    {mobileNav && <button className="fp-nav-backdrop" aria-label="关闭导航" onClick={()=>setMobileNav(false)}/>}
    <Sidebar workflows={store.workflows} active={store.workflow?.id} history={store.history} runId={store.run?.run_id} busy={store.busy}
      onCollapse={()=>{setCollapsed(true);setMobileNav(false)}} onRegistry={()=>{setAssets(true);setMobileNav(false)}} onReload={reload}
      onWorkflow={id=>{setMobileNav(false);setMobileTab('run');void store.selectWorkflow(id)}}
      onRun={id=>{setMobileNav(false);setMobileTab('run');void store.selectRun(id)}}/>
    <div className="fp-main">
      <header className="fp-topbar">
        <button className="fp-open-nav" aria-label="打开导航" onClick={()=>{setCollapsed(false);setMobileNav(true)}}><Menu size={19}/></button>
        {collapsed && <button className="fp-expand-nav" aria-label="展开侧栏" onClick={()=>setCollapsed(false)}><PanelLeftOpen size={18}/></button>}
        <FolderClosed size={15}/><span>工作空间</span><ChevronRight size={13}/><strong>工作流控制台</strong>
        <div className="fp-connection"><i className={store.workflows.length?'online':''}/>{store.workflows.length?'服务已连接':'连接服务'}</div>
      </header>
      <div className="fp-mobile-tabs">
        <button aria-pressed={mobileTab==='run'} onClick={()=>setMobileTab('run')}>运行工作台</button>
        <button aria-pressed={mobileTab==='graph'} onClick={()=>setMobileTab('graph')}>拓扑与调试</button>
      </div>
      {store.error && <div role="alert" className="fp-error"><AlertCircle size={17}/>{store.error}
        {!store.workflow && <button onClick={()=>void store.initialize()}>重新连接</button>}
        <button aria-label="关闭错误提示" onClick={store.clearError}><X size={15}/></button></div>}
      {store.workflow ? <div className="fp-panes">
        <main className="fp-center"><ChatPanel workflow={store.workflow} graph={store.graph} run={store.run} events={store.events}
          busy={store.busy} onStart={store.start} onResume={store.resume} onNew={store.newRun}/></main>
        <div className="fp-resize" role="separator" aria-orientation="vertical" aria-label="调整调试区宽度" tabIndex={0}
          aria-valuemin={420} aria-valuemax={520} aria-valuenow={width}
          onKeyDown={e=>{if(['ArrowLeft','ArrowRight'].includes(e.key)){e.preventDefault();setWidth(w=>Math.min(520,Math.max(420,w+(e.key==='ArrowLeft'?10:-10))))}}}
          onPointerDown={e=>{drag.current={x:e.clientX,width};e.currentTarget.setPointerCapture(e.pointerId)}}
          onPointerMove={resize} onLostPointerCapture={()=>{drag.current=null}}/>
        <aside className="fp-debug" aria-label="拓扑与调试">
          {child && <button className="fp-subgraph-link" onClick={()=>{setChild(null);setSelected(null)}}><Layers3 size={14}/>返回主图<ChevronRight size={12}/>{child.id}</button>}
          {graph && <GraphCanvas graph={graph} run={store.run} steps={steps} events={graphEvents}
            selected={selected} onSelect={setSelected}/>}
          {node?.workflow_ref && <button className="fp-subgraph-link" onClick={()=>void expand(node.workflow_ref!,node.id)}><Layers3 size={14}/>展开子链路 · {node.workflow_ref}<ChevronRight size={13}/></button>}
          <NodeInspector node={node} steps={steps} busy={store.busy} onReplay={store.replay}/>
        </aside>
      </div> : <main className="fp-loading">{store.busy ? <><LoaderCircle size={16}/>正在读取工作流…</> : store.error ? '工作流目录暂不可用' : '暂无已注册工作流'}</main>}
    </div>
    {assets && <AssetDialog close={()=>setAssets(false)}/>}
    {notice && <div role="status" className="fp-toast">{notice}</div>}
  </div>
}
