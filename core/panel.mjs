// Alma Desktop panel. Only the plugin side can address the loopback provider.
// Live text from the model is always rendered with textContent.
export function panelPage(settings) {
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><style>
*{box-sizing:border-box}
body{margin:0 auto;padding:18px;max-width:680px;background:var(--alma-background,#fafbfc);color:var(--alma-foreground,#19232d);font:14px/1.55 system-ui,sans-serif;overflow-wrap:anywhere}
h1{font-size:19px;letter-spacing:-.4px;margin:0}h2{font-size:13px;margin:18px 0 8px}
header,.line{display:flex;gap:10px;align-items:center;justify-content:space-between;flex-wrap:wrap}
small,details,.hint{font-size:12px;color:var(--alma-muted-foreground,#617180)}
article,details{background:var(--alma-card,white);border:1px solid var(--alma-border,#dae1e8);padding:14px;border-radius:14px;margin:10px 0}
article b{font-weight:650}article p{margin:8px 0;white-space:pre-wrap}
.tag{background:#149b891a;color:var(--alma-foreground,#11675e);border-radius:20px;padding:3px 9px;font-size:12px}
button,textarea{border:1px solid var(--alma-border,#d0dae2);border-radius:9px;color:inherit;background:var(--alma-background,#fcfdff);font:inherit}
textarea{width:100%;padding:9px;resize:vertical;margin:8px 0 4px;min-height:62px}
button,summary{cursor:pointer;font-weight:600}button{font-size:13px;padding:7px 12px}
button:hover{filter:brightness(.94)}button:disabled{opacity:.5;cursor:default}
.primary{background:#126c60;color:white;border-color:#126c60}
.stop{color:var(--alma-destructive,#a43a38)}.done{padding:8px 0;border-bottom:1px solid var(--alma-border,#dae1e8);font-size:13px}
#empty{padding:16px 0}#notice{padding-top:8px;color:var(--alma-foreground,#126c60)}
code{user-select:all}summary{font-size:13px}details{margin-top:20px}
</style></head><body>
<header><h1>ChatGPT Dot</h1><button id="refresh">刷新</button></header>
<div id="notice" role="status" aria-live="polite"></div>
<h2 id="count">当前对话</h2><div id="active"></div>
<div id="empty" class="hint">正在获取请求状态…</div>
<p class="hint">补充要求会在 Dot 下次调用回复或进度工具时传达。取消仅停止本地回传，云端可能仍在运行。</p>
<details id="offline" hidden><summary id="offlineCount"></summary><div id="offlineCards"></div></details>
<h2 id="heading" hidden>最近结束</h2><div id="past"></div>
<details><summary>连接与授权信息</summary>${settings}</details>
<script>
const el = id => document.getElementById(id)
const phases = { queued:'正在发送', accepted:'已送达云端', running:'处理中', needs_input:'等你补充',
  completed:'已回复', cancelled:'已取消', failed:'失败' }
const time = s => new Date(s).toLocaleTimeString('zh-CN',{hour12:false})
const rows = new Map()
function line(parent,tag,text,cls) {
  const node = document.createElement(tag)
  node.textContent = text
  if(cls) node.className = cls
  parent.append(node)
  return node
}
function send(m,action,text) {
  window.alma.postMessage({action, request_id:m.request_id, thread_id:m.thread_id, steer_version:m.steer_version, text})
}
function card(item) {
  const box=document.createElement('article')
  const head=line(box,'div','','line')
  const title=line(head,'b','')
  const state=line(head,'span','','tag')
  const id=line(box,'small','')
  const progress=line(box,'p','')
  const status=line(box,'small','')
  const field=line(box,'textarea','')
  field.rows=2
  field.maxLength=2000
  field.placeholder='补充要求，例如「只要最后的结论」'
  field.setAttribute('aria-label','补充要求')
  const buttons=line(box,'div','','line')
  const stop=line(buttons,'button','取消回传','stop')
  const submit=line(buttons,'button','发送补充','primary')
  const row={box,field,item}
  row.submit=submit
  let armed
  stop.onclick=()=>{
    if(armed) {clearTimeout(armed); armed=null; send(row.item,'cancel'); stop.textContent='取消回传'; return}
    stop.textContent='确认取消？'
    armed=setTimeout(()=>{armed=null;stop.textContent='取消回传'},3500)
  }
  submit.onclick=()=>{
    if(!field.value.trim()) return field.focus()
    if(row.pending) return
    row.sent=field.value
    row.pending=true
    submit.disabled=true
    send(row.item,'steer',field.value)
  }
  row.update=m=>{
    row.item=m
    title.textContent=m.thread_id ? '会话 · '+m.thread_id.slice(-8) : '独立请求'
    state.textContent=phases[m.phase]
    id.textContent=time(m.created_at)+' · '+m.request_id.slice(-8)+(m.detached?' · 客户端已离线':'')
    progress.textContent=m.progress||''
    status.textContent=[m.paragraphs?'已接收 '+m.paragraphs+' 段':'',
      m.steer_version>m.acknowledged?'补充待确认':m.acknowledged?'补充已确认':'',
      !m.thread_id?'缺少来源，无法操作':''].filter(Boolean).join(' · ')
    field.hidden=buttons.hidden=!m.thread_id
  }
  return row
}
function render(items) {
  const active=items.filter(m=>!m.finished_at)
  const online=active.filter(m=>!m.detached).length
  el('offline').hidden=active.length===online
  el('offlineCount').textContent='已断开，等待补发 · '+(active.length-online)
  const done=items.filter(m=>m.finished_at)
  el('count').textContent='当前对话 · '+online
  el('empty').hidden=!!online
  el('empty').textContent='暂无等待回复的请求'
  for(const [id,row] of rows) if(!active.some(m=>m.request_id===id)) {
    row.box.remove();rows.delete(id)
  }
  for(const m of active) {
    let row=rows.get(m.request_id)
    if(!row) {
      row=card(m); rows.set(m.request_id,row)
    }
    const target=el(m.detached?'offlineCards':'active')
    if(row.box.parentNode!==target) target.append(row.box)
    row.update(m)
  }
  el('past').replaceChildren()
  el('heading').hidden=!done.length
  for(const m of done) {
    const box=line(el('past'),'div','','line done')
    line(box,'span',time(m.finished_at)+' · '+(m.thread_id||m.request_id).slice(-8))
    line(box,'span',m.delivery?'待送达 · '+m.delivery:phases[m.phase])
  }
}
function ready(){window.alma.postMessage({action:'ready'})}
if(window.alma){
  window.alma.onMessage(msg=>{
    if(msg.type==='snapshot') render(msg.items)
    if(msg.type==='result'){
      const row=rows.get(msg.id)
      if(row && msg.action==='steer') {
        row.pending=false
        row.submit.disabled=false
        if(msg.ok && row.field.value===row.sent) row.field.value=''
      }
      el('notice').textContent=msg.ok?(msg.action==='cancel'?'本地回传已取消':'已记录补充，等待 Dot 确认'):
        msg.reason==='too_many_steers'?'本次已补充 12 条，请开始新对话。':'请求已变化或操作未完成，请刷新核对。'
    }
  })
  el('refresh').onclick=()=>{
    for(const row of rows.values()) { row.pending=false; row.submit.disabled=false }
    ready()
  }
  ready()
}else el('empty').textContent='请在 Alma 桌面端打开此面板'
</script></body></html>`
}

export function bindChatPanel(panel, compat) {
  if (!panel?.onMessage || !panel.postMessage) return
  const snapshot = () => panel.postMessage({ type: 'snapshot', items: compat.chatStatus() })
  const observer = compat.sessions.observe(snapshot)
  const input = panel.onMessage(async msg => {
    if (msg?.action === 'ready') return snapshot()
    if (!['cancel','steer'].includes(msg?.action)) return
    const result = await compat.control(msg).catch(() => ({ ok: false, reason: 'failed' }))
    panel.postMessage({ type: 'result', id: msg.request_id, action: msg.action, ...result })
    snapshot()
  })
  return { dispose() { observer.dispose(); input?.dispose?.() } }
}
