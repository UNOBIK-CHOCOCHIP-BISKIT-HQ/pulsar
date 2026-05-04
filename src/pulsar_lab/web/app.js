async function api(path, opts){
  const r = await fetch(path, opts);
  if(!r.ok){ throw new Error(await r.text()) }
  return r.headers.get('content-type')?.includes('application/json') ? r.json() : r.text();
}

function escapeHtml(s){
  return String(s)
    .replaceAll('&','&amp;')
    .replaceAll('<','&lt;')
    .replaceAll('>','&gt;')
    .replaceAll('\"','&quot;')
    .replaceAll("\'",'&#39;');
}

function drawChart(canvas, dataLatency, dataRisk) {
  const ctx = canvas.getContext('2d');
  const w = canvas.width = canvas.offsetWidth;
  const h = canvas.height = canvas.offsetHeight;
  
  ctx.clearRect(0, 0, w, h);
  
  ctx.strokeStyle = '#334155';
  ctx.lineWidth = 1;
  ctx.beginPath();
  for (let i = 0; i < 4; i++) {
    const y = h - (i * (h/4));
    ctx.moveTo(0, y);
    ctx.lineTo(w, y);
  }
  ctx.stroke();

  function drawLine(data, color, maxVal) {
    if (!data.length) return;
    const stepX = w / Math.max(1, (data.length - 1));
    const scaleY = h / (maxVal || 1);
    ctx.beginPath();
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    for (let i = 0; i < data.length; i++) {
      const x = i * stepX;
      const y = Math.max(0, Math.min(h, h - (data[i] * scaleY)));
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }
  
  drawLine(dataRisk, '#a855f7', 2.0);
  const maxLat = Math.max(200, ...dataLatency);
  drawLine(dataLatency, '#3b82f6', maxLat);
  
  ctx.fillStyle = '#94a3b8';
  ctx.font = '12px sans-serif';
  ctx.fillText('Risk Index (Purple, max 2.0)', 10, 20);
  ctx.fillText(`Latency ms (Blue, max ${Math.round(maxLat)})`, 10, 40);
}

async function startRun(){ await api('/api/start',{method:'POST'}); await refresh(); }
async function resetRun(){ await api('/api/reset',{method:'POST'}); await refresh(); }

function klass(s){ 
  if(s==='success') return 'ok'; 
  if(s==='failed') return 'fail'; 
  if(s==='running') return 'run'; 
  return 'pending'; 
}

function fmtDurMs(started, finished){
  if(!started) return '';
  const a=Date.parse(started); const b=finished?Date.parse(finished):Date.now();
  if(!Number.isFinite(a)||!Number.isFinite(b)) return '';
  const ms=Math.max(0, b-a);
  if(ms<1000) return ms+'ms';
  const s=(ms/1000);
  if(s<60) return s.toFixed(1)+'s';
  const m=Math.floor(s/60), rs=(s%60).toFixed(0).padStart(2,'0');
  return m+'m'+rs+'s';
}

const NAME_MAP = {
  preflight: "Preflight checks",
  bootstrap: "Bootstrap tenant/namespace/topic",
  json_roundtrip: "Topic messaging (D1)",
  message_persistence: "Message persistence (D2)",
  fan_out: "Fan-out pattern (D3)",
  verify_ordering: "Ordering guarantees (D4)",
  fault_tolerance: "Fault tolerance (D5)",
  broker_takeover: "Broker takeover (D5)",
  load_balance: "Load balancing (D6)",
  cluster_rebalance: "Cluster rebalance (D6)",
  durable_subscription: "Durable subscriptions (D7)",
  retention_policy: "Message retention policies (D8)",
  retention_compaction: "Retention + compaction (D8)",
  typed_schema_path: "Typed schema producer/consumer",
  capstone_produce: "Capstone: adaptive + guardrail",
  flight_replay: "Replay captured timeline",
  schema_risk_scan: "Schema risk blast-radius scan",
  slo_guardrail_eval: "Repro guardrail decisions",
  final_summary: "Final recap report"
};

const PRESENTER_NOTES = {
  preflight: "Proves demo environment is recoverable (Docker + deps + readiness).",
  bootstrap: "Proves we can provision control-plane entities (tenant/ns/topic).",
  json_roundtrip: "Proposal D1: producers publish to a named topic; consumers receive in real time (JSON path).",
  message_persistence: "Proposal D2: produce, Docker-restart the broker, then consume all messages — durable storage survives the outage.",
  fan_out: "Proposal D3: 3 independent subscribers each receive every published message via distinct subscriptions.",
  verify_ordering: "Proposal D4: messages within a partition are delivered in broker-assigned order; MessageId order verified at consumer.",
  fault_tolerance: "Proposal D5: partial consume, broker restart, then more produce — second consumer pass has no overlap with first and no loss (durable cursor + storage).",
  broker_takeover: "Proposal D5 (cluster): stop a broker and show ownership transfers to the surviving broker; consumer resumes from last ACK'd offset with no dup/loss.",
  load_balance: "Proposal D6 (standalone slice): work is spread across 3 competing consumers on a shared subscription. Full partition rebalance when brokers join/leave requires a multi-broker cluster (Pulsar ops), not this single-container demo.",
  cluster_rebalance: "Proposal D6 (cluster): demonstrate coordinator-driven reassignment when a broker leaves/joins (bundle unload + lookup ownership changes).",
  durable_subscription: "Proposal D7: consumer cursor survives disconnect — new consumer instance resumes from last ACK'd offset with no messages skipped.",
  retention_policy: "Proposal D8: time-based (60 min) + size-based (512 MB) retention configured on the namespace; admin read-back confirms policy. Segment compaction/deletion is enforced by the broker storage tier.",
  retention_compaction: "Proposal D8: produce keyed messages, trigger topic compaction, and inspect internal ledger stats before/after (storage-tier enforcement).",
  typed_schema_path: "Capstone path: typed schema producer/consumer and structure enforcement.",
  capstone_produce: "Proves control-plane safeguards: hot-key sharding + SLO actions + recording.",
  flight_replay: "Proves incidents are replayable and explainable from a timeline.",
  schema_risk_scan: "Proves schema changes are assessed before rollout (blast radius).",
  slo_guardrail_eval: "Proves decisions are reproducible from snapshots (determinism).",
  final_summary: "Leaves artifacts you can show/submit and re-run later."
};

let FOLLOW=true;

async function showArtifact(name){
  const txt=await api('/api/artifact?name='+encodeURIComponent(name));
  const header='<div class="row" style="margin-bottom: 10px;"><b>Artifact:</b> <span class="mono">'+escapeHtml(name)+'</span>'+
    '<a class="btn ghost small" style="padding:4px 8px" target="_blank" href="/api/artifact?name='+encodeURIComponent(name)+'">open raw</a>'+
    '<button class="btn ghost small" style="padding:4px 8px" onclick="renderArtifactList()">back</button></div>';
  document.getElementById('artifacts').innerHTML='<h3>Artifact Viewer</h3>'+header+'<pre>'+escapeHtml(txt)+'</pre>';
}

function renderArtifactListFromState(st){
  const entries=Object.entries(st.artifacts||{});
  if(!entries.length){
    document.getElementById('artifacts').innerHTML='<h3>Artifacts</h3><div class="muted">No artifacts yet. Start the run.</div>';
    return;
  }
  const links=entries.sort((a,b)=>a[0].localeCompare(b[0])).map(([n,p]) =>
    '<li style="margin-bottom: 5px;"><a href="#" onclick="showArtifact(\''+escapeHtml(n)+'\');return false;">'+escapeHtml(n)+'</a>'+
    ' <br><span class="muted small mono">'+escapeHtml(p)+'</span></li>'
  ).join('');
  document.getElementById('artifacts').innerHTML=
    '<h3>Generated Artifacts</h3>'+
    '<div class="muted small" style="margin-bottom:10px;">Click an artifact to preview it in-line.</div>'+
    '<ul style="padding-left:18px;margin:0;">'+links+'</ul>';
}

async function renderArtifactList(){
  const st=await api('/api/status');
  renderArtifactListFromState(st);
}

async function refresh(){
  let st;
  try {
    st = await api('/api/status');
  } catch (e) {
    console.error("API error", e);
    return;
  }
  
  const total=(st.stages||[]).length || 1;
  const done=(st.stages||[]).filter(s=>s.status==='success').length;
  const runningIdx=(st.stages||[]).findIndex(s=>s.status==='running');
  const pct=Math.round((done/total)*100);

  const pill=document.getElementById('statusPill');
  pill.className='pill '+klass(st.status);
  pill.textContent=st.status;

  const progBar='<div class="progress" title="'+pct+'%"><div style="width:'+pct+'%"></div></div>';
  document.getElementById('meta').innerHTML=
    '<h3>Session Details</h3>'+
    '<div class="kv">'+
      '<b>Status</b><div><span class="pill '+klass(st.status)+'">'+escapeHtml(st.status)+'</span></div>'+
      '<b>Progress</b><div>'+done+'/'+total+' ('+pct+'%)'+progBar+'</div>'+
      '<b>Session Dir</b><div class="mono small" style="word-break: break-all;">'+escapeHtml(st.session_dir||'n/a')+'</div>'+
      '<b>Trace Log</b><div class="mono small" style="word-break: break-all;">'+escapeHtml(st.log_file||'n/a')+'</div>'+
      '<b>Error</b><div class="small" style="color:var(--fail)">'+escapeHtml(st.error||'none')+'</div>'+
    '</div>'+
    '<div class="row" style="margin-top:15px">'+
      '<label style="display:flex;align-items:center;gap:6px;font-size:14px;"><input type="checkbox" '+(FOLLOW?'checked':'')+' onchange="FOLLOW=this.checked"/> Auto-scroll to running stage</label>'+
    '</div>';

  const mapRows=(st.stages||[]).map((s,i)=>{
    const nm=(NAME_MAP[s.name]||s.name);
    const dur=fmtDurMs(s.started_at, s.finished_at);
    return '<li style="margin-bottom:8px;"><span class="pill '+klass(s.status)+'">'+escapeHtml(s.status)+'</span> '+
      '<b>'+(i+1)+'. '+escapeHtml(nm)+'</b> <span class="muted small" style="float:right;">'+escapeHtml(dur)+'</span></li>';
  }).join('');
  document.getElementById('map').innerHTML=
    '<h3>Demo Checklist</h3>'+
    '<div class="muted small" style="margin-bottom:12px;">Live execution map. Expand stages below to narrate.</div>'+
    '<ol style="padding-left:0;margin:0;list-style:none;">'+mapRows+'</ol>';

  const recover=(st.recovery_actions||[]).length
    ? (st.recovery_actions||[]).map(x=>'<li style="margin-bottom:6px;">'+escapeHtml(x)+'</li>').join('')
    : '<li class="muted">System is healthy. No actions needed.</li>';
  document.getElementById('recovery').innerHTML=
    '<h3>Recovery & Debugging</h3>'+
    '<div class="muted small" style="margin-bottom:12px;">If a stage fails, apply one of these fixes.</div>'+
    '<ul style="padding-left:18px;margin:0;color:var(--warn)">'+recover+'</ul>';

  if(!document.getElementById('artifacts').innerHTML.includes('Artifact Viewer')){
    renderArtifactListFromState(st);
  }

  const tailEl=document.getElementById('traceTail');
  const tailN = Number(tailEl ? tailEl.value : 120) || 120;
  let traceTxt='';
  try { traceTxt = await api('/api/trace?tail='+encodeURIComponent(tailN)); } catch(e){ traceTxt = 'Trace unavailable: '+e; }
  document.getElementById('trace').innerHTML=
    '<h3>Live Trace</h3>'+
    '<div class="row" style="margin-bottom:10px;">'+
      '<span class="muted small">Last</span> <input id="traceTail" class="input" style="width:60px" value="'+tailN+'" />'+
      '<span class="muted small">lines</span>'+
      '<button class="btn ghost small" style="padding:4px 8px" onclick="refresh()">force sync</button>'+
    '</div>'+
    '<pre style="height:200px;">'+escapeHtml(traceTxt||'')+'</pre>';

  const canvas = document.getElementById('metricsChart');
  if(canvas && traceTxt) {
    const lines = traceTxt.split('\n').filter(Boolean);
    const dataLatency = [];
    const dataRisk = [];
    for (const line of lines) {
      try {
        const ev = JSON.parse(line);
        if (ev.event_type === 'producer.sent' && ev.metadata && ev.metadata.latency_ms !== undefined) {
          dataLatency.push(ev.metadata.latency_ms);
        }
        if (ev.event_type === 'guardrail.decision' && ev.metadata && ev.metadata.risk_index !== undefined) {
          dataRisk.push(ev.metadata.risk_index);
        }
      } catch(e) {}
    }
    drawChart(canvas, dataLatency, dataRisk);
  }

  const cards=(st.stages||[]).map((s,i)=>{
    const nm=(NAME_MAP[s.name]||s.name);
    const status=klass(s.status);
    const dur=fmtDurMs(s.started_at, s.finished_at);
    const open = (s.status==='running') || (st.status==='failed' && s.status==='failed');
    const note = PRESENTER_NOTES[s.name] || '';
    return '<details class="stage" '+(open?'open':'')+' id="step-'+(i+1)+'">'+
      '<summary>'+
        '<div class="stepno">'+(i+1)+'</div>'+
        '<div style="flex:1;"><div class="stitle">'+escapeHtml(nm)+'</div><div class="muted small">'+escapeHtml(s.what_this_proves||'')+'</div></div>'+
        '<div class="smeta">'+
          '<span class="pill '+status+'">'+escapeHtml(s.status)+'</span>'+
          '<span class="pill pending mono">'+escapeHtml(dur||'')+'</span>'+
        '</div>'+
      '</summary>'+
      '<div style="margin-top:15px;border-top:1px solid var(--border);padding-top:15px;">'+
        '<div class="note"><b>Presenter Note:</b> '+escapeHtml(note)+'</div>'+
        '<div class="note" style="margin-top:10px;"><b>Execution Details:</b></div>'+
        '<pre style="margin-top:5px;">'+escapeHtml(JSON.stringify(s.details||{}, null, 2))+'</pre>'+
        '<div class="note" style="margin-top:10px;color:var(--fail)"><b>Error:</b> '+escapeHtml(s.error||'none')+'</div>'+
      '</div>'+
    '</details>';
  }).join('');
  document.getElementById('stages').innerHTML=cards;

  if(FOLLOW && runningIdx >= 0){
    const el=document.getElementById('step-'+(runningIdx+1));
    if(el){ el.scrollIntoView({behavior:'smooth', block:'nearest'}); }
  }
}

setInterval(refresh, 2000);
document.addEventListener("DOMContentLoaded", refresh);
