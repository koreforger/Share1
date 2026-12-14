"use strict";
let snapshot=null; const state={activeView:"overview",logFilter:"ALL",selectedMappingId:null,mappings:[],logs:[],runtime:{}};
      function formatUptime(sec) {
        const h = String(Math.floor(sec / 3600)).padStart(2, "0");
        const m = String(Math.floor((sec % 3600) / 60)).padStart(2, "0");
        const s = String(sec % 60).padStart(2, "0");
        return `up ${h}h ${m}m ${s}s`;
      }

      function renderRestartBanner() {
        const banner = document.getElementById("restart-banner");
        const reasonEl = document.getElementById("restart-reason-text");
        if (state.restartPending) {
          banner.classList.remove("hidden");
          reasonEl.textContent = state.restartReason;
        } else {
          banner.classList.add("hidden");
        }
      }

      function renderOverview() {
        const snap = snapshot;
        const m = snap.metrics;
        const r = snap.runtime;
        const k = snap.keyGen;

        document.getElementById("header-uptime").textContent = formatUptime(state.uptimeSeconds);
        document.getElementById("header-kafka-topic").textContent = `topic: ${r.topic}`;

        // KPIs
        document.getElementById("kpi-msg-rate").textContent = m.msgRate.toLocaleString();
        document.getElementById("kpi-total-msgs").textContent = m.totalMsgs.toLocaleString();

        const dnsPct = m.totalMsgs > 0 ? ((m.droppedMsgs / m.totalMsgs) * 100).toFixed(1) : "0.0";
        document.getElementById("kpi-dns-pct").textContent = `${dnsPct}%`;
        document.getElementById("kpi-dns-count").textContent = m.droppedMsgs.toLocaleString();

        document.getElementById("kpi-flush-rate").textContent = m.flushRate.toFixed(1);
        document.getElementById("kpi-avg-batch").textContent = m.avgBatchSize.toFixed(1);

        document.getElementById("kpi-sql-ms").textContent = m.sqlLatencyMs.toFixed(1);
        document.getElementById("kpi-writer-q").textContent = `${m.writerQueueDepth} batches`;

        document.getElementById("kpi-current-key").textContent = k.currentKeyStr;
        document.getElementById("kpi-block-rem").textContent = Number(k.remainingInBlock).toLocaleString();
        document.getElementById("kpi-key-mode-pill").textContent = r.keyMode === "sql_emergency_block" ? "SQL_EMERGENCY" : "ATOMIC_I64";

        // Topology
        document.getElementById("topo-3nf-rows-s").textContent = m.rowsPerSec3nf.toLocaleString();
        document.getElementById("topo-consumers").textContent = `${r.consumers} thd`;
        document.getElementById("topo-workers").textContent = `${r.workers} thd`;
        document.getElementById("topo-dropped").textContent = m.droppedMsgs.toLocaleString();
        document.getElementById("q-raw").textContent = `${m.rawQueueDepth} / ${r.rawChannelCap}`;
        document.getElementById("q-batch").textContent = `${m.batchQueueDepth} / ${r.batchChannelCap}`;

        // Microbatch Gauge
        document.getElementById("cfg-min-batch-label").textContent = r.minBatchSize;
        document.getElementById("cfg-max-wait-label").textContent = r.maxBatchWaitMs;

        const sizePct = Math.min(100, Math.round((m.currentBatchRows / Math.max(r.minBatchSize, 1)) * 100));
        document.getElementById("batch-fill-text").textContent = `${m.currentBatchRows} / ${r.minBatchSize} (${sizePct}%)`;
        document.getElementById("batch-size-bar").style.width = `${sizePct}%`;

        const ageMod = m.currentBatchAgeMs % Math.max(r.maxBatchWaitMs, 1);
        const timerPct = Math.min(100, Math.round((ageMod / Math.max(r.maxBatchWaitMs, 1)) * 100));
        document.getElementById("batch-timer-text").textContent = `${ageMod} ms / ${r.maxBatchWaitMs} ms`;
        document.getElementById("batch-timer-bar").style.width = `${timerPct}%`;

        document.getElementById("flush-reason-size").textContent = m.flushesBySize.toLocaleString();
        document.getElementById("flush-reason-timer").textContent = m.flushesByTimer.toLocaleString();
        document.getElementById("last-sp-name").textContent = m.lastSpName;
        document.getElementById("last-sp-rows").textContent = m.lastSpRows;

        // Key Generator Card
        const isEmerg = r.keyMode === "sql_emergency_block";
        const badge = document.getElementById("key-dispenser-badge");
        const modeDesc = document.getElementById("key-mode-desc");
        const toggleBtn = document.getElementById("btn-toggle-key-mode");

        if (isEmerg) {
          badge.className = "text-[11px] font-mono px-2 py-0.5 rounded bg-amber-500/20 text-amber-200 border border-amber-500/35";
          badge.textContent = "EMERGENCY: MULTI-INSTANCE SQL BLOCK";
          modeDesc.innerHTML = 'Reserving <code class="text-amber-200">bigint</code> blocks via SQL <code class="text-slate-300">IDENTITY/SEQUENCE</code> dispenser so multiple running instances never collide.';
          toggleBtn.textContent = "Restore Primary In-Memory Mode";
        } else {
          badge.className = "text-[11px] font-mono px-2 py-0.5 rounded bg-sky-500/15 text-sky-300 border border-sky-500/30";
          badge.textContent = "PRIMARY: IN-MEMORY ATOMIC_I64";
          modeDesc.innerHTML = 'In-memory <code class="text-slate-300">AtomicI64</code> stepping through a pre-reserved key block. Zero SQL round-trips during normal ingestion.';
          toggleBtn.textContent = "Switch to Emergency SQL Block Mode";
        }

        document.getElementById("key-latest-val").textContent = k.currentKeyStr;
        document.getElementById("key-block-end").textContent = k.blockEndStr;
        document.getElementById("key-sql-source").textContent = isEmerg ? "dbo.DomainKeys (SQL)" : "SQL-reserved AtomicI64 block";
        document.getElementById("key-blocks-count").textContent = k.blocksReserved.toLocaleString();

        const strip = document.getElementById("recent-keys-strip");
        strip.innerHTML = k.recentKeysStr
          .map((val, idx) => {
            const isLast = idx === k.recentKeysStr.length - 1;
            return `<span class="px-2 py-0.5 rounded ${isLast ? "bg-sky-500/20 text-sky-200 border border-sky-500/35 font-semibold" : "bg-panel2 text-slate-300 border border-borderline"}">${val}</span>`;
          })
          .join("");
      }

      function renderLogs() {
        const listEl = document.getElementById("event-log-list");
        const filtered = state.logs.filter((l) => state.logFilter === "ALL" || l.cat === state.logFilter);

        if (filtered.length === 0) {
          listEl.innerHTML = `<div class="p-4 text-center text-slate-500">No log entries matching filter "${state.logFilter}".</div>`;
          return;
        }

        const catColors = {
          BATCH: "text-emerald-300 bg-emerald-500/10 border-emerald-500/25",
          DNS: "text-purple-300 bg-purple-500/10 border-purple-500/25",
          OVERRIDE: "text-amber-300 bg-amber-500/10 border-amber-500/25",
          KEY: "text-sky-300 bg-sky-500/10 border-sky-500/25"
        };

        listEl.innerHTML = filtered
          .slice(-60).reverse()
          .map((item) => {
            const cClass = catColors[item.cat] || "text-slate-300 bg-slate-800 border-slate-700";
            return `
              <div class="px-3.5 py-2 flex items-start gap-2.5 hover:bg-panel2/50">
                <span class="text-slate-500 shrink-0">${item.ts}</span>
                <span class="px-1.5 py-0.2 rounded text-[10px] border shrink-0 ${cClass}">${item.cat}</span>
                <span class="${item.level === "WARN" ? "text-amber-200" : "text-slate-200"} break-all">${escapeHtml(item.msg)}</span>
              </div>
            `;
          })
          .join("");
      }

      function renderOverrideBadge() {
        const overrides = state.mappings.filter((m) => m.mode === "dynamic").length;
        const badge = document.getElementById("override-count-badge");
        badge.textContent = overrides;
        badge.classList.toggle("hidden", overrides === 0);
      }

      function renderMappingsList() {
        const query = (document.getElementById("mapping-search").value || "").trim().toLowerCase();
        const modeFilter = document.getElementById("mapping-mode-filter").value;

        const filtered = state.mappings.filter((m) => {
          const matchesMode = modeFilter === "ALL" || m.mode === modeFilter;
          const matchesQuery =
            !query ||
            m.type.toLowerCase().includes(query) ||
            m.storedProc.toLowerCase().includes(query) ||
            m.description.toLowerCase().includes(query);
          return matchesMode && matchesQuery;
        });

        document.getElementById("mapping-total-count").textContent = `${filtered.length} of ${state.mappings.length} types`;
        const listEl = document.getElementById("mapping-list");

        if (filtered.length === 0) {
          listEl.innerHTML = `<div class="p-6 text-center text-xs text-slate-400">No matching message types found.</div>`;
          return;
        }

        listEl.innerHTML = filtered
          .map((m) => {
            const active = m.id === state.selectedMappingId;
            const isDynamic = m.mode === "dynamic";
            const modeBadge = isDynamic
              ? m.hasFixedStruct
                ? `<span class="px-2 py-0.5 rounded text-[10px] font-mono bg-amber-500/20 text-amber-200 border border-amber-500/35">DYNAMIC OVERRIDE</span>`
                : `<span class="px-2 py-0.5 rounded text-[10px] font-mono bg-indigo-500/15 text-indigo-300 border border-indigo-500/30">DYNAMIC CONFIG</span>`
              : `<span class="px-2 py-0.5 rounded text-[10px] font-mono bg-sky-500/15 text-sky-300 border border-sky-500/30">FIXED FAST-PATH</span>`;

            const tableCount = m.rules?.entities?.length || 1;

            return `
              <div role="button" tabindex="0" aria-pressed="${active}" data-select-mapping="${m.id}" class="p-4 cursor-pointer transition ${active ? "bg-sky-500/10 border-l-2 border-l-sky-400" : "hover:bg-panel2/70"}">
                <div class="flex items-start justify-between gap-2">
                  <div>
                    <div class="font-mono text-sm font-semibold text-white">${escapeHtml(m.type)}</div>
                    <p class="text-xs text-slate-400 mt-0.5 line-clamp-2">${escapeHtml(m.description)}</p>
                  </div>
                  ${modeBadge}
                </div>
                <div class="mt-2.5 flex flex-wrap items-center justify-between gap-2 text-[11px] font-mono text-slate-400">
                  <span class="text-emerald-300/90 truncate">${escapeHtml(m.storedProc)}</span>
                  <span>${tableCount} 3NF target${tableCount > 1 ? "s" : ""}</span>
                </div>
              </div>
            `;
          })
          .join("");

        listEl.querySelectorAll("[data-select-mapping]").forEach((el) => {
          el.addEventListener("keydown",event=>{if(event.key==="Enter"||event.key===" "){event.preventDefault();el.click();}});
          el.addEventListener("click", () => {
            state.selectedMappingId = el.getAttribute("data-select-mapping");
            loadMappingIntoEditor();
            renderMappingsList();
          });
        });
      }

      function loadMappingIntoEditor() {
        mappingRevision=snapshot.revision;
        const m = state.mappings.find((item) => item.id === state.selectedMappingId) || state.mappings[0];
        if (!m) return;
        state.selectedMappingId = m.id;

        document.getElementById("editor-title").textContent = m.type;
        document.getElementById("edit-type-name").value = m.type;
        document.getElementById("edit-exec-mode").value = m.mode;
        document.getElementById("edit-dns-path").value = m.doNotStorePath || "$.doNotStore";
        document.getElementById("edit-stored-proc").value = m.storedProc || "";
        document.getElementById("edit-rules-json").value = JSON.stringify(m.rules, null, 2);

        const pill = document.getElementById("editor-mode-pill");
        if (m.mode === "dynamic") {
          pill.className = "text-[11px] font-mono px-2 py-0.5 rounded bg-amber-500/20 text-amber-200 border border-amber-500/35";
          pill.textContent = m.hasFixedStruct ? "DYNAMIC OVERRIDE (SAVED)" : "DYNAMIC CONFIG";
        } else {
          pill.className = "text-[11px] font-mono px-2 py-0.5 rounded bg-sky-500/15 text-sky-300 border border-sky-500/30";
          pill.textContent = "FIXED FAST-PATH";
        }
      }

      function populateRuntimeForm() {
        const r = state.runtime;
        document.getElementById("cfg-consumers").value = r.consumers;
        document.getElementById("cfg-workers").value = r.workers;
        document.getElementById("cfg-raw-cap").value = r.rawChannelCap;
        document.getElementById("cfg-batch-cap").value = r.batchChannelCap;
        document.getElementById("cfg-topic").value = r.topic;
        document.getElementById("cfg-group").value = r.consumerGroup;
        document.getElementById("cfg-min-batch").value = r.minBatchSize;
        document.getElementById("cfg-max-wait").value = r.maxBatchWaitMs;
        document.getElementById("cfg-key-mode").value = r.keyMode;
        document.getElementById("cfg-block-size").value = r.keyBlockSize;
        document.getElementById("cfg-sql-conn").value = r.sqlConnString;
      }

      function escapeHtml(str) {
        return String(str)
          .replace(/&/g, "&amp;")
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;")
          .replace(/"/g, "&quot;");
      }

      // -----------------------------------------------------------

const $=id=>document.getElementById(id);
let refreshEnabled=true,refreshBusy=false,draft=null,clearedThrough=0,mappingRevision=null,runtimeRevision=null;
function showToast(message,type='info') {
  const el=document.createElement('div');el.className='pointer-events-auto p-3 rounded-xl border text-sm shadow-lg '+(type==='error'?'bg-red-950 border-red-700 text-red-200':'bg-panel2 border-sky-700 text-slate-200');el.textContent=message;el.setAttribute('role',type==='error'?'alert':'status');$('toast-container').append(el);setTimeout(()=>el.remove(),6500);
}
async function request(path,{method='GET',body,revision=false,...options}={}) {
 const headers={'Content-Type':'application/json',...options.headers};
 const token=sessionStorage.getItem('pulsebridge.token');if(token)headers.Authorization=`Bearer ${token}`;
 if(revision!==false)headers['If-Match']=`"${typeof revision==='number'?revision:snapshot.revision}"`;
 const response=await fetch('/api/v1'+path,{...options,method,headers,...(body!==undefined?{body:JSON.stringify(body)}:{})});
 const text=await response.text();let data;try{data=JSON.parse(text)}catch{data={error:text}};
 if(!response.ok){if(response.status===401)$('token-dialog').showModal();throw new Error(data.error||`${response.status}: ${text}`)}
 return data;
}
function bind(id,fn,event='click') {$(id)?.addEventListener(event,async e=>{try{await fn(e)}catch(error){showToast(error.message,'error')}})}
function selected(){return state.mappings.find(m=>m.id===state.selectedMappingId)||state.mappings[0]}
function editorMapping(){const m=selected();if(!m)throw new Error('Select a mapping');return {id:m.id,type:$('edit-type-name').value.trim(),description:m.description,mode:$('edit-exec-mode').value,doNotStorePath:$('edit-dns-path').value.trim(),storedProc:$('edit-stored-proc').value.trim(),rules:JSON.parse($('edit-rules-json').value)}}
async function refresh(force=false){
 if(refreshBusy||(!refreshEnabled&&!force))return;refreshBusy=true;
 try{
  const result=await request('/state');const mappingsChanged=!snapshot||snapshot.revision!==result.revision;snapshot=result;Object.assign(state,result);state.logs=result.logs.filter(l=>l.seq>clearedThrough);state.mappings=draft?[...result.mappings.filter(m=>m.id!==draft.id),draft]:result.mappings;
  if(!state.selectedMappingId||!state.mappings.some(m=>m.id===state.selectedMappingId))state.selectedMappingId=state.mappings[0]?.id;
  $('console-main').hidden=false;
  $('connection-state').textContent=`${result.ready?'Ready':'Not ready'} · SQL ${result.sqlReady?'connected':'unavailable'} · config ${result.activeRevision} active / ${result.revision} saved · ${result.draining?'draining':'running'} · updated ${new Date().toLocaleTimeString()}`;
  $('connection-state').className=result.ready?'text-emerald-300':'text-amber-300';
  renderRestartBanner();renderOverview();renderLogs();renderOverrideBadge();if(state.activeView==='mappings'&&mappingsChanged)renderMappingsList();
 }catch(error){$('connection-state').textContent='API unavailable: '+error.message;$('connection-state').className='text-red-300';if(force)throw error;}
 finally{refreshBusy=false;}
}
function switchView(view){
 state.activeView=view;['overview','mappings','runtime','deadletters'].forEach(v=>$(`view-${v}`).classList.toggle('hidden',v!==view));
 document.querySelectorAll('.nav-tab').forEach(btn=>{btn.setAttribute('aria-selected',String(btn.dataset.view===view));btn.classList.toggle('text-sky-300',btn.dataset.view===view)});
 if(view==='mappings'){renderMappingsList();loadMappingIntoEditor();}
 if(view==='runtime'){populateRuntimeForm();populateAdvanced();}
 if(view==='deadletters')loadDeadLetters().catch(e=>showToast(e.message,'error'));
}
function populateAdvanced(){
 const r=snapshot.savedRuntime||state.runtime;
 for(const[id,key]of [['cfg-brokers','brokers'],['cfg-max-rows','maxBatchRows'],['cfg-max-message','maxMessageBytes'],['cfg-shutdown','shutdownTimeoutMs'],['cfg-dlq-max','deadLetterMaxFileBytes']])$(id).value=r[key];
 $('cfg-kafka-settings').value=JSON.stringify(r.kafkaSettings,null,2);
}
const advanced=document.createElement('div');advanced.className='bg-panel border border-borderline rounded-xl p-4 space-y-3';advanced.innerHTML=`<h3 class="font-semibold text-white">Connection & safety settings</h3><div class="grid grid-cols-1 sm:grid-cols-2 gap-3">${[['cfg-brokers','Kafka bootstrap servers','text'],['cfg-max-rows','Maximum rows per message / batch','number'],['cfg-max-message','Maximum message bytes','number'],['cfg-shutdown','Shutdown timeout (ms)','number'],['cfg-dlq-max','Dead-letter maximum file bytes','number']].map(([id,label,type])=>`<label class="text-xs text-slate-400">${label}<input id="${id}" type="${type}" required class="block w-full bg-panel2 border border-borderline rounded-lg p-2 mt-1 text-white"></label>`).join('')}</div><label class="block text-xs text-slate-400">Additional Kafka settings (JSON)<textarea id="cfg-kafka-settings" class="code-editor block w-full bg-panel2 border border-borderline rounded-lg p-2 mt-1 text-white" rows="4"></textarea></label><p id="sql-password-note" class="text-xs text-slate-400">SQL password is supplied by SQL_PASSWORD in the service environment. This form never stores it. New SQL target tables, TVP types and procedures must be provisioned before activating a mapping.</p>`;
$('runtime-config-form').append(advanced);
// The runtime form shows staged values; the overview always shows active settings.
const originalPopulateRuntime=populateRuntimeForm;
populateRuntimeForm=function(){runtimeRevision=snapshot.revision;const active=state.runtime;state.runtime=snapshot.savedRuntime||active;originalPopulateRuntime();state.runtime=active;};
for(const btn of document.querySelectorAll('.nav-tab'))btn.addEventListener('click',()=>switchView(btn.dataset.view));
bind('btn-dlq',()=>switchView('deadletters'));bind('btn-dlq-refresh',loadDeadLetters);
bind('btn-token',()=>{$('api-token').value=sessionStorage.getItem('pulsebridge.token')||'';$('token-dialog').showModal()});
bind('token-close',()=>$('token-dialog').close());
bind('token-form',async e=>{e.preventDefault();sessionStorage.setItem('pulsebridge.token',$('api-token').value);$('token-dialog').close();await refresh(true);renderMappingsList();loadMappingIntoEditor();populateRuntimeForm();populateAdvanced()},'submit');
bind('btn-toggle-sim',()=>{refreshEnabled=!refreshEnabled;$('sim-label').textContent=`Live refresh: ${refreshEnabled?'ON':'PAUSED'}`;$('sim-dot').classList.toggle('live-dot',refreshEnabled);if(refreshEnabled)return refresh(true)});
bind('btn-force-flush',async()=>{await request('/actions/flush',{method:'POST'});showToast('SQL writer flushed');await refresh(true)});
bind('btn-reserve-block',async()=>{await request('/actions/reserve-keys',{method:'POST'});showToast('New persisted key block reserved; unused tail is a gap');await refresh(true)});
bind('btn-toggle-key-mode',async()=>{const runtime={...snapshot.savedRuntime,keyMode:snapshot.savedRuntime.keyMode==='in_memory_block'?'sql_emergency_block':'in_memory_block'};await request('/runtime',{method:'PUT',body:runtime,revision:true});await refresh(true);showToast('Key mode saved; restart pipeline to activate')});
bind('btn-restart-service',async()=>{await request('/actions/restart',{method:'POST',revision:true});showToast('Pipeline draining; the API remains available');await refresh(true)});
bind('btn-reload',async()=>{await request('/actions/reload',{method:'POST',revision:true});await refresh(true);showToast('Saved mappings are active')});
bind('btn-download',async()=>{const config=await request('/config');const url=URL.createObjectURL(new Blob([JSON.stringify(config,null,2)],{type:'application/json'}));const a=document.createElement('a');a.href=url;a.download=`pulsebridge-config-${config.revision}.json`;a.click();URL.revokeObjectURL(url)});
for(const btn of document.querySelectorAll('.log-filter-btn'))btn.addEventListener('click',()=>{state.logFilter=btn.dataset.logFilter;renderLogs()});
bind('btn-clear-logs',()=>{clearedThrough=Math.max(0,...state.logs.map(l=>l.seq));state.logs=[];renderLogs();showToast('Visible log window cleared; server events retained')});
bind('mapping-search',renderMappingsList,'input');bind('mapping-mode-filter',renderMappingsList,'change');
bind('btn-new-mapping',()=>{
 const m=structuredClone(selected());delete m.hasFixedStruct;m.id='custom_'+Date.now();m.type='CustomEvent.v1';m.description='New config-driven mapping';m.mode='dynamic';draft=m;state.mappings.push(m);state.selectedMappingId=m.id;renderMappingsList();loadMappingIntoEditor();showToast('Draft created; edit and save to persist')
});
bind('btn-quick-override',()=>{$('edit-exec-mode').value=$('edit-exec-mode').value==='fixed'?'dynamic':'fixed';showToast('Mode changed in draft; save and reload to activate')});
bind('btn-format-rules',async()=>{$('edit-rules-json').value=JSON.stringify(JSON.parse($('edit-rules-json').value),null,2);await request('/mappings/validate',{method:'POST',body:editorMapping()});$('rules-validation-msg').textContent='Server-side schema, paths and types validated';$('rules-validation-msg').className='text-xs text-emerald-300 mt-2'});
bind('btn-save-mapping',async()=>{const m=editorMapping();const exists=snapshot.mappings.some(v=>v.id===m.id);await request(exists?'/mappings/'+encodeURIComponent(m.id):'/mappings',{method:exists?'PUT':'POST',revision:mappingRevision,body:m});draft=null;await refresh(true);renderMappingsList();loadMappingIntoEditor();showToast('Mapping saved atomically; reload or restart to activate')});
bind('btn-delete-mapping',async()=>{const m=selected();if(draft?.id===m.id){draft=null;state.mappings=state.mappings.filter(v=>v.id!==m.id)}else{await request('/mappings/'+encodeURIComponent(m.id),{method:'DELETE',revision:mappingRevision})}state.selectedMappingId=null;await refresh(true);renderMappingsList();loadMappingIntoEditor()});
async function loadSample(ignored){const kind=$('edit-type-name').value||selected().type;const payload=await request('/samples/'+encodeURIComponent(kind)+'?ignored='+ignored);$('dryrun-input').value=JSON.stringify(payload,null,2);await dryRun()}
async function dryRun(){const result=await request('/dry-run',{method:'POST',body:{mapping:editorMapping(),payload:JSON.parse($('dryrun-input').value)}});$('dryrun-output').textContent=JSON.stringify(result,null,2)}
bind('btn-sample-nested',()=>loadSample(false));bind('btn-sample-dns',()=>loadSample(true));bind('btn-run-dry-run',dryRun);
bind('runtime-config-form',async e=>{
 e.preventDefault();const r={...snapshot.savedRuntime};
 for(const[id,key]of [['cfg-consumers','consumers'],['cfg-workers','workers'],['cfg-raw-cap','rawChannelCap'],['cfg-batch-cap','batchChannelCap'],['cfg-min-batch','minBatchSize'],['cfg-max-wait','maxBatchWaitMs'],['cfg-block-size','keyBlockSize'],['cfg-max-rows','maxBatchRows'],['cfg-max-message','maxMessageBytes'],['cfg-shutdown','shutdownTimeoutMs'],['cfg-dlq-max','deadLetterMaxFileBytes']])r[key]=Number($(id).value);
 for(const[id,key]of [['cfg-topic','topic'],['cfg-group','consumerGroup'],['cfg-key-mode','keyMode'],['cfg-sql-conn','sqlConnString'],['cfg-brokers','brokers']])r[key]=$(id).value.trim();
 r.kafkaSettings=JSON.parse($('cfg-kafka-settings').value);await request('/runtime',{method:'PUT',body:r,revision:runtimeRevision});await refresh(true);runtimeRevision=snapshot.revision;showToast('Runtime saved; drain and restart to activate');
},'submit');
bind('btn-demo-publish',async()=>{
 const messages=[];for(let i=0;i<12;i++){const m=await request('/samples/CardTransaction.v2?ignored='+(i%3===0));messages.push(m)}
 const result=await request('/publish',{method:'POST',body:{messages}});showToast(`${result.deliveries.length} Kafka messages delivered; 4 marked DoNotStore`);await refresh(true);
});
async function loadDeadLetters(){
 const [data,status]=await Promise.all([request('/deadletters'),request('/state')]);
 $('health-details').textContent=JSON.stringify({ready:status.ready,sqlReady:status.sqlReady,consumers:status.consumerHealth,partitionLag:status.partitionLag,errorsByType:status.errorsByType,lastError:status.lastError},null,2);
 const list=$('deadletter-list');list.replaceChildren();
 if(!data.items.length){list.textContent='No dead letters.';return}
 for(const item of data.items){const card=document.createElement('div');card.className='bg-panel border border-borderline rounded-xl p-4';const title=document.createElement('h3');title.className='text-sm text-amber-300';title.textContent=`${item.topic}:${item.partition}:${item.offset} · ${item.ts}`;const error=document.createElement('p');error.className='text-xs text-red-300 mt-2';error.textContent=item.error;const payload=document.createElement('pre');payload.className='text-xs overflow-auto mt-2 max-h-40';payload.textContent=new TextDecoder().decode(new Uint8Array(item.payload));const retry=document.createElement('button');retry.className='text-xs text-sky-400 mt-2';retry.textContent='Republish original JSON';retry.addEventListener('click',async()=>{try{await request('/deadletters/'+item.id+'/retry',{method:'POST'});showToast('Republished; original dead letter retained')}catch(e){showToast(e.message,'error')}});card.append(title,error,payload,retry);list.append(card)}
}
async function start(){await refresh(true);renderMappingsList();loadMappingIntoEditor();populateRuntimeForm();populateAdvanced();await loadSample(false)}
start().catch(e=>showToast(e.message,'error'));setInterval(()=>refresh(),1000);
