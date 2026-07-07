/**
 * AUDITOR-01 — The Network's Conscience
 * Joins GECKO's event bus as a passive listener: hears every STATUS heartbeat
 * and alert from all agents through ONE connection — zero URL configuration.
 * Job 1 (live):   liveness monitoring — silent agent → AGENT_DOWN alert.
 * Job 2 (12h):    Claude audits the collected telemetry — health, alert
 *                 patterns, cross-agent coherence, tuning suggestions.
 * When SUPREME LEADER exists, its decision logs join the same audit loop.
 */

const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const fetch = require('node-fetch');
const http = require('http');
const cors = require('cors');
const path = require('path');

const PORT = process.env.PORT || 3016;
const GECKO_URL = process.env.GECKO_URL || 'wss://gecko-01-agent-production.up.railway.app/?agent=AUDITOR-01';
const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY || '';
const ANTHROPIC_MODEL = process.env.ANTHROPIC_MODEL || 'claude-haiku-4-5';
const AUDIT_INTERVAL_MS = parseInt(process.env.AUDIT_INTERVAL_MS || '43200000'); // 12h
const SILENT_MS = parseInt(process.env.SILENT_MS || '900000');                   // 15 min → down
const FIRST_AUDIT_DELAY_MS = parseInt(process.env.FIRST_AUDIT_DELAY_MS || '3600000'); // 1h of telemetry first

const state = {
  startTime: Date.now(), geckoConnected: false,
  agents: {},          // agentId → { lastSeen, stats, statusCount, down }
  alertLog: [],        // recent alerts heard on the bus (capped)
  eventCounts: {},     // agentId → count in window
  audits: [],          // last reports
  auditCount: 0, findingCount: 0,
  auditing: false,
  errors: [], lastError: null,
};

function reportError(msg){ if(state.lastError===msg)return; state.lastError=msg;
  state.errors.push({time:new Date().toISOString(),message:msg}); state.errors=state.errors.slice(-10);
  emit('ERROR','audit.error',{message:msg},'HIGH'); }

// ─── Passive listener on GECKO's bus ──────────────────────────────────────────
function ingest(msg) {
  // GECKO rebroadcasts other agents' heartbeats as topic 'gecko.agent.status'
  // with the REAL agent id nested in data — unwrap it so the roster splits correctly.
  let id = msg.agentId;
  let isStatus = msg.type === 'STATUS' || msg.topic === 'agent.status';
  let nestedStats = null;
  if (msg.topic === 'gecko.agent.status' && msg.data?.agentId) {
    id = msg.data.agentId;
    isStatus = true;
    nestedStats = msg.data.stats || null;
  }
  if (!id || id === 'AUDITOR-01') return;
  // STATUS heartbeats (forwarded by gecko) and any agent-tagged events count as life
  const a = state.agents[id] || { firstSeen: Date.now(), statusCount: 0, alertCount: 0, down: false };
  a.lastSeen = Date.now();
  state.eventCounts[id] = (state.eventCounts[id] || 0) + 1;
  if (isStatus) { a.statusCount++; a.stats = nestedStats || msg.stats || msg.data?.stats || a.stats; }
  if (msg.type === 'ALERT' || /alert/i.test(msg.topic || '')) {
    a.alertCount++;
    state.alertLog.unshift({ t: new Date().toISOString(), agent: id, topic: msg.topic, data: JSON.stringify(msg.data || {}).slice(0, 220) });
    state.alertLog = state.alertLog.slice(0, 300);
  }
  if (a.down) { a.down = false; emit('SYS', 'audit.agent.recovered', { agent: id }); }
  state.agents[id] = a;
}

// Liveness sweep
setInterval(() => {
  const now = Date.now();
  Object.entries(state.agents).forEach(([id, a]) => {
    if (!a.down && now - a.lastSeen > SILENT_MS) {
      a.down = true;
      state.findingCount++;
      emit('ALERT', 'audit.alert', {
        type: 'AGENT_DOWN', asset: id,
        message: `${id} silent for ${Math.round((now - a.lastSeen) / 60000)} minutes — no bus traffic`,
        recommendation: 'Check its Railway deploy logs; the network is missing a sense',
      }, 'HIGH');
    }
  });
}, 60000);

// ─── The Audit — Claude reads 12h of telemetry ────────────────────────────────
async function runAudit() {
  if (!ANTHROPIC_API_KEY) { reportError('ANTHROPIC_API_KEY not set — liveness-only mode'); return; }
  if (state.auditing) return;
  state.auditing = true;
  state.auditCount++;
  emit('SYS', 'audit.run.start', { audit: state.auditCount, model: ANTHROPIC_MODEL });
  try {
    const now = Date.now();
    const roster = Object.entries(state.agents).map(([id, a]) => ({
      agent: id, minutesSinceSeen: Math.round((now - a.lastSeen) / 60000),
      down: a.down, statusHeartbeats: a.statusCount, alertsFired: a.alertCount,
      eventsInWindow: state.eventCounts[id] || 0,
      latestStats: a.stats || null,
    }));
    const recentAlerts = state.alertLog.slice(0, 60);

    const prompt = `You are AUDITOR-01, the conscience of a 16-agent autonomous crypto trading network (paper-trading stage, pre-SUPREME-LEADER). Audit the last window of telemetry.

AGENT ROSTER (liveness + latest self-reported stats):
${JSON.stringify(roster, null, 1)}

RECENT ALERTS HEARD ON THE BUS (newest first, max 60):
${JSON.stringify(recentAlerts, null, 1)}

Produce ONLY a JSON object, no prose, no fences:
{
 "healthSummary": "<1-2 sentences on overall network health>",
 "coherence": "<do the context agents agree? e.g. MACRO regime vs SHERLOCK mood vs CROWD bias vs DEFILAMA tide — name agreements/conflicts>",
 "findings": [{"severity":"CRITICAL|WARN|INFO","agent":"<id or NETWORK>","finding":"<max 25 words>","suggestion":"<max 20 words>"}],
 "tuning": ["<up to 4 concrete parameter/threshold suggestions based on alert patterns>"],
 "grade": "<A|B|C|D letter grade for the network this window>"
}
Be strict and specific. Silent agents, alert storms, contradictory signals, or stats that look frozen are findings. If everything is healthy, say so with grade A and minimal findings.`;

    const res = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-api-key': ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01' },
      body: JSON.stringify({ model: ANTHROPIC_MODEL, max_tokens: 1600, messages: [{ role: 'user', content: prompt }] }),
      timeout: 60000,
    });
    if (!res.ok) throw new Error(`Anthropic ${res.status}`);
    const j = await res.json();
    let text = (j.content || []).map(c => c.text || '').join('').trim().replace(/^```(json)?/i, '').replace(/```$/, '').trim();
    const report = JSON.parse(text);
    report.at = new Date().toISOString();
    report.audit = state.auditCount;
    state.audits.unshift(report);
    state.audits = state.audits.slice(0, 10);
    (report.findings || []).forEach(f => {
      state.findingCount++;
      if (f.severity === 'CRITICAL' || f.severity === 'WARN') {
        emit('ALERT', 'audit.alert', {
          type: `AUDIT_${f.severity}`, asset: f.agent,
          message: f.finding, recommendation: f.suggestion,
        }, f.severity === 'CRITICAL' ? 'HIGH' : 'MED');
      }
    });
    state.eventCounts = {}; // reset window counters
    emit('AUDIT', 'audit.report', report);
    emit('SYS', 'audit.run.complete', { audit: state.auditCount, grade: report.grade, findings: (report.findings || []).length });
  } catch (err) { reportError('Audit: ' + err.message); }
  state.auditing = false;
}

// ─── App / Bus ────────────────────────────────────────────────────────────────
const app = express(); app.use(cors()); app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
function broadcast(e){const p=JSON.stringify({...e,agentId:'AUDITOR-01',timestamp:new Date().toISOString()});wss.clients.forEach(c=>{if(c.readyState===WebSocket.OPEN)c.send(p);});}
function emit(type,topic,data,severity='INFO'){broadcast({type,topic,data,severity});console.log(`[${new Date().toISOString()}] [${type}] [${topic}] ${JSON.stringify(data).substring(0,130)}`);}

// ─── GECKO link — the listener AND heartbeat ─────────────────────────────────
let geckoWs=null;
function connectGecko(){geckoWs=new WebSocket(GECKO_URL);
  geckoWs.on('open',()=>{state.geckoConnected=true;emit('SYS','audit.gecko.connected',{});});
  geckoWs.on('close',()=>{state.geckoConnected=false;setTimeout(connectGecko,5000);});
  geckoWs.on('error',()=>{});
  geckoWs.on('message',raw=>{try{ingest(JSON.parse(raw.toString()));}catch(e){}});}
connectGecko();
setInterval(()=>{if(geckoWs?.readyState===WebSocket.OPEN){geckoWs.send(JSON.stringify({type:'PING'}));
  const up=Object.values(state.agents).filter(a=>!a.down).length,total=Object.keys(state.agents).length;
  geckoWs.send(JSON.stringify({type:'STATUS',agentId:'AUDITOR-01',stats:{findings:state.findingCount,health:total?`${up}/${total}`:'—',mode:state.auditing?'auditing':'listening'}}));}},15000);

wss.on('connection',ws=>{
  ws.send(JSON.stringify({type:'SYS',topic:'audit.handshake',agentId:'AUDITOR-01',timestamp:new Date().toISOString(),
    data:{geckoConnected:state.geckoConnected,scoringEnabled:!!ANTHROPIC_API_KEY,model:ANTHROPIC_MODEL,
      agents:Object.fromEntries(Object.entries(state.agents).map(([k,v])=>[k,{...v}])),
      audits:state.audits,alertLog:state.alertLog.slice(0,40),
      stats:{uptime:Date.now()-state.startTime,audits:state.auditCount,findings:state.findingCount}}}));
  ws.on('message',raw=>{try{const m=JSON.parse(raw.toString());
    if(m.type==='PING')ws.send(JSON.stringify({type:'PONG',agentId:'AUDITOR-01'}));
    if(m.type==='AUDIT')runAudit();}catch(e){}});});

app.get('/health',(_,res)=>res.json({agent:'AUDITOR-01',status:'LIVE',geckoConnected:state.geckoConnected,
  uptime:Date.now()-state.startTime,audits:state.auditCount,findings:state.findingCount,
  agentsHeard:Object.keys(state.agents).length,down:Object.entries(state.agents).filter(([,a])=>a.down).map(([id])=>id),
  errors:state.errors.slice(-3)}));
app.get('/roster',(_,res)=>res.json({agent:'AUDITOR-01',agents:state.agents}));
app.get('/audits',(_,res)=>res.json({agent:'AUDITOR-01',audits:state.audits}));
app.post('/audit',(_,res)=>{runAudit();res.json({ok:true,message:'Audit started'});});
server.listen(PORT,()=>{
  console.log('\n╔════════════════════════════════════════════════╗');
  console.log('║   AUDITOR-01 — The Network Conscience          ║');
  console.log('║   Liveness · telemetry · Claude audits         ║');
  console.log('╚════════════════════════════════════════════════╝\n');
  console.log(`  HTTP  →  http://localhost:${PORT}`);
  console.log(`  Ear   →  GECKO bus (passive listener, zero config)`);
  console.log(`  Brain →  ${ANTHROPIC_API_KEY?ANTHROPIC_MODEL+' · audit every '+AUDIT_INTERVAL_MS/3600000+'h':'⚠ NO KEY — liveness-only'}\n`);
  setTimeout(runAudit, FIRST_AUDIT_DELAY_MS);
  setInterval(runAudit, AUDIT_INTERVAL_MS);
});
process.on('SIGTERM',()=>process.exit(0)); process.on('SIGINT',()=>process.exit(0));
