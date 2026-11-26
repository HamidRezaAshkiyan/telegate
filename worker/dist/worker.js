// src/bridge.ts
function renderBridgeHtml(cfg, bootstrapToken, origin) {
  let relayBase = origin.endsWith("/") ? origin : origin + "/";
  return `<!doctype html>
<html><head><meta charset="utf-8"><meta name="referrer" content="no-referrer"><title>OK</title></head>
<body><script>
(()=>{
'use strict';
const fragment=(typeof location!=='undefined'&&location.hash)||'';
const androidNonce=/^#android=([A-Za-z0-9_-]{43})$/.exec(fragment)?.[1]||'';
try{if(location.search)history.replaceState(null,'',location.pathname+location.hash)}catch(_){}
const C=${JSON.stringify({
    relayBase,
    bootstrap: bootstrapToken,
    carrier: cfg.carrier,
    sessionPath: cfg.sessionPath,
    wsPath: cfg.wsPath,
    upPath: cfg.upPath,
    downPath: cfg.downPath,
    wsAutoFallback: cfg.wsAutoFallback,
    wsBatch: cfg.wsBatchBytes,
    wsHighWater: cfg.wsBufferHighWater,
    laneBatch: cfg.laneBatchBytes,
    laneHighWater: cfg.laneBufferHighWater,
    httpsUpBatch: cfg.httpsUpBatch,
    wsInitRetries: cfg.wsInitRetries,
    laneOpenTimeout: cfg.laneOpenTimeoutMs,
    idleTimeout: cfg.idleTimeoutMs
  })};
const baseOrigin=(typeof location!=='undefined'&&location.origin&&location.origin!=='null')?(location.origin+'/'):C.relayBase;
let initialized=false,createStarted=false,port=null,closed=false,sessionToken='',carrier=C.carrier,upSeq=1,downCursor='0';
let muxWs=null,muxConnecting=false,muxFallback=false,pingTimer=0,wsLastRecv=0,reconnects=0;
let adaptiveWsBatch=C.wsBatch,adaptiveLaneBatch=C.laneBatch,upBatchCap=C.httpsUpBatch;
let upRunning=false,pollCtrl=null;
const prePending=[],muxPending=[],upPending=[],lanes=new Map(),closedLanes=new Set(),openStreams=new Set();

const emitStatus=s=>{try{if(port&&!closed)port.postMessage({t:'status',state:s})}catch(_){}};
const emitTraffic=(up,down)=>{try{if(port&&!closed)port.postMessage({t:'traffic',up,down})}catch(_){}};
const emitData=buf=>{try{if(port&&!closed)port.postMessage(buf,[buf])}catch(_){}};
const pause=ms=>new Promise(r=>setTimeout(r,ms));
const absUrl=p=>new URL(p.replace(/^\\//,''),baseOrigin).toString();
const wsUrl=p=>absUrl(p).replace(/^http/i,'ws');

function splitFrames(buf){
  const b=buf instanceof Uint8Array?buf:new Uint8Array(buf);
  const v=new DataView(b.buffer,b.byteOffset,b.byteLength);
  const out=[];let o=0;
  while(o+8<=b.length){
    const sz=v.getUint32(o+4,false);
    const end=o+8+sz;if(end>b.length)break;
    out.push({type:b[o],id:(b[o+1]<<16)|(b[o+2]<<8)|b[o+3],raw:b.subarray(o,end)});
    o=end;
  }
  return out;
}

function concatParts(parts,limit){
  let total=0,take=0;
  while(take<parts.length){
    const len=parts[take].byteLength;
    if(take>0&&total+len>limit)break;
    total+=len;take++;
  }
  if(take===0)return null;
  if(take===1)return parts.shift();
  const merged=new Uint8Array(total);let off=0;
  for(let i=0;i<take;i++){const p=parts.shift();merged.set(p,off);off+=p.byteLength;}
  return merged;
}

function closeFrame(id){
  return new Uint8Array([0x03,(id>>>16)&255,(id>>>8)&255,id&255,0,0,0,0]);
}

function pingFrame(){
  const b=new Uint8Array(12);b[0]=0x05;b[7]=4;
  new DataView(b.buffer).setUint32(8,Math.floor(Date.now()/1000),false);
  return b;
}

function fail(){
  if(closed)return;
  emitStatus('failed');
  try{if(port)port.postMessage({t:'close'})}catch(_){}
  closeBridge(true);
}

function closeBridge(notifyServer){
  if(closed)return;
  closed=true;
  stopHeartbeat();
  if(pollCtrl)try{pollCtrl.abort()}catch(_){}
  for(const l of lanes.values()){clearTimeout(l.openTimer);if(l.ws)try{l.ws.close()}catch(_){}}
  lanes.clear();
  if(muxWs)try{muxWs.close()}catch(_){}
  if(notifyServer&&sessionToken){
    fetch(absUrl(C.sessionPath),{method:'DELETE',headers:{Authorization:'Bearer '+sessionToken},keepalive:true,cache:'no-store'}).catch(()=>{});
  }
  try{if(port&&port.close)port.close()}catch(_){}
}

async function createSession(first){
  try{
    emitStatus('connecting');
    let res=null;
    for(let a=0;a<4&&!closed;a++){
      try{
        res=await fetch(absUrl(C.sessionPath),{
          method:'POST',
          headers:{Authorization:'Bearer '+C.bootstrap,'Content-Type':'application/octet-stream'},
          body:first,
          cache:'no-store'
        });
        if(res.status===200)break;
        if(res.status===503||res.status===429){await pause(800*(a+1));continue;}
        throw new Error('session '+res.status);
      }catch(err){if(a===3)throw err;await pause(400*(a+1));}
    }
    if(!res||res.status!==200)throw new Error('session rejected');
    sessionToken=res.headers.get('x-session-token')||'';
    downCursor=res.headers.get('x-down-cursor')||'0';
    const serverCarrier=res.headers.get('x-carrier-mode');
    if(serverCarrier)carrier=serverCarrier;
    if(!sessionToken)throw new Error('no token');
    const welcome=await res.arrayBuffer();
    if(closed)return;
    if(carrier==='websocket')await openMux();
    if(closed)return;
    // Hand WELCOME back to Telegram client \u2014 required before Telegram opens any streams
    emitData(welcome);
    emitStatus('connected');
    for(const buf of prePending.splice(0))sendFromClient(buf);
    if(carrier==='https')runHttpsPoll();
  }catch(_){fail();}
}

function handleIncoming(raw){
  wsLastRecv=Date.now();
  const ab=raw instanceof ArrayBuffer?raw:raw.buffer.slice(raw.byteOffset,raw.byteOffset+raw.byteLength);
  const frames=splitFrames(ab);
  let hasForward=false;
  for(const f of frames){
    if(f.type===0x05&&f.id===0){
      const pong=f.raw.slice();pong[0]=0x06;
      if(muxWs&&muxWs.readyState===1)muxWs.send(pong);
    }else if(f.type===0x06&&f.id===0){
      // pong received
    }else{
      if(f.type===0x03)openStreams.delete(f.id);
      hasForward=true;
    }
  }
  if(hasForward){
    emitTraffic(0,ab.byteLength);
    emitData(ab);
  }
}

function startHeartbeat(){
  stopHeartbeat();
  wsLastRecv=Date.now();
  pingTimer=setInterval(()=>{
    if(!muxWs||muxWs.readyState!==1)return;
    if(Date.now()-wsLastRecv>C.idleTimeout){try{muxWs.close(4000,'idle')}catch(_){}return;}
    try{muxWs.send(pingFrame())}catch(_){}
  },20000);
}
function stopHeartbeat(){if(pingTimer){clearInterval(pingTimer);pingTimer=0;}}

function flushMux(){
  if(!muxWs||muxWs.readyState!==1)return;
  if(muxWs.bufferedAmount>C.wsHighWater){
    adaptiveWsBatch=Math.max(16384,adaptiveWsBatch>>>1);
    setTimeout(flushMux,35);
    return;
  }
  while(muxPending.length&&muxWs.readyState===1&&muxWs.bufferedAmount<=C.wsHighWater){
    const batch=concatParts(muxPending,adaptiveWsBatch);
    if(!batch)break;
    muxWs.send(batch);
    emitTraffic(batch.byteLength,0);
  }
  if(muxPending.length)setTimeout(flushMux,25);
  else if(adaptiveWsBatch<C.wsBatch)adaptiveWsBatch=Math.min(C.wsBatch,adaptiveWsBatch+8192);
}

async function openMux(){
  if(closed||muxConnecting||(muxWs&&muxWs.readyState===1))return;
  muxConnecting=true;
  for(let attempt=0;attempt<C.wsInitRetries&&!closed;attempt++){
    try{
      await new Promise((resolve,reject)=>{
        const ws=new WebSocket(wsUrl(C.wsPath),'tproxy-v1.'+sessionToken);
        ws.binaryType='arraybuffer';
        const t=setTimeout(()=>{try{ws.close()}catch(_){}reject(new Error('timeout'))},8000);
        ws.onopen=()=>{clearTimeout(t);muxWs=ws;reconnects=0;startHeartbeat();flushMux();resolve();};
        ws.onmessage=e=>handleIncoming(e.data);
        ws.onerror=()=>{clearTimeout(t);reject(new Error('ws error'));};
        ws.onclose=e=>{
          clearTimeout(t);
          if(muxWs===ws){
            muxWs=null;stopHeartbeat();
            if(!closed){
              for(const id of openStreams)emitData(closeFrame(id).buffer);
              openStreams.clear();
              muxPending.length=0;
              emitStatus('reconnecting');
              setTimeout(()=>openMux().then(()=>emitStatus('connected')).catch(()=>{}),e.code===1012?50:Math.min(4000,300*(++reconnects)));
            }
          }
        };
      });
      muxConnecting=false;
      return;
    }catch(_){await pause(300*(attempt+1));}
  }
  muxConnecting=false;
  if(!closed)fail();
}

function openLane(lane){
  if(closed||lane.dead)return;
  const ws=new WebSocket(wsUrl(C.wsPath),'tproxy-lane-v1.'+sessionToken+'.'+lane.id);
  ws.binaryType='arraybuffer';
  lane.ws=ws;
  lane.openTimer=setTimeout(()=>{
    if(!lane.opened&&!lane.dead){
      try{ws.close()}catch(_){}
      fallbackLane(lane);
    }
  },C.laneOpenTimeout);
  ws.onopen=()=>{
    clearTimeout(lane.openTimer);lane.opened=true;
    flushLane(lane);
  };
  ws.onmessage=e=>handleIncoming(e.data);
  ws.onerror=()=>{if(!lane.opened)fallbackLane(lane);};
  ws.onclose=()=>{
    clearTimeout(lane.openTimer);
    if(!lane.opened){fallbackLane(lane);return;}
    if(!lane.dead){
      lane.dead=true;lanes.delete(lane.id);closedLanes.add(lane.id);
      emitData(closeFrame(lane.id).buffer);
    }
  };
}

function flushLane(lane){
  if(lane.dead||!lane.ws||lane.ws.readyState!==1)return;
  if(lane.ws.bufferedAmount>C.laneHighWater){
    adaptiveLaneBatch=Math.max(32768,adaptiveLaneBatch>>>1);
    setTimeout(()=>flushLane(lane),35);
    return;
  }
  while(lane.pending.length&&lane.ws.readyState===1&&lane.ws.bufferedAmount<=C.laneHighWater){
    const batch=concatParts(lane.pending,adaptiveLaneBatch);
    if(!batch)break;
    lane.ws.send(batch);
    emitTraffic(batch.byteLength,0);
  }
  if(lane.pending.length)setTimeout(()=>flushLane(lane),25);
  else if(adaptiveLaneBatch<C.laneBatch)adaptiveLaneBatch=Math.min(C.laneBatch,adaptiveLaneBatch+16384);
}

function fallbackLane(lane){
  if(lane.dead)return;
  lane.dead=true;lanes.delete(lane.id);
  if(C.wsAutoFallback&&!lane.opened){
    muxFallback=true;
    for(const p of lane.pending)muxPending.push(p);
    lane.pending.length=0;
    openMux();
  }else{
    closedLanes.add(lane.id);
    emitData(closeFrame(lane.id).buffer);
  }
}

async function runHttpsUp(){
  if(upRunning||closed)return;
  upRunning=true;
  while(!closed&&upPending.length){
    const batch=concatParts(upPending,upBatchCap);
    if(!batch)break;
    const seq=upSeq++;
    const t0=Date.now();
    let ok=false;
    for(let a=0;a<4&&!closed;a++){
      try{
        const res=await fetch(absUrl(C.upPath),{
          method:'POST',
          headers:{Authorization:'Bearer '+sessionToken,'Content-Type':'application/octet-stream','X-Up-Seq':String(seq)},
          body:batch,cache:'no-store'
        });
        if(res.status===204){ok=true;emitTraffic(batch.byteLength,0);break;}
        if(res.status===503){await pause(1000);continue;}
        break;
      }catch(_){await pause(400*(a+1));}
    }
    if(!ok){fail();break;}
    const dt=Date.now()-t0;
    if(dt>2500)upBatchCap=Math.max(32768,upBatchCap>>>1);
    else if(dt<600&&upBatchCap<C.httpsUpBatch)upBatchCap=Math.min(C.httpsUpBatch,upBatchCap+16384);
  }
  upRunning=false;
}

async function runHttpsPoll(){
  while(!closed){
    try{
      pollCtrl=new AbortController();
      const res=await fetch(absUrl(C.downPath),{
        method:'GET',
        headers:{Authorization:'Bearer '+sessionToken,'X-Down-Cursor':downCursor},
        signal:pollCtrl.signal,cache:'no-store'
      });
      if(res.status===200){
        const next=res.headers.get('x-down-cursor');
        if(next)downCursor=next;
        handleIncoming(await res.arrayBuffer());
      }else if(res.status===204){
        const next=res.headers.get('x-down-cursor');
        if(next)downCursor=next;
      }else if(res.status===404){
        fail();return;
      }
    }catch(_){if(!closed)await pause(600);}
  }
}

function sendFromClient(buf){
  const frames=splitFrames(buf);
  for(const f of frames){
    if(f.type===0x01)openStreams.add(f.id);
    if(f.type===0x03)openStreams.delete(f.id);
  }
  if(carrier==='https'){
    upPending.push(new Uint8Array(buf));
    runHttpsUp();
    return;
  }
  if(carrier==='websocket'||muxFallback){
    muxPending.push(new Uint8Array(buf));
    if(muxWs&&muxWs.readyState===1)flushMux();else openMux();
    return;
  }
  for(const f of frames){
    if(f.id===0||closedLanes.has(f.id))continue;
    let lane=lanes.get(f.id);
    if(!lane){
      if(f.type!==0x01)continue;
      lane={id:f.id,ws:null,opened:false,dead:false,openTimer:0,pending:[]};
      lanes.set(f.id,lane);
      lane.pending.push(f.raw.slice());
      openLane(lane);
    }else{
      lane.pending.push(f.raw.slice());
      if(lane.opened)flushLane(lane);
    }
  }
}

function activatePort(nextPort){
  initialized=true;
  port=nextPort;
  port.onmessage=ev=>{
    const d=ev.data;
    if(d instanceof ArrayBuffer){
      if(!createStarted){createStarted=true;createSession(d);}
      else if(!sessionToken){prePending.push(d);}
      else{sendFromClient(d);}
    }else if(d&&d.t==='close'){
      closeBridge(true);
    }
  };
  if(port.start)port.start();
  emitStatus('connecting');
}

// Telegram Desktop WebView handshake (iframe hosted on http://127.0.0.1:<port>)
window.addEventListener('message',e=>{
  if(initialized||e.source!==parent||!e.data||typeof e.data!=='object')return;
  if(e.data.t!=='tproxy-init'||e.data.v!==1||!e.ports||e.ports.length!==1)return;
  try{
    const src=new URL(e.origin);
    if(src.protocol!=='http:'||src.hostname!=='127.0.0.1'||!src.port)return;
  }catch(_){return;}
  activatePort(e.ports[0]);
});

// Telegram Android WebView handshake (#android=<nonce> + TelegramWebProxy)
const androidBridge=globalThis.TelegramWebProxy;
if(!initialized&&androidNonce&&androidBridge&&typeof androidBridge.postMessage==='function'){
  const androidPort={
    onmessage:null,
    start(){},
    close(){androidBridge.onmessage=null;},
    postMessage(val){
      if(val instanceof ArrayBuffer){
        const frames=splitFrames(val);
        if(frames.length){
          for(const f of frames)androidBridge.postMessage(f.raw.slice().buffer);
        }else{
          androidBridge.postMessage(val);
        }
      }else{
        androidBridge.postMessage(JSON.stringify(val));
      }
    }
  };
  androidBridge.onmessage=ev=>{
    let d=ev.data;
    if(typeof d==='string'){try{d=JSON.parse(d)}catch(_){return}}
    if(androidPort.onmessage)androidPort.onmessage({data:d});
  };
  activatePort(androidPort);
  androidBridge.postMessage(JSON.stringify({t:'tproxy-android-init',v:1,nonce:androidNonce}));
}

window.addEventListener('pagehide',()=>closeBridge(true),{once:true});
})();
<\/script></body></html>`;
}

// src/crypto.ts
var te = new TextEncoder(), TOKEN_DOMAIN = te.encode("telegate-token-v1\0"), TOKEN_KIND_BOOTSTRAP = 1, TOKEN_KIND_SESSION = 2, TOKEN_KIND_CSRF = 3;
function concat(...parts) {
  let total = 0;
  for (let p of parts) total += p.length;
  let out = new Uint8Array(total), offset = 0;
  for (let p of parts)
    out.set(p, offset), offset += p.length;
  return out;
}
function reverse(bytes) {
  let out = new Uint8Array(bytes.length);
  for (let i = 0; i < bytes.length; i++)
    out[i] = bytes[bytes.length - 1 - i];
  return out;
}
function hexToBytes(hex) {
  let out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++)
    out[i] = parseInt(hex.substring(i * 2, i * 2 + 2), 16);
  return out;
}
function bytesToHex(bytes) {
  let out = "";
  for (let i = 0; i < bytes.length; i++)
    out += bytes[i].toString(16).padStart(2, "0");
  return out;
}
function b64uEncode(bytes) {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function b64uDecodeStrict(value) {
  if (!value || !/^[A-Za-z0-9_-]+$/.test(value)) return null;
  let pad = value.length % 4;
  if (pad === 1) return null;
  let b64 = value.replace(/-/g, "+").replace(/_/g, "/") + (pad ? "=".repeat(4 - pad) : "");
  try {
    let bin = atob(b64), out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  } catch {
    return null;
  }
}
function safeEqual(a, b) {
  let ab = te.encode(a), bb = te.encode(b);
  if (ab.length !== bb.length) return !1;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) diff |= ab[i] ^ bb[i];
  return diff === 0;
}
function bytesEqual(a, b) {
  if (a.length !== b.length) return !1;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i] ^ b[i];
  return diff === 0;
}
async function sha256(bytes) {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
}
function importHmac(raw, usages) {
  return crypto.subtle.importKey("raw", raw, { name: "HMAC", hash: "SHA-256" }, !1, usages);
}
function importAes(raw) {
  return crypto.subtle.importKey("raw", raw, { name: "AES-CTR" }, !1, ["encrypt"]);
}
function add128Into(iv, amount, out) {
  out.set(iv);
  let carry = Math.floor(amount);
  for (let i = 15; i >= 0 && carry > 0; i--) {
    let sum = out[i] + (carry & 255);
    out[i] = sum & 255, carry = Math.floor(carry / 256) + (sum >> 8);
  }
  return out;
}
async function ctrAt(key, iv, position, data, counterBuf) {
  let block = Math.floor(position / 16), skip = position % 16, counter = add128Into(iv, block, counterBuf ?? new Uint8Array(16));
  if (skip === 0)
    return new Uint8Array(
      await crypto.subtle.encrypt({ name: "AES-CTR", counter, length: 64 }, key, data)
    );
  let input = new Uint8Array(skip + data.length);
  return input.set(data, skip), new Uint8Array(
    await crypto.subtle.encrypt({ name: "AES-CTR", counter, length: 64 }, key, input)
  ).subarray(skip);
}
function parseSecret(hexValue) {
  if (!hexValue) return null;
  let hex = String(hexValue).trim().toLowerCase();
  return hex.startsWith("0x") && (hex = hex.substring(2)), /^[0-9a-f]+$/.test(hex) ? hex.length === 32 ? hexToBytes(hex) : hex.length === 34 && hex.startsWith("dd") ? hexToBytes(hex.substring(2)) : null : null;
}
async function issueToken(tokenKey, kind, ttlSeconds, mode, userSlot = 0) {
  let payload = new Uint8Array(24), view = new DataView(payload.buffer);
  payload[0] = kind & 255, payload[1] = mode & 255, view.setUint16(2, userSlot & 65535, !1), view.setUint32(4, Math.floor(Date.now() / 1e3) + ttlSeconds, !1), crypto.getRandomValues(payload.subarray(8, 24));
  let sigFull = new Uint8Array(
    await crypto.subtle.sign("HMAC", tokenKey, concat(TOKEN_DOMAIN, payload))
  );
  return b64uEncode(concat(payload, sigFull.subarray(0, 16)));
}
async function verifyToken(tokenKey, token, expectedKind) {
  let raw = b64uDecodeStrict(token);
  if (!raw || raw.length !== 40) return null;
  let payload = raw.subarray(0, 24), sig = raw.subarray(24, 40), expectedFull = new Uint8Array(
    await crypto.subtle.sign("HMAC", tokenKey, concat(TOKEN_DOMAIN, payload))
  );
  if (!bytesEqual(sig, expectedFull.subarray(0, 16))) return null;
  let kind = payload[0];
  if (kind !== expectedKind) return null;
  let view = new DataView(payload.buffer, payload.byteOffset, 24), mode = payload[1], userSlot = view.getUint16(2, !1), exp = view.getUint32(4, !1);
  return exp < Math.floor(Date.now() / 1e3) ? null : { kind, exp, mode, userSlot, nonce: payload.slice(8, 24) };
}

// src/config.ts
var VERSION = "1.0.0", PORT_MODE_BASE = 10, PROFILE_MODE_BASE = 20, USER_MODE = 100, WS_SUBREQ_SOFT_LIMIT = 46, KV_SETTINGS_KEY = "telegate_settings_v1", KV_USERS_KEY = "telegate_users_v1", KV_TTL_MS = 15e3, OPERATOR_PROFILES = [
  {
    id: "fast",
    mode: PROFILE_MODE_BASE + 0,
    label: "Fast (Home / Wi-Fi)",
    summary: "Multi-channel WebSocket lanes with 1 MiB chunks for maximum throughput.",
    carrier: "websocket-lanes",
    speedProfile: "fast",
    dcProfile: "normal"
  },
  {
    id: "mobile-mux",
    mode: PROFILE_MODE_BASE + 1,
    label: "Mobile Single-Channel (Mux)",
    summary: "Single multiplexed WebSocket with adaptive 32 KiB upload pacing for throttled carriers.",
    carrier: "websocket",
    speedProfile: "low-upload",
    dcProfile: "tolerant"
  },
  {
    id: "mobile-lanes",
    mode: PROFILE_MODE_BASE + 2,
    label: "Mobile Multi-Channel (Lanes)",
    summary: "WebSocket lanes with 64 KiB upload chunks and fast automatic mux fallback.",
    carrier: "websocket-lanes",
    speedProfile: "low-upload",
    dcProfile: "tolerant"
  },
  {
    id: "https-do",
    mode: PROFILE_MODE_BASE + 3,
    label: "HTTPS Long-Polling (DO)",
    summary: "Pure HTTPS transport for networks that block WebSocket upgrades (requires PROXY_DO).",
    carrier: "https",
    speedProfile: "balanced",
    dcProfile: "tolerant",
    requiresDo: !0
  }
], SPEED_PRESETS = {
  fast: {
    wsBatchBytes: 524288,
    wsBufferHighWater: 1048576,
    laneBatchBytes: 1048576,
    laneBufferHighWater: 2097152,
    httpsUpBatch: 262144,
    httpsDownBatch: 524288,
    wsInitRetries: 2,
    laneOpenTimeoutMs: 7500,
    idleTimeoutMs: 6e4
  },
  balanced: {
    wsBatchBytes: 65536,
    wsBufferHighWater: 262144,
    laneBatchBytes: 131072,
    laneBufferHighWater: 524288,
    httpsUpBatch: 131072,
    httpsDownBatch: 524288,
    wsInitRetries: 3,
    laneOpenTimeoutMs: 7e3,
    idleTimeoutMs: 65e3
  },
  "low-upload": {
    wsBatchBytes: 32768,
    wsBufferHighWater: 131072,
    laneBatchBytes: 65536,
    laneBufferHighWater: 262144,
    httpsUpBatch: 65536,
    httpsDownBatch: 393216,
    wsInitRetries: 4,
    laneOpenTimeoutMs: 5500,
    idleTimeoutMs: 75e3
  }
}, DC_PRESETS = {
  normal: {
    dcConnectTimeoutMs: 2200,
    dcTotalTimeoutMs: 7500,
    dcStaggerMs: 280,
    dcWriteTimeoutMs: 25e3
  },
  tolerant: {
    dcConnectTimeoutMs: 3200,
    dcTotalTimeoutMs: 9500,
    dcStaggerMs: 350,
    dcWriteTimeoutMs: 3e4
  }
}, TELEGRAM_DCS = {
  1: {
    ipv4: ["149.154.175.50", "149.154.175.53", "149.154.175.54"],
    ipv6: ["2001:b28:f23d:f001::a"]
  },
  2: {
    ipv4: ["149.154.167.51", "149.154.167.50", "149.154.167.40", "149.154.167.41"],
    ipv6: ["2001:67c:4e8:f002::a"]
  },
  3: {
    ipv4: ["149.154.175.100", "149.154.175.101"],
    ipv6: ["2001:b28:f23d:f003::a"]
  },
  4: {
    ipv4: ["149.154.167.91", "149.154.167.92", "149.154.167.90"],
    ipv6: ["2001:67c:4e8:f004::a"]
  },
  5: {
    ipv4: ["91.108.56.156", "91.108.56.165", "91.108.56.170"],
    ipv6: ["2001:b28:f23f:f005::a"]
  },
  203: {
    ipv4: ["91.105.192.110"],
    ipv6: []
  }
}, isolateStart = 0;
function getIsolateUptimeMs() {
  let now = Date.now();
  return isolateStart === 0 && (isolateStart = now), Math.max(0, now - isolateStart);
}
var STATS = {
  requests: 0,
  decoyServed: 0,
  bridgeOk: 0,
  bridgeRejects: 0,
  sessionCreateOk: 0,
  sessionCreateRejects: 0,
  wsLanesOpened: 0,
  wsMuxOpened: 0,
  wsRejects: 0,
  httpsSessions: 0,
  sessions: 0,
  sessionsActive: 0,
  streams: 0,
  streamsHeaderOk: 0,
  streamsHeaderFail: 0,
  dcAttempts: 0,
  dcOk: 0,
  dcOk443: 0,
  dcOk80: 0,
  dcOk5222: 0,
  dcOkIpv6: 0,
  dcFails: 0,
  dcTimeouts: 0,
  bytesUp: 0,
  bytesDown: 0,
  rateLimited: 0
}, LOG = [], LOG_LIMIT = 100;
function sanitizeDetail(detail, secrets = []) {
  let out = String(detail || "").slice(0, 200);
  for (let s of secrets)
    s && s.length >= 6 && (out = out.split(s).join("[REDACTED]"));
  return out.replace(/Bearer\s+[A-Za-z0-9_.-]+/gi, "Bearer [REDACTED]");
}
function logEvent(event, detail = "", secrets = []) {
  LOG.length >= LOG_LIMIT && LOG.shift(), LOG.push({ at: Date.now(), event, detail: sanitizeDetail(detail, secrets) });
}
function cleanPath(raw, fallback) {
  let v = (raw || "").trim();
  return !v || !v.startsWith("/") || v.includes("?") || v.includes("..") ? fallback : v;
}
function normalizeCarrier(raw) {
  let v = (raw || "").trim().toLowerCase();
  return v === "websocket" || v === "ws" ? "websocket" : v === "https" || v === "http" ? "https" : "websocket-lanes";
}
function normalizeSpeed(raw) {
  let v = (raw || "").trim().toLowerCase();
  return v === "fast" || v === "low-upload" ? v : "balanced";
}
function normalizeDc(raw) {
  return (raw || "").trim().toLowerCase() === "tolerant" ? "tolerant" : "normal";
}
var cachedSettings = null, cachedUsers = [], kvCachedAt = 0;
async function loadKvState(env, forceRefresh = !1) {
  if (!env.SETTINGS_KV) return { settings: null, users: [] };
  let now = Date.now();
  if (!forceRefresh && kvCachedAt > 0 && now - kvCachedAt < KV_TTL_MS)
    return { settings: cachedSettings, users: cachedUsers };
  try {
    let [rawSettings, rawUsers] = await Promise.all([
      env.SETTINGS_KV.get(KV_SETTINGS_KEY, "json"),
      env.SETTINGS_KV.get(KV_USERS_KEY, "json")
    ]);
    cachedSettings = rawSettings ? {
      carrier: normalizeCarrier(rawSettings.carrier),
      wsAutoFallback: rawSettings.wsAutoFallback !== !1,
      speedProfile: normalizeSpeed(rawSettings.speedProfile),
      dcProfile: normalizeDc(rawSettings.dcProfile)
    } : null, cachedUsers = Array.isArray(rawUsers) ? rawUsers.filter(
      (u) => u && typeof u.slot == "number" && u.slot >= 1 && u.slot <= 65535 && typeof u.secretHex == "string" && /^[0-9a-f]{32}$/.test(u.secretHex)
    ) : [], kvCachedAt = now;
  } catch {
  }
  return { settings: cachedSettings, users: cachedUsers };
}
function invalidateKvCache() {
  kvCachedAt = 0;
}
var te2 = new TextEncoder();
async function buildRuntimeConfig(env, forceRefresh = !1) {
  let adminKey = (env.ADMIN_KEY || "").trim(), { settings: kvSettings, users } = await loadKvState(env, forceRefresh), secretBytes = parseSecret(env.SECRET);
  secretBytes || (secretBytes = (await sha256(te2.encode(`telegate-master-secret-v1
${adminKey}`))).subarray(0, 16));
  let secretHex = bytesToHex(secretBytes), tokenRaw = await sha256(te2.encode(`telegate-token-key-v1
${secretHex}
${adminKey}`)), tokenKey = await importHmac(tokenRaw, ["sign", "verify"]), makeBridgeKeys = async (raw16) => [
    await importHmac(raw16, ["verify"]),
    await importHmac(concat(Uint8Array.of(221), raw16), ["verify"])
  ], masterBridgeKeys = await makeBridgeKeys(secretBytes), profileSecrets = {};
  for (let prof of OPERATOR_PROFILES) {
    let bytes = (await sha256(te2.encode(`telegate-profile-secret-v1
${secretHex}
${prof.id}`))).subarray(0, 16);
    profileSecrets[prof.id] = {
      bytes,
      hex: bytesToHex(bytes),
      keys: await makeBridgeKeys(bytes)
    };
  }
  let userKeys = /* @__PURE__ */ new Map();
  for (let entry of users) {
    if (entry.revoked) continue;
    let bytes = hexToBytes(entry.secretHex);
    userKeys.set(entry.slot, {
      bytes,
      keys: await makeBridgeKeys(bytes),
      entry
    });
  }
  let hasDo = !!env.PROXY_DO, requestedCarrier = kvSettings?.carrier ?? normalizeCarrier(env.CARRIER), carrier = requestedCarrier === "https" && !hasDo ? "websocket-lanes" : requestedCarrier, wsAutoFallback = kvSettings !== null ? kvSettings.wsAutoFallback : (env.WS_AUTO_FALLBACK || "true").toLowerCase() !== "false", speedProfile = kvSettings?.speedProfile ?? normalizeSpeed(env.SPEED_PROFILE), dcProfile = kvSettings?.dcProfile ?? normalizeDc(env.DC_PROFILE), sp = SPEED_PRESETS[speedProfile], dp = DC_PRESETS[dcProfile], extraHosts = (env.EXTRA_HOSTS || "").split(",").map((h) => h.trim().toLowerCase()).filter(Boolean), allowedHosts = (env.HOSTNAME || "*").split(",").map((h) => h.trim().toLowerCase()).filter(Boolean);
  return {
    adminKey,
    secretBytes,
    secretHex,
    tokenKey,
    masterBridgeKeys,
    profileSecrets,
    users,
    userKeys,
    extraHosts,
    allowedHosts,
    decoyUrl: (env.DECOY_URL || "").trim(),
    debug: env.DEBUG === "true" || env.DEBUG === "1",
    hasKv: !!env.SETTINGS_KV,
    hasDo,
    carrier,
    requestedCarrier,
    wsAutoFallback,
    speedProfile,
    dcProfile,
    sessionPath: cleanPath(env.SESSION_PATH, "/api/v1/session"),
    wsPath: cleanPath(env.WS_PATH, "/api/v1/ws"),
    upPath: cleanPath(env.UP_PATH, "/api/v1/up"),
    downPath: cleanPath(env.DOWN_PATH, "/api/v1/down"),
    dcPorts: [443, 80, 5222],
    dcConnectTimeoutMs: dp.dcConnectTimeoutMs,
    dcTotalTimeoutMs: dp.dcTotalTimeoutMs,
    dcStaggerMs: dp.dcStaggerMs,
    dcMaxAttempts: 4,
    dcMaxConcurrentDials: 4,
    dcWriteTimeoutMs: dp.dcWriteTimeoutMs,
    wsBatchBytes: sp.wsBatchBytes,
    wsBufferHighWater: sp.wsBufferHighWater,
    laneBatchBytes: sp.laneBatchBytes,
    laneBufferHighWater: sp.laneBufferHighWater,
    httpsUpBatch: sp.httpsUpBatch,
    httpsDownBatch: sp.httpsDownBatch,
    wsInitRetries: sp.wsInitRetries,
    laneOpenTimeoutMs: sp.laneOpenTimeoutMs,
    idleTimeoutMs: sp.idleTimeoutMs,
    bootstrapTtl: 3600,
    sessionTtl: 86400,
    maxStreams: 6,
    maxQueued: 16 * 1024 * 1024,
    streamWindow: 4 * 1024 * 1024,
    windowCoalesceThreshold: 262144,
    // Coalesce WINDOW grants up to 256 KiB
    dataChunk: 65536,
    httpsPollTimeoutMs: 25e3,
    httpsIdleTimeoutMs: 9e4,
    httpsDownDataCap: 4 * 1024 * 1024
  };
}
function resolveProfileConfig(cfg, mode) {
  let prof = OPERATOR_PROFILES.find((p) => p.mode === mode);
  if (!prof) return cfg;
  let sp = SPEED_PRESETS[prof.speedProfile], dp = DC_PRESETS[prof.dcProfile], carrier = prof.carrier === "https" && !cfg.hasDo ? "websocket" : prof.carrier;
  return {
    ...cfg,
    carrier,
    speedProfile: prof.speedProfile,
    dcProfile: prof.dcProfile,
    wsBatchBytes: sp.wsBatchBytes,
    wsBufferHighWater: sp.wsBufferHighWater,
    laneBatchBytes: sp.laneBatchBytes,
    laneBufferHighWater: sp.laneBufferHighWater,
    httpsUpBatch: sp.httpsUpBatch,
    httpsDownBatch: sp.httpsDownBatch,
    wsInitRetries: sp.wsInitRetries,
    laneOpenTimeoutMs: sp.laneOpenTimeoutMs,
    idleTimeoutMs: sp.idleTimeoutMs,
    dcConnectTimeoutMs: dp.dcConnectTimeoutMs,
    dcTotalTimeoutMs: dp.dcTotalTimeoutMs,
    dcStaggerMs: dp.dcStaggerMs,
    dcWriteTimeoutMs: dp.dcWriteTimeoutMs
  };
}

// src/decoy.ts
var PERMISSIONS_POLICY = "accelerometer=(), autoplay=(), camera=(), clipboard-read=(), clipboard-write=(), display-capture=(), encrypted-media=(), fullscreen=(), geolocation=(), gyroscope=(), hid=(), idle-detection=(), magnetometer=(), microphone=(), midi=(), payment=(), picture-in-picture=(), publickey-credentials-create=(), publickey-credentials-get=(), screen-wake-lock=(), serial=(), usb=(), web-share=(), xr-spatial-tracking=()", DECOY_THEMES = [
  {
    brand: "Northwind Telemetry",
    tagline: "Edge observability and lightweight metrics pipelines for modern teams.",
    accent: "#2563eb",
    articles: [
      ["Zero-Copy Ingestion at the Edge", "How regional collectors keep p99 ingest latency below 18ms without stateful queues."],
      ["Structured Log Retention Tiers", "Balancing hot queryability with cold object-store archives for high-volume services."],
      ["TLS 1.3 Session Resumption Notes", "Field measurements from multi-region load balancers across mobile carriers."]
    ]
  },
  {
    brand: "Cedarfield Notes",
    tagline: "Independent engineering essays on distributed systems, compilers, and storage.",
    accent: "#0f766e",
    articles: [
      ["Compaction Trade-offs in LSM Trees", "Measuring write amplification under mixed point-lookup and range-scan workloads."],
      ["Designing Predictable Rate Limiters", "Token buckets, leaky buckets, and sliding windows compared under bursty traffic."],
      ["Practical IPv6 Dual-Stack Failover", "Lessons learned implementing Happy Eyeballs in high-concurrency network clients."]
    ]
  },
  {
    brand: "Lumen Craft Studio",
    tagline: "Minimalist industrial lighting, ceramic fixtures, and architectural hardware.",
    accent: "#b45309",
    articles: [
      ["Warm-Dimming LED Diffusers", "Selecting frosted borosilicate lenses for glare-free workspace illumination."],
      ["Brushed Brass Surface Aging", "Natural patina timelines for unlacquered fixtures in coastal environments."],
      ["Acoustic Pendant Series", "Combining recycled felt baffles with high-CRI 97 linear light modules."]
    ]
  },
  {
    brand: "Boreal Botanicals",
    tagline: "Small-batch herbal infusions, single-origin teas, and seasonal tasting notes.",
    accent: "#15803d",
    articles: [
      ["High-Elevation Spring Harvests", "Why cooler nocturnal temperatures deepen floral aromatics in first-flush leaves."],
      ["Water Mineral Balance for Brewing", "Simple filtration adjustments that bring clarity to delicate oolong infusions."],
      ["Cold-Steep Extraction Guide", "12-hour refrigeration ratios for crisp, low-astringency summer pitchers."]
    ]
  }
];
function hashString(input) {
  let h = 2166136261;
  for (let i = 0; i < input.length; i++)
    h ^= input.charCodeAt(i), h = Math.imul(h, 16777619);
  return h >>> 0;
}
function escapeHtml(s) {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
function renderDynamicDecoy(host) {
  let dayBucket = Math.floor(Date.now() / 864e5), seed = hashString(`${host || "edge"}:${Math.floor(dayBucket / 7)}`), theme = DECOY_THEMES[seed % DECOY_THEMES.length], year = (/* @__PURE__ */ new Date()).getUTCFullYear(), buildId = (seed ^ 1513922065).toString(36).slice(0, 8), hostTitle = host ? escapeHtml(host.split(".")[0]) : "portal", cards = theme.articles.map(
    ([title, desc], idx) => `<article class="card"><h2>${escapeHtml(title)}</h2><p>${escapeHtml(desc)}</p><span class="meta">Note #${seed % 40 + idx + 10} \xB7 ${year}</span></article>`
  ).join("");
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escapeHtml(theme.brand)} \u2014 ${hostTitle}</title>
<style>
:root{color-scheme:light dark;--bg:#f8fafc;--fg:#0f172a;--card:#ffffff;--muted:#64748b;--accent:${theme.accent};--border:#e2e8f0}
@media(prefers-color-scheme:dark){:root{--bg:#0b1120;--fg:#e2e8f0;--card:#111827;--muted:#94a3b8;--border:#1e293b}}
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--fg);line-height:1.6}
header{max-width:860px;margin:0 auto;padding:48px 20px 24px}
h1{margin:0 0 8px;font-size:28px;letter-spacing:-.02em}
.tag{color:var(--muted);margin:0;font-size:15px}
main{max-width:860px;margin:0 auto;padding:12px 20px 56px;display:grid;gap:16px}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:20px}
.card h2{margin:0 0 6px;font-size:18px;color:var(--accent)}
.card p{margin:0 0 10px;font-size:14px}
.meta{font-size:12px;color:var(--muted)}
footer{max-width:860px;margin:0 auto;padding:20px;border-top:1px solid var(--border);color:var(--muted);font-size:12px;display:flex;justify-content:space-between}
</style>
</head>
<body>
<header><h1>${escapeHtml(theme.brand)}</h1><p class="tag">${escapeHtml(theme.tagline)}</p></header>
<main>${cards}</main>
<footer><span>\xA9 ${year} ${escapeHtml(theme.brand)}</span><span>ref:${buildId}</span></footer>
</body>
</html>`;
}
function isUnsafeDecoyHost(hostname, selfHost) {
  let h = hostname.toLowerCase().replace(/^\[|\]$/g, "");
  return !!(!h || selfHost && h === selfHost.toLowerCase() || h === "localhost" || h.endsWith(".localhost") || h.endsWith(".local") || h.endsWith(".internal") || /^(127\.|10\.|192\.168\.|169\.254\.|0\.|172\.(1[6-9]|2\d|3[01])\.)/.test(h) || /^(::1|fe80:|fc|fd)/i.test(h));
}
async function serveDecoy(decoyUrl, method, reqPath, selfHost) {
  if (STATS.decoyServed++, decoyUrl)
    try {
      let target = new URL(decoyUrl);
      if (target.protocol === "https:" && !isUnsafeDecoyHost(target.hostname, selfHost)) {
        let upstream = new URL(reqPath || "/", target.origin), res = await fetch(upstream.toString(), {
          method: method === "HEAD" ? "HEAD" : "GET",
          redirect: "manual",
          headers: { "User-Agent": "Mozilla/5.0 (compatible; EdgeMirror/1.0)" }
        });
        if (res.status >= 200 && res.status < 400) {
          let headers = new Headers(), ct = res.headers.get("content-type");
          return ct && headers.set("Content-Type", ct), headers.set("Cache-Control", "public, max-age=120"), headers.set("X-Content-Type-Options", "nosniff"), headers.set("Permissions-Policy", PERMISSIONS_POLICY), new Response(method === "HEAD" ? null : res.body, {
            status: res.status,
            headers
          });
        }
      }
    } catch {
    }
  let html = renderDynamicDecoy(selfHost);
  return new Response(method === "HEAD" ? null : html, {
    status: 200,
    headers: {
      "Content-Type": "text/html; charset=utf-8",
      "Cache-Control": "public, max-age=300",
      "X-Content-Type-Options": "nosniff",
      "Referrer-Policy": "no-referrer",
      "Permissions-Policy": PERMISSIONS_POLICY
    }
  });
}

// src/protocol.ts
var WELCOME = new Uint8Array([17, 0, 0, 0, 0, 0, 0, 0]), EMPTY = new Uint8Array(0), MAX_FRAME_SIZE = 1048576, MAX_BATCH_FRAMES = 4096, RingQueue = class {
  buf = [];
  head = 0;
  get length() {
    return this.buf.length - this.head;
  }
  push(item) {
    this.buf.push(item);
  }
  peek() {
    return this.head < this.buf.length ? this.buf[this.head] : void 0;
  }
  replaceHead(item) {
    this.head < this.buf.length && (this.buf[this.head] = item);
  }
  shift() {
    if (this.head >= this.buf.length) return;
    let item = this.buf[this.head];
    return this.buf[this.head] = void 0, this.head++, this.head >= 64 && this.head * 2 >= this.buf.length && (this.buf = this.buf.slice(this.head), this.head = 0), item;
  }
  clear() {
    this.buf.length = 0, this.head = 0;
  }
};
function encodeFrame(type, id, payload) {
  let out = new Uint8Array(8 + payload.length);
  return out[0] = type & 255, out[1] = id >>> 16 & 255, out[2] = id >>> 8 & 255, out[3] = id & 255, new DataView(out.buffer).setUint32(4, payload.length, !1), payload.length && out.set(payload, 8), out;
}
function encodeWindowFrame(id, amount) {
  let out = new Uint8Array(12);
  out[0] = 4, out[1] = id >>> 16 & 255, out[2] = id >>> 8 & 255, out[3] = id & 255;
  let view = new DataView(out.buffer);
  return view.setUint32(4, 4, !1), view.setUint32(8, amount >>> 0, !1), out;
}
function parseFrameBatch(bytes) {
  if (bytes.length === 0) return null;
  let view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength), out = [], offset = 0;
  for (; offset < bytes.length; ) {
    if (bytes.length - offset < 8 || out.length >= MAX_BATCH_FRAMES) return null;
    let type = bytes[offset], id = bytes[offset + 1] << 16 | bytes[offset + 2] << 8 | bytes[offset + 3], size = view.getUint32(offset + 4, !1), end = offset + 8 + size;
    if (size > MAX_FRAME_SIZE || end > bytes.length) return null;
    out.push({ type, id, payload: bytes.subarray(offset + 8, end) }), offset = end;
  }
  return out;
}
function tagKind(tag) {
  return tag.length !== 4 ? null : tag[0] === 238 && tag[1] === 238 && tag[2] === 238 && tag[3] === 238 ? "intermediate" : tag[0] === 221 && tag[1] === 221 && tag[2] === 221 && tag[3] === 221 ? "padded" : tag[0] === 239 && tag[1] === 239 && tag[2] === 239 && tag[3] === 239 ? "abridged" : null;
}
function safeDcHeaderPrefix(bytes) {
  if (bytes[0] === 239) return !1;
  let first4 = (bytes[0] << 24 | bytes[1] << 16 | bytes[2] << 8 | bytes[3]) >>> 0;
  return first4 === 1212498244 || // HEAD
  first4 === 1347375956 || // POST
  first4 === 1195725856 || // GET
  first4 === 1330664521 || // OPTI
  first4 === 369295618 || // TLS ClientHello
  first4 === 3722304989 || first4 === 4008636142 ? !1 : (bytes[4] << 24 | bytes[5] << 16 | bytes[6] << 8 | bytes[7]) >>> 0 !== 0;
}

// src/dc-dialer.ts
import { connect } from "cloudflare:sockets";
var DC_COOLDOWN = /* @__PURE__ */ new Map(), DC_COOLDOWN_TTL_MS = 3e4, DC_COOLDOWN_LIMIT = 64;
function markDcCooldown(ip, port, now = Date.now()) {
  if (DC_COOLDOWN.size >= DC_COOLDOWN_LIMIT) {
    let first = DC_COOLDOWN.keys().next().value;
    first !== void 0 && DC_COOLDOWN.delete(first);
  }
  DC_COOLDOWN.set(`${ip}:${port}`, now + DC_COOLDOWN_TTL_MS);
}
function clearDcCooldown(ip, port) {
  DC_COOLDOWN.delete(`${ip}:${port}`);
}
function isDcCooledDown(ip, port, now = Date.now()) {
  let until = DC_COOLDOWN.get(`${ip}:${port}`);
  return until ? until <= now ? (DC_COOLDOWN.delete(`${ip}:${port}`), !1) : !0 : !1;
}
function buildDcAttemptPlan(dcId, ports, maxAttempts = 4, now = Date.now()) {
  let entry = TELEGRAM_DCS[Math.abs(dcId)];
  if (!entry) return [];
  let allIps = [], maxLen = Math.max(entry.ipv4.length, entry.ipv6.length);
  for (let i = 0; i < maxLen; i++)
    i < entry.ipv4.length && allIps.push({ ip: entry.ipv4[i], isIpv6: !1 }), i < entry.ipv6.length && allIps.push({ ip: entry.ipv6[i], isIpv6: !0 });
  let fresh = [], cooled = [];
  for (let pIdx = 0; pIdx < ports.length; pIdx++) {
    let port = ports[pIdx];
    for (let iIdx = 0; iIdx < allIps.length; iIdx++) {
      let target = allIps[(iIdx + pIdx) % allIps.length], ep = { ip: target.ip, port, isIpv6: target.isIpv6 };
      isDcCooledDown(ep.ip, ep.port, now) ? cooled.push(ep) : fresh.push(ep);
    }
  }
  let ordered = [...fresh, ...cooled], selected = [], usedKeys = /* @__PURE__ */ new Set(), pushUnique = (ep) => {
    if (!ep) return;
    let k = `${ep.ip}:${ep.port}`;
    !usedKeys.has(k) && selected.length < maxAttempts && (usedKeys.add(k), selected.push(ep));
  };
  for (let port of ports)
    pushUnique(ordered.find((e) => e.port === port && !usedKeys.has(`${e.ip}:${e.port}`)));
  for (let ep of ordered) {
    if (selected.length >= maxAttempts) break;
    pushUnique(ep);
  }
  return selected;
}
async function dialTelegramDc(dcId, cfg, ctx) {
  let plan = buildDcAttemptPlan(dcId, cfg.dcPorts, cfg.dcMaxAttempts);
  if (plan.length === 0) throw new Error(`unknown dc=${dcId}`);
  let totalDeadline = Date.now() + cfg.dcTotalTimeoutMs, lastError = null;
  for (let i = 0; i < plan.length; i += 2) {
    if (ctx.isDead()) throw new Error("stream dead");
    let remaining = totalDeadline - Date.now();
    if (remaining < 350) throw lastError ?? new Error("dc connect budget exceeded");
    let pair = plan.slice(i, i + 2);
    try {
      return await raceStaggeredPair(pair, cfg, ctx, remaining);
    } catch (err) {
      lastError = err;
    }
  }
  throw logEvent("dc_fail", `dc=${Math.abs(dcId)} attempts=${plan.length}`), lastError ?? new Error("failed to connect to DC");
}
async function raceStaggeredPair(pair, cfg, ctx, remainingBudgetMs) {
  let attemptTimeout = Math.min(cfg.dcConnectTimeoutMs, remainingBudgetMs), dialOne = async (ep) => {
    if (ctx.isDead()) throw new Error("aborted");
    if (!ctx.tryReserveSubrequest()) throw new Error("subrequest budget reached");
    let acquired = await ctx.acquireDialSlot();
    if (!acquired || ctx.isDead())
      throw acquired && ctx.releaseDialSlot(), new Error("dial slot cancelled");
    STATS.dcAttempts++;
    let candidate = null, timer = null;
    try {
      let hostname = ep.isIpv6 ? `[${ep.ip}]` : ep.ip;
      if (candidate = connect({ hostname, port: ep.port }, { secureTransport: "off", allowHalfOpen: !1 }), candidate.closed.catch(() => {
      }), candidate.opened.catch(() => {
      }), await Promise.race([
        candidate.opened,
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error("connect timeout")), attemptTimeout);
        })
      ]), ctx.isDead()) {
        try {
          candidate.close().catch(() => {
          });
        } catch {
        }
        throw new Error("stream dead");
      }
      return clearDcCooldown(ep.ip, ep.port), STATS.dcOk++, ep.port === 443 ? STATS.dcOk443++ : ep.port === 80 ? STATS.dcOk80++ : ep.port === 5222 && STATS.dcOk5222++, ep.isIpv6 && STATS.dcOkIpv6++, { socket: candidate, ep };
    } catch (err) {
      if (ctx.isDead() || (STATS.dcFails++, err instanceof Error && /timeout/i.test(err.message) && STATS.dcTimeouts++, markDcCooldown(ep.ip, ep.port)), candidate)
        try {
          candidate.close().catch(() => {
          });
        } catch {
        }
      throw err;
    } finally {
      timer && clearTimeout(timer), ctx.releaseDialSlot();
    }
  };
  if (pair.length === 1)
    return (await dialOne(pair[0])).socket;
  let settled = !1, staggerTimer = null, p1 = dialOne(pair[0]), p2 = new Promise((resolve, reject) => {
    staggerTimer = setTimeout(() => {
      if (settled || ctx.isDead()) {
        reject(new Error("stagger cancelled"));
        return;
      }
      dialOne(pair[1]).then(resolve, reject);
    }, cfg.dcStaggerMs);
  }), wrap = (p) => p.then((res) => {
    if (settled) {
      try {
        res.socket.close().catch(() => {
        });
      } catch {
      }
      throw new Error("lost race");
    }
    return settled = !0, staggerTimer && clearTimeout(staggerTimer), res.socket;
  });
  return Promise.any([wrap(p1), wrap(p2)]);
}

// src/stream.ts
var Stream = class {
  session;
  id;
  phase = "header";
  header = new Uint8Array(64);
  headerLength = 0;
  dead = !1;
  socket = null;
  writer = null;
  reader = null;
  writeTimer = null;
  inQueue = new RingQueue();
  inRunning = !1;
  queuedLocal = 0;
  recvOutstanding = 0;
  pendingGrant = 0;
  grantScheduled = !1;
  sendCredit;
  creditResolve = null;
  clientReadKey = null;
  clientReadIv = null;
  dcWriteKey = null;
  dcWriteIv = null;
  clientReadPos = 64;
  dcWritePos = 64;
  // Reusable 16-byte AES-CTR counter buffer to avoid per-chunk allocations
  counterBuf = new Uint8Array(16);
  dialWaitCancel = null;
  downlinkWaitCancel = null;
  constructor(session, id) {
    this.session = session, this.id = id, this.sendCredit = session.cfg.streamWindow, STATS.streams++, session.streamCount++;
  }
  feed(payload) {
    if (this.dead || payload.length === 0) return;
    if (this.recvOutstanding += payload.length, this.recvOutstanding > this.session.cfg.streamWindow + 65536) {
      this.kill(!0);
      return;
    }
    let copy = payload.slice();
    if (this.inQueue.push(copy), this.queuedLocal += copy.length, this.session.queued += copy.length, this.session.queued > this.session.cfg.maxQueued) {
      this.kill(!0);
      return;
    }
    this.runIn();
  }
  dequeueReadyBatch() {
    let first = this.inQueue.shift();
    if (!first) return null;
    let maxBatch = this.session.cfg.dataChunk || 65536;
    if (this.inQueue.length === 0 || first.length >= maxBatch)
      return this.queuedLocal -= first.length, this.session.queued -= first.length, first;
    let parts = [first], total = first.length;
    for (; this.inQueue.length > 0; ) {
      let next = this.inQueue.peek();
      if (!next || total + next.length > maxBatch) break;
      this.inQueue.shift(), parts.push(next), total += next.length;
    }
    this.queuedLocal -= total, this.session.queued -= total;
    let merged = new Uint8Array(total), offset = 0;
    for (let part of parts)
      merged.set(part, offset), offset += part.length;
    return merged;
  }
  async runIn() {
    if (!(this.inRunning || this.dead)) {
      this.inRunning = !0;
      try {
        for (; !this.dead && this.inQueue.length > 0; ) {
          if (this.phase === "header") {
            let payload = this.inQueue.peek(), need = 64 - this.headerLength, take = Math.min(need, payload.length);
            this.header.set(payload.subarray(0, take), this.headerLength), this.headerLength += take, payload = payload.subarray(take), this.queuedLocal -= take, this.session.queued -= take, payload.length > 0 ? this.inQueue.replaceHead(payload) : this.inQueue.shift(), this.headerLength === 64 && (await this.init(), this.queueGrant(64, !0));
            continue;
          }
          let batch = this.dequeueReadyBatch();
          batch && await this.writeToDc(batch);
        }
        !this.dead && this.pendingGrant > 0 && this.flushGrant();
      } catch {
        this.kill(!0);
      } finally {
        this.inRunning = !1, !this.dead && this.inQueue.length > 0 && this.runIn();
      }
    }
  }
  async writeWithTimeout(bytes) {
    if (this.dead || !this.writer) throw new Error("stream dead");
    let timeoutMs = this.session.cfg.dcWriteTimeoutMs, timer = null;
    try {
      let writePromise = this.writer.write(bytes);
      writePromise.catch(() => {
      }), await Promise.race([
        writePromise,
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error("dc write timeout")), timeoutMs), this.writeTimer = timer;
        })
      ]);
    } finally {
      timer && clearTimeout(timer), this.writeTimer === timer && (this.writeTimer = null);
    }
  }
  async init() {
    let header = this.header, readKey = await sha256(concat(header.subarray(8, 40), this.session.secret)), readIv = header.slice(40, 56);
    this.clientReadKey = await importAes(readKey), this.clientReadIv = readIv;
    let tail = await ctrAt(
      this.clientReadKey,
      readIv,
      56,
      header.subarray(56, 64),
      this.counterBuf
    ), tag = tail.subarray(0, 4);
    if (!tagKind(tag))
      throw STATS.streamsHeaderFail++, logEvent("header_fail", "bad protocol tag"), new Error("bad tag");
    let dcId = new DataView(tail.buffer, tail.byteOffset + 4, 2).getInt16(0, !0);
    STATS.streamsHeaderOk++;
    let reversed = reverse(header.subarray(8, 56)), writeKey = await sha256(concat(reversed.subarray(0, 32), this.session.secret)), clientWriteIv = reversed.slice(32, 48), dcKeyMaterial = reverse(concat(writeKey, clientWriteIv));
    if (this.dcWriteKey = await importAes(dcKeyMaterial.subarray(0, 32)), this.dcWriteIv = dcKeyMaterial.slice(32, 48), this.dead) return;
    this.clientReadPos = 64, this.dcWritePos = 64;
    let socket = await dialTelegramDc(dcId, this.session.cfg, {
      isDead: () => this.dead,
      tryReserveSubrequest: () => this.session.tryReserveSubrequest(),
      acquireDialSlot: () => this.session.acquireDialSlot(this),
      releaseDialSlot: () => this.session.releaseDialSlot()
    });
    if (this.socket = socket, this.dead) {
      try {
        await socket.close();
      } catch {
      }
      return;
    }
    this.writer = socket.writable.getWriter(), this.reader = socket.readable.getReader();
    let dcHeader = new Uint8Array(64), safe = !1;
    for (let i = 0; i < 16 && !safe; i++)
      crypto.getRandomValues(dcHeader.subarray(0, 8)), safe = safeDcHeaderPrefix(dcHeader);
    safe || dcHeader.set([18, 52, 86, 120, 154, 188, 222, 240], 0), dcHeader.set(dcKeyMaterial, 8), dcHeader.set(tag, 56);
    let dcView = new DataView(dcHeader.buffer);
    dcView.setInt16(60, dcId, !0), dcView.setUint16(62, 0, !0);
    let encTail = await ctrAt(
      this.dcWriteKey,
      this.dcWriteIv,
      56,
      dcHeader.subarray(56, 64),
      this.counterBuf
    );
    if (dcHeader.set(encTail, 56), await this.writeWithTimeout(dcHeader), this.dead) return;
    this.phase = "ready";
    let pumpPromise = this.pump().catch(() => this.kill(!0));
    this.session.trackBackground && this.session.trackBackground(pumpPromise);
  }
  async writeToDc(payload) {
    if (this.dead || !this.clientReadKey || !this.clientReadIv || !this.dcWriteKey || !this.dcWriteIv)
      return;
    let plain = await ctrAt(
      this.clientReadKey,
      this.clientReadIv,
      this.clientReadPos,
      payload,
      this.counterBuf
    );
    if (this.clientReadPos += payload.length, this.dead) return;
    let encrypted = await ctrAt(
      this.dcWriteKey,
      this.dcWriteIv,
      this.dcWritePos,
      plain,
      this.counterBuf
    );
    this.dcWritePos += payload.length, await this.writeWithTimeout(encrypted), this.queueGrant(payload.length, !1);
  }
  async pump() {
    let reader = this.reader;
    if (reader) {
      try {
        for (; !this.dead; ) {
          if (this.sendCredit <= 0) {
            await this.waitCredit();
            continue;
          }
          if (this.session.waitDownlinkReady && (await this.session.waitDownlinkReady(this), this.dead))
            break;
          let { done, value } = await reader.read();
          if (done) break;
          if (!value || value.length === 0) continue;
          let offset = 0;
          for (; offset < value.length && !this.dead; ) {
            if (this.sendCredit <= 0) {
              await this.waitCredit();
              continue;
            }
            if (this.session.waitDownlinkReady && (await this.session.waitDownlinkReady(this), this.dead))
              break;
            let size = Math.min(value.length - offset, this.sendCredit, this.session.cfg.dataChunk);
            if (size <= 0) continue;
            let chunk = value.subarray(offset, offset + size);
            this.sendCredit -= size, this.session.sendFrame(encodeFrame(2, this.id, chunk), !1), offset += size;
          }
        }
      } catch {
      }
      this.kill(!0);
    }
  }
  waitCredit() {
    return this.dead || this.sendCredit > 0 ? Promise.resolve() : new Promise((resolve) => {
      this.creditResolve = resolve;
    });
  }
  addCredit(amount) {
    if (!this.dead && (this.sendCredit = Math.min(4294967295, this.sendCredit + amount), this.creditResolve)) {
      let fn = this.creditResolve;
      this.creditResolve = null, fn();
    }
  }
  /**
   * Coalesces WINDOW credit frames so we don't spam a 12-byte WS frame on every
   * single writeToDc(). Flushes immediately once accumulated >= threshold (256 KiB)
   * or on microtask when the uplink queue finishes draining.
   */
  queueGrant(amount, immediate) {
    this.dead || amount <= 0 || (this.recvOutstanding = Math.max(0, this.recvOutstanding - amount), this.pendingGrant += amount, immediate || this.pendingGrant >= this.session.cfg.windowCoalesceThreshold ? this.flushGrant() : this.grantScheduled || (this.grantScheduled = !0, queueMicrotask(() => {
      this.grantScheduled = !1, !this.dead && this.pendingGrant > 0 && this.inQueue.length === 0 && this.flushGrant();
    })));
  }
  flushGrant() {
    if (this.dead || this.pendingGrant <= 0) return;
    let amt = this.pendingGrant;
    this.pendingGrant = 0, this.session.sendFrame(encodeWindowFrame(this.id, amt), !0);
  }
  kill(notify) {
    if (!this.dead) {
      if (this.dead = !0, this.writeTimer && (clearTimeout(this.writeTimer), this.writeTimer = null), this.dialWaitCancel) {
        let fn = this.dialWaitCancel;
        this.dialWaitCancel = null;
        try {
          fn();
        } catch {
        }
      }
      if (this.downlinkWaitCancel) {
        let fn = this.downlinkWaitCancel;
        this.downlinkWaitCancel = null;
        try {
          fn();
        } catch {
        }
      }
      if (this.session.streams.delete(this.id), this.session.remember(this.id), this.session.queued = Math.max(0, this.session.queued - this.queuedLocal), this.queuedLocal = 0, this.inQueue.clear(), this.creditResolve) {
        let fn = this.creditResolve;
        this.creditResolve = null, fn();
      }
      if (this.writer) {
        try {
          this.writer.releaseLock();
        } catch {
        }
        this.writer = null;
      }
      if (this.reader) {
        try {
          this.reader.cancel().catch(() => {
          }), this.reader.releaseLock();
        } catch {
        }
        this.reader = null;
      }
      if (this.socket) {
        try {
          this.socket.close().catch(() => {
          });
        } catch {
        }
        this.socket = null;
      }
      notify && !this.session.closed && this.session.sendFrame(encodeFrame(3, this.id, EMPTY), !0), this.session.onStreamClosed(this.id);
    }
  }
};

// src/durable-object.ts
var ProxySessionDO = class {
  state;
  env;
  session = null;
  constructor(state, env) {
    this.state = state, this.env = env;
  }
  async fetch(request) {
    let url = new URL(request.url), auth = request.headers.get("authorization") || "";
    if (!auth.startsWith("Bearer ")) return new Response(null, { status: 404 });
    let token = auth.substring(7), cfg = await buildRuntimeConfig(this.env), verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
    if (!verified) return new Response(null, { status: 404 });
    if (request.method === "DELETE" && url.pathname === "/session")
      return this.session?.dispose(), this.session = null, new Response(null, { status: 204 });
    if (request.method === "POST" && url.pathname === "/init") {
      let effective = resolveProfileConfig(cfg, verified.mode), secret = this.resolveSecret(cfg, verified.mode, verified.userSlot);
      return secret ? (this.session?.dispose(), this.session = new HttpSession(effective, secret, this.state), await this.state.storage.setAlarm(Date.now() + effective.httpsIdleTimeoutMs), new Response(null, { status: 204 })) : new Response(null, { status: 404 });
    }
    return !this.session || this.session.closed ? new Response(null, { status: 404 }) : (await this.state.storage.setAlarm(Date.now() + this.session.cfg.httpsIdleTimeoutMs), request.method === "POST" && url.pathname === "/up" ? this.session.handleUp(request) : request.method === "GET" && url.pathname === "/down" ? this.session.handleDown(request) : new Response(null, { status: 404 }));
  }
  async alarm() {
    this.session && (Date.now() - this.session.lastActivity >= this.session.cfg.httpsIdleTimeoutMs ? (this.session.dispose(), this.session = null) : await this.state.storage.setAlarm(Date.now() + this.session.cfg.httpsIdleTimeoutMs));
  }
  resolveSecret(cfg, mode, userSlot) {
    if (userSlot > 0)
      return cfg.userKeys.get(userSlot)?.bytes ?? null;
    for (let prof of Object.values(cfg.profileSecrets))
      ;
    let idx = mode - 20, keys = Object.keys(cfg.profileSecrets);
    return idx >= 0 && idx < keys.length ? cfg.profileSecrets[keys[idx]].bytes : cfg.secretBytes;
  }
}, HttpSession = class {
  cfg;
  secret;
  state;
  closed = !1;
  queued = 0;
  streamCount = 0;
  streams = /* @__PURE__ */ new Map();
  lastActivity = Date.now();
  tombstones = /* @__PURE__ */ new Set();
  tombstoneOrder = [];
  activeDials = 0;
  dialWaiters = [];
  nextUpSeq = 1;
  downCursor = 0;
  downQueue = [];
  downDataBytes = 0;
  lastBatchCursor = 0;
  lastBatchBytes = null;
  pollWaiter = null;
  constructor(cfg, secret, state) {
    this.cfg = cfg, this.secret = secret, this.state = state;
  }
  tryReserveSubrequest() {
    return !0;
  }
  acquireDialSlot(stream) {
    return this.closed || stream.dead ? Promise.resolve(!1) : this.activeDials < this.cfg.dcMaxConcurrentDials ? (this.activeDials++, Promise.resolve(!0)) : new Promise((resolve) => {
      let waiter = {
        done: !1,
        wake: (ok) => {
          waiter.done || (waiter.done = !0, stream.dialWaitCancel = null, resolve(ok));
        }
      };
      stream.dialWaitCancel = () => {
        let idx = this.dialWaiters.indexOf(waiter);
        idx >= 0 && this.dialWaiters.splice(idx, 1), waiter.wake(!1);
      }, this.dialWaiters.push(waiter);
    });
  }
  releaseDialSlot() {
    for (this.activeDials = Math.max(0, this.activeDials - 1); !this.closed && this.activeDials < this.cfg.dcMaxConcurrentDials && this.dialWaiters.length > 0; ) {
      let next = this.dialWaiters.shift();
      next && !next.done && (this.activeDials++, next.wake(!0));
    }
  }
  sendFrame(bytes, isControl) {
    if (!this.closed && !(!isControl && this.downDataBytes + bytes.length > this.cfg.httpsDownDataCap) && (this.downQueue.push({ bytes, isControl }), isControl || (this.downDataBytes += bytes.length), this.lastActivity = Date.now(), this.pollWaiter)) {
      let fn = this.pollWaiter;
      this.pollWaiter = null, fn();
    }
  }
  remember(id) {
    if (!this.tombstones.has(id)) {
      if (this.tombstoneOrder.length >= 4096) {
        let old = this.tombstoneOrder.shift();
        old !== void 0 && this.tombstones.delete(old);
      }
      this.tombstones.add(id), this.tombstoneOrder.push(id);
    }
  }
  onStreamClosed(_id) {
  }
  trackBackground(promise) {
    this.state.waitUntil(promise);
  }
  async handleUp(request) {
    this.lastActivity = Date.now();
    let seq = parseInt(request.headers.get("x-up-seq") || "0", 10);
    if (!Number.isFinite(seq) || seq <= 0) return new Response(null, { status: 400 });
    if (seq < this.nextUpSeq)
      return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
    if (seq > this.nextUpSeq)
      return new Response(null, {
        status: 503,
        headers: { "Retry-After": "1", "Cache-Control": "no-store" }
      });
    let body = new Uint8Array(await request.arrayBuffer()), frames = parseFrameBatch(body);
    if (!frames) return new Response(null, { status: 400 });
    this.nextUpSeq++;
    for (let f of frames)
      switch (f.type) {
        case 1:
          f.id > 0 && !this.streams.has(f.id) && this.streams.size < this.cfg.maxStreams ? this.streams.set(f.id, new Stream(this, f.id)) : this.sendFrame(encodeFrame(3, f.id, EMPTY), !0);
          break;
        case 2: {
          let s = this.streams.get(f.id);
          s ? s.feed(f.payload) : this.tombstones.has(f.id) || this.sendFrame(encodeFrame(3, f.id, EMPTY), !0);
          break;
        }
        case 3:
          this.streams.get(f.id)?.kill(!1);
          break;
        case 4:
          if (f.payload.length === 4) {
            let credit = new DataView(f.payload.buffer, f.payload.byteOffset, 4).getUint32(0, !1);
            this.streams.get(f.id)?.addCredit(credit);
          }
          break;
        case 5:
          this.sendFrame(encodeFrame(6, 0, f.payload), !0);
          break;
      }
    return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
  }
  async handleDown(request) {
    this.lastActivity = Date.now();
    let cursor = parseInt(request.headers.get("x-down-cursor") || "0", 10);
    if (cursor === this.lastBatchCursor && this.lastBatchBytes && this.downCursor > cursor)
      return new Response(this.lastBatchBytes, {
        status: 200,
        headers: {
          "Content-Type": "application/octet-stream",
          "Cache-Control": "no-store",
          "X-Down-Cursor": String(this.downCursor)
        }
      });
    if (this.downQueue.length === 0) {
      if (this.pollWaiter) {
        let prev = this.pollWaiter;
        this.pollWaiter = null, prev();
      }
      await new Promise((resolve) => {
        let timer = setTimeout(() => {
          this.pollWaiter === wake && (this.pollWaiter = null), resolve();
        }, this.cfg.httpsPollTimeoutMs), wake = () => {
          clearTimeout(timer), resolve();
        };
        this.pollWaiter = wake;
      });
    }
    if (this.downQueue.length === 0)
      return new Response(null, {
        status: 204,
        headers: { "Cache-Control": "no-store", "X-Down-Cursor": String(this.downCursor) }
      });
    let parts = [], total = 0, cap = this.cfg.httpsDownBatch;
    for (; this.downQueue.length > 0; ) {
      let next = this.downQueue[0];
      if (parts.length > 0 && total + next.bytes.length > cap) break;
      this.downQueue.shift(), next.isControl || (this.downDataBytes = Math.max(0, this.downDataBytes - next.bytes.length)), parts.push(next.bytes), total += next.bytes.length;
    }
    let merged = new Uint8Array(total), off = 0;
    for (let p of parts)
      merged.set(p, off), off += p.length;
    return this.lastBatchCursor = this.downCursor, this.downCursor++, this.lastBatchBytes = merged, new Response(merged, {
      status: 200,
      headers: {
        "Content-Type": "application/octet-stream",
        "Cache-Control": "no-store",
        "X-Down-Cursor": String(this.downCursor)
      }
    });
  }
  dispose() {
    if (!this.closed) {
      if (this.closed = !0, this.pollWaiter) {
        let fn = this.pollWaiter;
        this.pollWaiter = null, fn();
      }
      for (let w of this.dialWaiters.splice(0)) w.wake(!1);
      for (let s of Array.from(this.streams.values())) s.kill(!1);
      this.streams.clear();
    }
  }
};

// src/panel.ts
import { connect as connect2 } from "cloudflare:sockets";
function esc(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}
function fmtBytes(n) {
  return n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KiB` : n < 1073741824 ? `${(n / 1048576).toFixed(2)} MiB` : `${(n / 1073741824).toFixed(2)} GiB`;
}
function fmtDuration(ms) {
  let s = Math.floor(ms / 1e3);
  if (s < 60) return `${s}s`;
  let m = Math.floor(s / 60);
  return m < 60 ? `${m}m ${s % 60}s` : `${Math.floor(m / 60)}h ${m % 60}m`;
}
function htmlHeaders() {
  return {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; form-action 'self'"
  };
}
var STYLE = `
:root{color-scheme:light dark;--bg:#f6f7fb;--card:#fff;--fg:#111827;--muted:#6b7280;--border:#e5e7eb;--brand:#2563eb;--ok:#15803d;--warn:#b45309;--err:#dc2626}
@media(prefers-color-scheme:dark){:root{--bg:#0b1120;--card:#111827;--fg:#f1f5f9;--muted:#94a3b8;--border:#1e293b;--brand:#3b82f6;--ok:#22c55e;--warn:#f59e0b;--err:#ef4444}}
*{box-sizing:border-box}
body{margin:0;padding:20px;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--fg);line-height:1.55}
.wrap{max-width:860px;margin:0 auto}
h1{font-size:22px;margin:0 0 4px}
h2{font-size:16px;margin:20px 0 10px}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px;margin:12px 0}
.muted{color:var(--muted);font-size:13px}
.badge{display:inline-block;font-size:11px;font-weight:600;padding:2px 8px;border-radius:999px;background:var(--border);margin-left:6px}
.badge.ok{background:#15803d22;color:var(--ok)}.badge.warn{background:#b4530922;color:var(--warn)}
.btn{display:inline-block;padding:8px 14px;border-radius:8px;border:none;background:var(--brand);color:#fff;font-weight:600;font-size:13px;text-decoration:none;cursor:pointer}
.btn.sec{background:var(--border);color:var(--fg)}.btn.danger{background:var(--err)}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
input,select,textarea{width:100%;padding:8px 10px;border-radius:8px;border:1px solid var(--border);background:var(--bg);color:var(--fg);font:inherit;font-size:13px}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;word-break:break-all}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:8px;border-bottom:1px solid var(--border)}
`;
function serveSetupPage(host) {
  let randomBytes = new Uint8Array(18);
  crypto.getRandomValues(randomBytes);
  let suggested = bytesToHex(randomBytes), html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Setup</title><style>${STYLE}</style></head>
<body><div class="wrap">
<h1>TeleGate v${VERSION} \u2014 Initial Setup</h1>
<p class="muted">Set <code>ADMIN_KEY</code> (at least 16 characters) in Cloudflare Workers \u2192 Settings \u2192 Variables and Secrets, then redeploy.</p>
<div class="card">
  <h2>Suggested Admin Key</h2>
  <input readonly value="${suggested}" onclick="this.select()">
  <p class="muted">After setting <code>ADMIN_KEY</code> and deploying, open:<br><code>https://${esc(host)}/${suggested}</code></p>
</div>
</div></body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}
function tgWebLink(host, secretHex) {
  return `tg://webproxy?server=${encodeURIComponent(host)}&secret=dd${secretHex}`;
}
async function serveAdminPanel(cfg, host, notice = "") {
  let csrf = await issueToken(cfg.tokenKey, TOKEN_KIND_CSRF, 7200, 0), hosts = [host, ...cfg.extraHosts.filter((h) => h !== host)], primaryLink = tgWebLink(host, cfg.secretHex), profileCards = OPERATOR_PROFILES.map((p) => {
    let sec = cfg.profileSecrets[p.id], disabled = !!(p.requiresDo && !cfg.hasDo), link = tgWebLink(host, sec.hex);
    return `<div class="card" style="${disabled ? "opacity:.6" : ""}">
      <div class="row" style="justify-content:space-between">
        <strong>${esc(p.label)}</strong>
        <span class="badge ${disabled ? "warn" : "ok"}">${disabled ? "Requires PROXY_DO" : esc(p.id)}</span>
      </div>
      <p class="muted">${esc(p.summary)}</p>
      <code>${esc(link)}</code>
      <div class="row" style="margin-top:8px">
        ${disabled ? "" : `<a class="btn" href="${esc(link)}">Connect in Telegram</a>`}
        <button class="btn sec" type="button" onclick="copyText('${esc(link)}')">Copy Link</button>
      </div>
    </div>`;
  }).join(""), userRows = cfg.users.map((u) => {
    let link = tgWebLink(host, u.secretHex);
    return `<tr>
        <td>#${u.slot}</td>
        <td>${esc(u.label)}</td>
        <td><span class="badge ${u.revoked ? "warn" : "ok"}">${u.revoked ? "Revoked" : "Active"}</span></td>
        <td>${u.revoked ? "<span class='muted'>\u2014</span>" : `<a href="${esc(link)}">tg://webproxy</a> <button class="btn sec" type="button" onclick="copyText('${esc(link)}')">Copy</button>`}</td>
        <td>
          <form method="POST" action="/${esc(cfg.adminKey)}/users" style="margin:0">
            <input type="hidden" name="_csrf" value="${esc(csrf)}">
            <input type="hidden" name="action" value="${u.revoked ? "restore" : "revoke"}">
            <input type="hidden" name="slot" value="${u.slot}">
            <button class="btn ${u.revoked ? "sec" : "danger"}" type="submit">${u.revoked ? "Restore" : "Revoke"}</button>
          </form>
        </td>
      </tr>`;
  }).join(""), html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Panel</title><style>${STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between">
    <div>
      <h1>TeleGate v${VERSION}</h1>
      <span class="muted">Host: <code>${esc(host)}</code></span>
      <span class="badge ${cfg.hasKv ? "ok" : "warn"}">${cfg.hasKv ? "SETTINGS_KV active" : "No KV"}</span>
      <span class="badge ${cfg.hasDo ? "ok" : ""}">${cfg.hasDo ? "PROXY_DO active" : "WS Mode"}</span>
    </div>
    <a class="btn sec" href="/${esc(cfg.adminKey)}/status">5-Stage Status</a>
  </div>

  ${notice ? `<div class="card" style="border-color:var(--ok)"><strong>${esc(notice)}</strong></div>` : ""}
  ${cfg.requestedCarrier === "https" && !cfg.hasDo ? '<div class="card" style="border-color:var(--warn)"><strong>Note:</strong> <code>CARRIER=https</code> requires the optional <code>PROXY_DO</code> SQLite Durable Object binding. Currently using <code>websocket-lanes</code>.</div>' : ""}

  <div class="card">
    <h2>Primary Proxy Link</h2>
    <code>${esc(primaryLink)}</code>
    <div class="row" style="margin-top:10px">
      <a class="btn" href="${esc(primaryLink)}">Connect in Telegram</a>
      <button class="btn sec" type="button" onclick="copyText('${esc(primaryLink)}')">Copy Link</button>
    </div>
    ${hosts.length > 1 ? `<p class="muted" style="margin-top:10px">Extra hosts: ${hosts.slice(1).map((h) => `<code>${esc(h)}</code>`).join(", ")}</p>` : ""}
  </div>

  <h2>Operator Profiles (Zero Extra Setup)</h2>
  <div class="grid">${profileCards}</div>

  <div class="card">
    <h2>Live Global Settings ${cfg.hasKv ? "" : "<span class='badge warn'>Attach SETTINGS_KV to enable</span>"}</h2>
    <form method="POST" action="/${esc(cfg.adminKey)}/settings">
      <input type="hidden" name="_csrf" value="${esc(csrf)}">
      <div class="grid">
        <label>Carrier
          <select name="carrier" ${cfg.hasKv ? "" : "disabled"}>
            <option value="websocket-lanes" ${cfg.requestedCarrier === "websocket-lanes" ? "selected" : ""}>websocket-lanes (default)</option>
            <option value="websocket" ${cfg.requestedCarrier === "websocket" ? "selected" : ""}>websocket (single mux)</option>
            <option value="https" ${cfg.requestedCarrier === "https" ? "selected" : ""}>https (requires PROXY_DO)</option>
          </select>
        </label>
        <label>Speed / Upload Profile
          <select name="speedProfile" ${cfg.hasKv ? "" : "disabled"}>
            <option value="fast" ${cfg.speedProfile === "fast" ? "selected" : ""}>fast (1 MiB)</option>
            <option value="balanced" ${cfg.speedProfile === "balanced" ? "selected" : ""}>balanced (64\u2013128 KiB)</option>
            <option value="low-upload" ${cfg.speedProfile === "low-upload" ? "selected" : ""}>low-upload (32\u201364 KiB)</option>
          </select>
        </label>
        <label>DC Failover Profile
          <select name="dcProfile" ${cfg.hasKv ? "" : "disabled"}>
            <option value="normal" ${cfg.dcProfile === "normal" ? "selected" : ""}>normal (2.2s / 280ms stagger)</option>
            <option value="tolerant" ${cfg.dcProfile === "tolerant" ? "selected" : ""}>tolerant (3.2s / 350ms stagger)</option>
          </select>
        </label>
        <label>Auto Fallback (lanes \u2192 mux)
          <select name="wsAutoFallback" ${cfg.hasKv ? "" : "disabled"}>
            <option value="true" ${cfg.wsAutoFallback ? "selected" : ""}>Enabled</option>
            <option value="false" ${cfg.wsAutoFallback ? "" : "selected"}>Disabled</option>
          </select>
        </label>
      </div>
      <div class="row" style="margin-top:12px">
        <button class="btn" type="submit" ${cfg.hasKv ? "" : "disabled"}>Save Global Settings</button>
      </div>
    </form>
  </div>

  <div class="card">
    <h2>Per-User Revocable Links ${cfg.hasKv ? "" : "<span class='badge warn'>Attach SETTINGS_KV to enable</span>"}</h2>
    <p class="muted">Create individual links for friends or family. You can revoke any user without breaking anyone else's link.</p>
    <form method="POST" action="/${esc(cfg.adminKey)}/users" class="row" style="margin-bottom:12px">
      <input type="hidden" name="_csrf" value="${esc(csrf)}">
      <input type="hidden" name="action" value="create">
      <input name="label" placeholder="User label (e.g. Sara-iPhone)" maxlength="32" style="max-width:260px" ${cfg.hasKv ? "required" : "disabled"}>
      <button class="btn" type="submit" ${cfg.hasKv ? "" : "disabled"}>Create User Link</button>
    </form>
    ${cfg.users.length ? `<table><thead><tr><th>Slot</th><th>Label</th><th>Status</th><th>Link</th><th>Action</th></tr></thead><tbody>${userRows}</tbody></table>` : '<p class="muted">No individual users created yet.</p>'}
  </div>
</div>
<script>
function copyText(t){navigator.clipboard&&navigator.clipboard.writeText(t).catch(()=>{});}
<\/script>
</body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}
async function handleSettingsPost(request, env, cfg, host) {
  if (!env.SETTINGS_KV) return serveAdminPanel(cfg, host, "SETTINGS_KV is not bound.");
  let form = await request.formData(), csrf = String(form.get("_csrf") || "");
  if (!await verifyToken(cfg.tokenKey, csrf, TOKEN_KIND_CSRF))
    return new Response("Invalid CSRF token", { status: 403 });
  let carrierRaw = String(form.get("carrier") || "websocket-lanes"), speedRaw = String(form.get("speedProfile") || "balanced"), dcRaw = String(form.get("dcProfile") || "normal"), settings = {
    carrier: carrierRaw === "websocket" || carrierRaw === "https" ? carrierRaw : "websocket-lanes",
    speedProfile: speedRaw === "fast" || speedRaw === "low-upload" ? speedRaw : "balanced",
    dcProfile: dcRaw === "tolerant" ? "tolerant" : "normal",
    wsAutoFallback: String(form.get("wsAutoFallback") || "true") !== "false"
  };
  return await env.SETTINGS_KV.put(KV_SETTINGS_KEY, JSON.stringify(settings)), invalidateKvCache(), new Response(null, {
    status: 303,
    headers: { Location: `/${cfg.adminKey}?saved=1` }
  });
}
async function handleUsersPost(request, env, cfg, host) {
  if (!env.SETTINGS_KV) return serveAdminPanel(cfg, host, "SETTINGS_KV is not bound.");
  let form = await request.formData(), csrf = String(form.get("_csrf") || "");
  if (!await verifyToken(cfg.tokenKey, csrf, TOKEN_KIND_CSRF))
    return new Response("Invalid CSRF token", { status: 403 });
  let action = String(form.get("action") || ""), users = [...cfg.users];
  if (action === "create") {
    let label = String(form.get("label") || "User").trim().slice(0, 32) || "User", usedSlots = new Set(users.map((u) => u.slot)), slot = 1;
    for (; usedSlots.has(slot) && slot < 65535; ) slot++;
    let raw = new Uint8Array(16);
    crypto.getRandomValues(raw), users.push({
      slot,
      label,
      secretHex: bytesToHex(raw),
      revoked: !1,
      createdAt: Date.now()
    });
  } else if (action === "revoke" || action === "restore") {
    let slot = parseInt(String(form.get("slot") || "0"), 10), target = users.find((u) => u.slot === slot);
    target && (target.revoked = action === "revoke");
  }
  return await env.SETTINGS_KV.put(KV_USERS_KEY, JSON.stringify(users)), invalidateKvCache(), new Response(null, {
    status: 303,
    headers: { Location: `/${cfg.adminKey}?saved=1` }
  });
}
async function probeDcs() {
  let targets = [1, 2, 4, 5].map((dc) => ({ dc, ip: TELEGRAM_DCS[dc].ipv4[0] }));
  return Promise.all(
    targets.map(async ({ dc, ip }) => {
      let t0 = Date.now(), sock = null;
      try {
        sock = connect2({ hostname: ip, port: 443 }, { secureTransport: "off", allowHalfOpen: !1 }), await Promise.race([
          sock.opened,
          new Promise((_, rej) => setTimeout(() => rej(new Error("timeout")), 2500))
        ]);
        try {
          await sock.close();
        } catch {
        }
        return { dc, ip, ok: !0, ms: Date.now() - t0 };
      } catch {
        try {
          sock?.close().catch(() => {
          });
        } catch {
        }
        return { dc, ip, ok: !1, ms: Date.now() - t0 };
      }
    })
  );
}
async function serveStatusPage(cfg, host, wantsProbe, cfMeta) {
  let probeResults = wantsProbe ? await probeDcs() : null, probeHtml = probeResults ? `<table><thead><tr><th>DC</th><th>IP</th><th>Status</th><th>Latency</th></tr></thead><tbody>${probeResults.map(
    (r) => `<tr><td>DC${r.dc}</td><td><code>${r.ip}</code></td><td><span class="badge ${r.ok ? "ok" : "warn"}">${r.ok ? "Reachable" : "Failed"}</span></td><td>${r.ms} ms</td></tr>`
  ).join("")}</tbody></table>` : '<p class="muted">Click below to run an on-demand Stage-5 TCP probe from this Cloudflare PoP to Telegram DCs.</p>', logsHtml = LOG.slice(-20).reverse().map(
    (l) => `<tr><td>${new Date(l.at).toISOString().slice(11, 19)}</td><td><code>${esc(l.event)}</code></td><td>${esc(l.detail)}</td></tr>`
  ).join(""), html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Status</title><style>${STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between">
    <h1>TeleGate 5-Stage Diagnostics</h1>
    <a class="btn sec" href="/${esc(cfg.adminKey)}">Back to Panel</a>
  </div>
  <p class="muted">Isolate uptime: ${fmtDuration(getIsolateUptimeMs())} \xB7 PoP: <code>${esc(cfMeta.colo || "unknown")}</code> \xB7 ${esc(cfMeta.httpProtocol || "HTTP")} \xB7 ${esc(cfMeta.tlsVersion || "TLS")} \xB7 No client IPs or secrets are stored.</p>

  <div class="card">
    <h2>Connection Pipeline</h2>
    <table>
      <tbody>
        <tr><th>1. Edge Requests</th><td>${STATS.requests} total (${STATS.decoyServed} decoy, ${STATS.rateLimited} rate-limited)</td></tr>
        <tr><th>2. Bridge Handshake</th><td>${STATS.bridgeOk} ok / ${STATS.bridgeRejects} rejected</td></tr>
        <tr><th>3. Session Bootstrap</th><td>${STATS.sessionCreateOk} ok / ${STATS.sessionCreateRejects} rejected</td></tr>
        <tr><th>4. Transport (WS / HTTPS)</th><td>${STATS.wsLanesOpened} lanes, ${STATS.wsMuxOpened} mux, ${STATS.httpsSessions} https (${STATS.sessionsActive} active)</td></tr>
        <tr><th>5. Telegram DCs</th><td>${STATS.dcOk} ok / ${STATS.dcFails} fails (${STATS.dcTimeouts} timeouts) \xB7 Ports: 443=${STATS.dcOk443}, 80=${STATS.dcOk80}, 5222=${STATS.dcOk5222} \xB7 IPv6=${STATS.dcOkIpv6}</td></tr>
        <tr><th>Traffic</th><td>Up: ${fmtBytes(STATS.bytesUp)} \xB7 Down: ${fmtBytes(STATS.bytesDown)}</td></tr>
      </tbody>
    </table>
  </div>

  <div class="card">
    <div class="row" style="justify-content:space-between">
      <h2 style="margin:0">Stage-5 DC Probe</h2>
      <a class="btn" href="/${esc(cfg.adminKey)}/status?probe=1">Run DC Probe</a>
    </div>
    <div style="margin-top:10px">${probeHtml}</div>
  </div>

  <div class="card">
    <h2>Recent Sanitized Events</h2>
    ${logsHtml ? `<table><thead><tr><th>UTC</th><th>Event</th><th>Detail</th></tr></thead><tbody>${logsHtml}</tbody></table>` : '<p class="muted">No events recorded in this isolate yet.</p>'}
  </div>
</div></body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}

// src/rate-limit.ts
var RateLimiter = class {
  buckets = /* @__PURE__ */ new Map();
  maxEntries;
  constructor(maxEntries = 512) {
    this.maxEntries = maxEntries;
  }
  allow(key, capacity, refillPerSec, now = Date.now()) {
    let b = this.buckets.get(key);
    if (!b) {
      if (this.buckets.size >= this.maxEntries) {
        let firstKey = this.buckets.keys().next().value;
        firstKey !== void 0 && this.buckets.delete(firstKey);
      }
      return b = { tokens: capacity - 1, lastRefill: now }, this.buckets.set(key, b), !0;
    }
    let elapsedSec = Math.max(0, (now - b.lastRefill) / 1e3);
    return b.tokens = Math.min(capacity, b.tokens + elapsedSec * refillPerSec), b.lastRefill = now, b.tokens < 1 ? !1 : (b.tokens -= 1, !0);
  }
}, adminLimiter = new RateLimiter(256), sessionLimiter = new RateLimiter(512);

// src/ws-session.ts
var REQUEST_LIMIT = 16 * 1024 * 1024, WsSession = class {
  laneId;
  cfg;
  secret;
  ws;
  laneUsed = !1;
  streams = /* @__PURE__ */ new Map();
  closed = !1;
  queued = 0;
  streamCount = 0;
  tombstones = /* @__PURE__ */ new Set();
  tombstoneOrder = [];
  chain = Promise.resolve();
  lastPong = Date.now();
  lastActivity = Date.now();
  activeDials = 0;
  dialWaiters = [];
  subrequestsUsed = 0;
  budgetExhausted = !1;
  keepAliveTimer = null;
  constructor(ws, cfg, secret, laneId = 0) {
    this.ws = ws, this.cfg = cfg, this.secret = secret, this.laneId = laneId, STATS.sessions++, STATS.sessionsActive++, laneId > 0 ? STATS.wsLanesOpened++ : STATS.wsMuxOpened++, logEvent("session_open", `lane=${laneId} carrier=${cfg.carrier}`), this.keepAliveTimer = laneId > 0 ? setInterval(() => {
      if (this.closed || this.ws.readyState !== 1) {
        this.keepAliveTimer && clearInterval(this.keepAliveTimer);
        return;
      }
      Date.now() - this.lastActivity > 12e4 && this.shutdown("lane idle watchdog");
    }, 3e4) : setInterval(() => {
      if (this.closed || this.ws.readyState !== 1) {
        this.keepAliveTimer && clearInterval(this.keepAliveTimer);
        return;
      }
      if (Date.now() - Math.max(this.lastPong, this.lastActivity) > 9e4) {
        this.shutdown("pong watchdog");
        return;
      }
      try {
        let ping = new Uint8Array(4);
        new DataView(ping.buffer).setUint32(0, Math.floor(Date.now() / 1e3), !1), this.sendFrame(encodeFrame(5, 0, ping), !0);
      } catch {
      }
    }, 25e3);
  }
  tryReserveSubrequest() {
    return this.subrequestsUsed >= WS_SUBREQ_SOFT_LIMIT ? (this.laneId || (this.budgetExhausted = !0, logEvent("subreq_budget", "mux rotating ws")), !1) : (this.subrequestsUsed++, !0);
  }
  acquireDialSlot(stream) {
    return this.closed || stream.dead ? Promise.resolve(!1) : this.activeDials < this.cfg.dcMaxConcurrentDials ? (this.activeDials++, Promise.resolve(!0)) : new Promise((resolve) => {
      let waiter = {
        done: !1,
        wake: (ok) => {
          waiter.done || (waiter.done = !0, stream.dialWaitCancel = null, resolve(ok));
        }
      };
      stream.dialWaitCancel = () => {
        let idx = this.dialWaiters.indexOf(waiter);
        idx >= 0 && this.dialWaiters.splice(idx, 1), waiter.wake(!1);
      }, this.dialWaiters.push(waiter);
    });
  }
  releaseDialSlot() {
    for (this.activeDials = Math.max(0, this.activeDials - 1); !this.closed && this.activeDials < this.cfg.dcMaxConcurrentDials && this.dialWaiters.length > 0; ) {
      let next = this.dialWaiters.shift();
      next && !next.done && (this.activeDials++, next.wake(!0));
    }
  }
  sendFrame(bytes, _isControl) {
    if (!this.closed)
      try {
        this.ws.send(bytes), this.lastActivity = Date.now(), STATS.bytesDown += bytes.length;
      } catch {
        this.dispose();
      }
  }
  onStreamClosed(id) {
    if (!this.closed) {
      if (this.laneId > 0 && id === this.laneId) {
        this.dispose();
        try {
          this.ws.readyState === 1 && this.ws.close(1e3, "done");
        } catch {
        }
        return;
      }
      if (this.laneId === 0 && this.budgetExhausted && this.streams.size === 0) {
        this.dispose();
        try {
          this.ws.readyState === 1 && this.ws.close(1012, "rotate");
        } catch {
        }
      }
    }
  }
  remember(id) {
    if (!this.tombstones.has(id)) {
      if (this.tombstoneOrder.length >= 4096) {
        let old = this.tombstoneOrder.shift();
        old !== void 0 && this.tombstones.delete(old);
      }
      this.tombstones.add(id), this.tombstoneOrder.push(id);
    }
  }
  enqueue(data) {
    this.chain = this.chain.then(() => this.handle(data)).catch(() => this.shutdown("handle error"));
  }
  async handle(data) {
    if (this.closed) return;
    if (!(data instanceof ArrayBuffer)) {
      this.shutdown("non-binary frame");
      return;
    }
    let bytes = new Uint8Array(data);
    if (bytes.length === 0 || bytes.length > REQUEST_LIMIT) {
      this.shutdown("invalid frame batch size");
      return;
    }
    this.lastActivity = Date.now(), STATS.bytesUp += bytes.length;
    let frames = parseFrameBatch(bytes);
    if (!frames) {
      this.shutdown("malformed frame batch");
      return;
    }
    for (let f of frames) {
      if (this.laneId > 0 && f.id !== this.laneId && !(f.id === 0 && (f.type === 5 || f.type === 6))) {
        this.shutdown("lane id mismatch");
        return;
      }
      switch (f.type) {
        case 1: {
          if (f.id === 0 || f.payload.length !== 0) {
            this.shutdown("bad OPEN");
            return;
          }
          if (this.laneId > 0) {
            if (this.laneUsed) {
              this.shutdown("lane reused");
              return;
            }
            this.laneUsed = !0, this.streams.set(f.id, new Stream(this, f.id));
            break;
          }
          if (this.budgetExhausted) {
            if (this.sendFrame(encodeFrame(3, f.id, EMPTY), !0), this.streams.size === 0) {
              this.dispose();
              try {
                this.ws.readyState === 1 && this.ws.close(1012, "rotate");
              } catch {
              }
              return;
            }
            break;
          }
          if (this.streams.has(f.id) || this.tombstones.has(f.id) || this.streams.size >= this.cfg.maxStreams) {
            this.sendFrame(encodeFrame(3, f.id, EMPTY), !0);
            break;
          }
          this.streams.set(f.id, new Stream(this, f.id));
          break;
        }
        case 2: {
          if (f.id === 0 || f.payload.length === 0) {
            this.shutdown("bad DATA");
            return;
          }
          let stream = this.streams.get(f.id);
          stream ? stream.feed(f.payload) : this.tombstones.has(f.id) || this.sendFrame(encodeFrame(3, f.id, EMPTY), !0);
          break;
        }
        case 3: {
          if (f.id === 0 || f.payload.length !== 0) {
            this.shutdown("bad CLOSE");
            return;
          }
          this.streams.get(f.id)?.kill(!1);
          break;
        }
        case 4: {
          if (f.id === 0 || f.payload.length !== 4) {
            this.shutdown("bad WINDOW");
            return;
          }
          let credit = new DataView(f.payload.buffer, f.payload.byteOffset, 4).getUint32(0, !1);
          this.streams.get(f.id)?.addCredit(credit);
          break;
        }
        case 5: {
          if (f.id !== 0 || f.payload.length > 64) {
            this.shutdown("bad PING");
            return;
          }
          this.sendFrame(encodeFrame(6, 0, f.payload), !0);
          break;
        }
        case 6: {
          if (f.id !== 0) {
            this.shutdown("bad PONG");
            return;
          }
          this.lastPong = Date.now();
          break;
        }
        default:
          this.shutdown("unknown frame type");
          return;
      }
    }
  }
  shutdown(reason = "") {
    if (!this.closed) {
      reason && logEvent("session_close", reason), this.dispose();
      try {
        this.ws.readyState === 1 && this.ws.close(1e3, "closed");
      } catch {
      }
    }
  }
  dispose() {
    if (!this.closed) {
      this.closed = !0, STATS.sessionsActive = Math.max(0, STATS.sessionsActive - 1), this.keepAliveTimer && (clearInterval(this.keepAliveTimer), this.keepAliveTimer = null);
      for (let w of this.dialWaiters.splice(0)) w.wake(!1);
      for (let s of Array.from(this.streams.values())) s.kill(!1);
      this.streams.clear();
    }
  }
};

// src/index.ts
var te3 = new TextEncoder();
function notFound() {
  return new Response(null, { status: 404, headers: { "Cache-Control": "no-store" } });
}
function hostAllowed(cfg, host) {
  return cfg.allowedHosts.includes("*") ? !0 : cfg.allowedHosts.includes(host.toLowerCase());
}
async function matchBridgeCapability(cfg, host, capability) {
  let provided = b64uDecodeStrict(capability);
  if (!provided || provided.length !== 32) return null;
  let ctx = te3.encode(`tdesktop-web-proxy-bridge-v1
${host}`);
  for (let key of cfg.masterBridgeKeys)
    if (await crypto.subtle.verify("HMAC", key, provided, ctx))
      return { mode: PORT_MODE_BASE, userSlot: 0 };
  for (let prof of OPERATOR_PROFILES) {
    let entry = cfg.profileSecrets[prof.id];
    if (entry) {
      for (let key of entry.keys)
        if (await crypto.subtle.verify("HMAC", key, provided, ctx))
          return { mode: prof.mode, userSlot: 0 };
    }
  }
  for (let [slot, user] of cfg.userKeys.entries())
    for (let key of user.keys)
      if (await crypto.subtle.verify("HMAC", key, provided, ctx))
        return { mode: USER_MODE, userSlot: slot };
  return null;
}
function resolveSecret(cfg, mode, userSlot) {
  if (userSlot > 0)
    return cfg.userKeys.get(userSlot)?.bytes ?? null;
  let prof = OPERATOR_PROFILES.find((p) => p.mode === mode);
  return prof ? cfg.profileSecrets[prof.id]?.bytes ?? null : cfg.secretBytes;
}
async function handleSession(request, env, cfg, host) {
  let auth = request.headers.get("authorization") || "";
  if ((request.method === "GET" || request.method === "HEAD") && !auth)
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  if (!auth.startsWith("Bearer ") || auth.length <= 7)
    return STATS.sessionCreateRejects++, notFound();
  let token = auth.substring(7);
  if (request.method === "DELETE") {
    let verified2 = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
    if (!verified2) return notFound();
    if (cfg.hasDo && env.PROXY_DO)
      try {
        await env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(verified2.nonce))).fetch(
          new Request("https://do.internal/session", {
            method: "DELETE",
            headers: { Authorization: "Bearer " + token }
          })
        );
      } catch {
      }
    return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
  }
  if (request.method !== "POST") return notFound();
  if (!sessionLimiter.allow(host, 60, 10))
    return STATS.rateLimited++, new Response(null, { status: 429, headers: { "Retry-After": "1" } });
  if ((request.headers.get("content-type") || "").toLowerCase() !== "application/octet-stream")
    return STATS.sessionCreateRejects++, notFound();
  let verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_BOOTSTRAP);
  if (!verified)
    return STATS.sessionCreateRejects++, notFound();
  if (verified.userSlot > 0 && !cfg.userKeys.has(verified.userSlot))
    return STATS.sessionCreateRejects++, logEvent("session_reject", `revoked user slot=${verified.userSlot}`), notFound();
  let body = new Uint8Array(await request.arrayBuffer());
  if (body.length !== 9 || body[0] !== 16 || body[1] !== 0 || body[2] !== 0 || body[3] !== 0 || body[4] !== 0 || body[5] !== 0 || body[6] !== 0 || body[7] !== 1 || body[8] !== 1)
    return STATS.sessionCreateRejects++, notFound();
  let effective = resolveProfileConfig(cfg, verified.mode), sessionToken = await issueToken(
    cfg.tokenKey,
    TOKEN_KIND_SESSION,
    effective.sessionTtl,
    verified.mode,
    verified.userSlot
  );
  if (effective.carrier === "https" && cfg.hasDo && env.PROXY_DO) {
    let parsed = await verifyToken(cfg.tokenKey, sessionToken, TOKEN_KIND_SESSION);
    if (!parsed) return notFound();
    if ((await env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(parsed.nonce))).fetch(
      new Request("https://do.internal/init", {
        method: "POST",
        headers: { Authorization: "Bearer " + sessionToken }
      })
    )).status !== 204)
      return STATS.sessionCreateRejects++, notFound();
    STATS.httpsSessions++;
  }
  return STATS.sessionCreateOk++, new Response(WELCOME, {
    status: 200,
    headers: {
      "Content-Type": "application/octet-stream",
      "Cache-Control": "no-store",
      "X-Session-Token": sessionToken,
      "X-Down-Cursor": "0",
      "X-Carrier-Mode": effective.carrier
    }
  });
}
async function handleWebSocket(request, cfg, host) {
  let upgrade = (request.headers.get("upgrade") || "").toLowerCase();
  if ((request.method === "GET" || request.method === "HEAD") && upgrade !== "websocket" && !request.headers.get("sec-websocket-protocol") && !request.headers.get("authorization"))
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  if (request.method !== "GET" || upgrade !== "websocket") return notFound();
  let offered = (request.headers.get("sec-websocket-protocol") || "").split(",").map((v) => v.trim()).filter(Boolean);
  if (offered.length !== 1) return notFound();
  let protocol = offered[0], token = "", laneId = 0;
  if (protocol.startsWith("tproxy-v1."))
    token = protocol.substring(10);
  else if (protocol.startsWith("tproxy-lane-v1.")) {
    let rest = protocol.substring(15), dot = rest.lastIndexOf(".");
    if (dot <= 0 || !/^[1-9][0-9]{0,7}$/.test(rest.substring(dot + 1)) || (token = rest.substring(0, dot), laneId = parseInt(rest.substring(dot + 1), 10), laneId > 16777215)) return notFound();
  } else
    return notFound();
  let verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
  if (!verified)
    return STATS.wsRejects++, notFound();
  let secret = resolveSecret(cfg, verified.mode, verified.userSlot);
  if (!secret)
    return STATS.wsRejects++, notFound();
  let effective = resolveProfileConfig(cfg, verified.mode), pair = new WebSocketPair(), [client, server] = [pair[0], pair[1]];
  server.accept();
  let session = new WsSession(server, effective, secret, laneId);
  return server.addEventListener("message", (ev) => session.enqueue(ev.data)), server.addEventListener("close", () => session.dispose()), server.addEventListener("error", () => session.dispose()), new Response(null, {
    status: 101,
    webSocket: client,
    headers: { "Sec-WebSocket-Protocol": protocol }
  });
}
async function handleHttpsCarrier(request, env, cfg, direction, host) {
  let auth = request.headers.get("authorization") || "";
  if ((request.method === "GET" || request.method === "HEAD") && !auth)
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  if (!cfg.hasDo || !env.PROXY_DO || !auth.startsWith("Bearer ")) return notFound();
  let token = auth.substring(7), verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
  return verified ? env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(verified.nonce))).fetch(
    new Request(`https://do.internal/${direction}`, {
      method: request.method,
      headers: request.headers,
      body: direction === "up" ? request.body : void 0
    })
  ) : notFound();
}
async function route(request, env) {
  getIsolateUptimeMs(), STATS.requests++;
  let url = new URL(request.url), host = url.hostname.toLowerCase(), adminKey = (env.ADMIN_KEY || "").trim();
  if (adminKey.length < 16)
    return serveSetupPage(host);
  let isAdminPath = url.pathname === `/${adminKey}` || url.pathname.startsWith(`/${adminKey}/`), cfg = await buildRuntimeConfig(env, isAdminPath);
  if (!hostAllowed(cfg, host))
    return serveDecoy(cfg.decoyUrl, request.method, url.pathname, host);
  let segs = url.pathname.split("/").filter(Boolean);
  if (segs.length >= 1 && safeEqual(segs[0], cfg.adminKey)) {
    if (!adminLimiter.allow(host, 30, 5))
      return STATS.rateLimited++, new Response("Too Many Requests", { status: 429, headers: { "Retry-After": "2" } });
    if (segs.length === 1 && request.method === "GET") {
      let notice = url.searchParams.get("saved") === "1" ? "Saved successfully." : "";
      return serveAdminPanel(cfg, host, notice);
    }
    if (segs.length === 2 && segs[1] === "settings" && request.method === "POST")
      return handleSettingsPost(request, env, cfg, host);
    if (segs.length === 2 && segs[1] === "users" && request.method === "POST")
      return handleUsersPost(request, env, cfg, host);
    if (segs.length === 2 && segs[1] === "status" && request.method === "GET") {
      let cf = request.cf || {};
      return serveStatusPage(cfg, host, url.searchParams.get("probe") === "1", cf);
    }
    return notFound();
  }
  let bridgeCap = url.searchParams.get("bridge");
  if (url.pathname === "/" && request.method === "GET" && bridgeCap) {
    let matched = await matchBridgeCapability(cfg, host, bridgeCap);
    if (!matched)
      return STATS.bridgeRejects++, serveDecoy(cfg.decoyUrl, request.method, "/", host);
    STATS.bridgeOk++;
    let effective = resolveProfileConfig(cfg, matched.mode), bootstrap = await issueToken(
      cfg.tokenKey,
      TOKEN_KIND_BOOTSTRAP,
      effective.bootstrapTtl,
      matched.mode,
      matched.userSlot
    ), html = renderBridgeHtml(effective, bootstrap, url.origin);
    return new Response(html, {
      status: 200,
      headers: {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff"
      }
    });
  }
  return url.pathname === cfg.sessionPath ? handleSession(request, env, cfg, host) : url.pathname === cfg.wsPath ? handleWebSocket(request, cfg, host) : url.pathname === cfg.upPath ? handleHttpsCarrier(request, env, cfg, "up", host) : url.pathname === cfg.downPath ? handleHttpsCarrier(request, env, cfg, "down", host) : serveDecoy(cfg.decoyUrl, request.method, url.pathname, host);
}
var index_default = {
  async fetch(request, env) {
    try {
      return await route(request, env);
    } catch (err) {
      return (env.DEBUG === "true" || env.DEBUG === "1") && console.error("[telegate] unhandled error:", err instanceof Error ? err.message : "unknown"), serveDecoy((env.DECOY_URL || "").trim(), "GET", "/", "");
    }
  }
};
export {
  ProxySessionDO,
  index_default as default
};
