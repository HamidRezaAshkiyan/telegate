import { RuntimeConfig } from "./config";

/**
 * Generates the Telegram WEB Proxy WebView bridge HTML document.
 * Improvements over ProxyGosha:
 * - Adaptive uplink batch downshift: if bufferedAmount stays high or an uplink
 *   request slows down, chunk size automatically steps down to keep chat snappy.
 * - Clean pre-open fallback from websocket-lanes -> websocket mux (zero data loss).
 * - Immediate URL scrubbing via history.replaceState to strip ?bridge= capability.
 */
export function renderBridgeHtml(cfg: RuntimeConfig, bootstrapToken: string, origin: string): string {
  const relayBase = origin.endsWith("/") ? origin : origin + "/";
  const cfgJson = JSON.stringify({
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
  });

  return `<!doctype html>
<html><head><meta charset="utf-8"><meta name="referrer" content="no-referrer"><title>OK</title></head>
<body><script>
(()=>{
'use strict';
try{if(location.search)history.replaceState(null,'',location.pathname+location.hash)}catch(_){}
const C=${cfgJson};
const HANDSHAKE=new Uint8Array([0x10,0,0,0,0,0,0,1,1]);
const WELCOME_0=0x11;
let port=null,closed=false,sessionToken='',carrier=C.carrier,upSeq=1,downCursor='0';
let muxWs=null,muxConnecting=false,muxFallback=false,pingTimer=0,wsLastRecv=0,reconnects=0;
let adaptiveWsBatch=C.wsBatch,adaptiveLaneBatch=C.laneBatch,upBatchCap=C.httpsUpBatch;
let upRunning=false,pollCtrl=null;
const muxPending=[],upPending=[],lanes=new Map(),closedLanes=new Set(),openStreams=new Set();

const emitStatus=s=>{try{if(port&&!closed)port.postMessage({t:'status',state:s})}catch(_){}};
const emitData=buf=>{try{if(port&&!closed)port.postMessage(buf,[buf])}catch(_){}};
const pause=ms=>new Promise(r=>setTimeout(r,ms));
const absUrl=p=>new URL(p.replace(/^\\//,''),C.relayBase).toString();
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

async function createSession(){
  const res=await fetch(absUrl(C.sessionPath),{
    method:'POST',
    headers:{Authorization:'Bearer '+C.bootstrap,'Content-Type':'application/octet-stream'},
    body:HANDSHAKE,
    cache:'no-store'
  });
  if(!res.ok)throw new Error('session '+res.status);
  const body=new Uint8Array(await res.arrayBuffer());
  if(body.length<8||body[0]!==WELCOME_0)throw new Error('bad welcome');
  sessionToken=res.headers.get('x-session-token')||'';
  downCursor=res.headers.get('x-down-cursor')||'0';
  const serverCarrier=res.headers.get('x-carrier-mode');
  if(serverCarrier)carrier=serverCarrier;
  if(!sessionToken)throw new Error('no token');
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
  if(hasForward)emitData(ab);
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
  // Adaptive chunk downshift when socket buffer backs up on throttled mobile links
  if(muxWs.bufferedAmount>C.wsHighWater){
    adaptiveWsBatch=Math.max(16384,adaptiveWsBatch>>>1);
    setTimeout(flushMux,35);
    return;
  }
  while(muxPending.length&&muxWs.readyState===1&&muxWs.bufferedAmount<=C.wsHighWater){
    const batch=concatParts(muxPending,adaptiveWsBatch);
    if(!batch)break;
    muxWs.send(batch);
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
        ws.onopen=()=>{clearTimeout(t);muxWs=ws;reconnects=0;startHeartbeat();emitStatus('connected');flushMux();resolve();};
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
              setTimeout(()=>openMux(),e.code===1012?50:Math.min(4000,300*(++reconnects)));
            }
          }
        };
      });
      muxConnecting=false;
      return;
    }catch(_){await pause(300*(attempt+1));}
  }
  muxConnecting=false;
  if(!closed)emitStatus('error');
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
        if(res.status===204){ok=true;break;}
        if(res.status===503){await pause(1000);continue;}
        break;
      }catch(_){await pause(400*(a+1));}
    }
    if(!ok){emitStatus('error');break;}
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
        emitStatus('error');return;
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
  // websocket-lanes
  for(const f of frames){
    if(f.id===0)continue;
    if(closedLanes.has(f.id))continue;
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

async function boot(){
  try{
    await createSession();
    if(carrier==='https'){emitStatus('connected');runHttpsPoll();}
    else if(carrier==='websocket'){await openMux();}
    else{emitStatus('connected');}
  }catch(_){emitStatus('error');}
}

window.addEventListener('message',e=>{
  if(e.ports&&e.ports[0]&&!port){
    port=e.ports[0];
    port.onmessage=ev=>{
      if(ev.data instanceof ArrayBuffer)sendFromClient(ev.data);
      else if(ev.data&&ev.data.t==='close'){closed=true;try{muxWs&&muxWs.close()}catch(_){}}
    };
    boot();
  }
});
if(globalThis.TelegramWebProxy&&typeof globalThis.TelegramWebProxy.postMessage==='function'){
  port=globalThis.TelegramWebProxy;
  globalThis.onTelegramWebProxyMessage=ab=>sendFromClient(ab);
  boot();
}
})();
</script></body></html>`;
}
