use crate::config::AppConfig;
use crate::protocol::{
    encode_frame, parse_frame_batch, FRAME_CLOSE, FRAME_DATA, FRAME_OPEN, FRAME_PING, FRAME_PONG,
    FRAME_WINDOW,
};
use crate::stream::{spawn_stream, StreamCmd, StreamHandle};
use axum::extract::ws::{Message, WebSocket};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex, Notify};

pub async fn run_ws_session(
    socket: WebSocket,
    cfg: Arc<AppConfig>,
    secret: [u8; 16],
    lane_id: u32,
) {
    cfg.stats.sessions_active.fetch_add(1, Ordering::Relaxed);
    if lane_id > 0 {
        cfg.stats.ws_lanes.fetch_add(1, Ordering::Relaxed);
    } else {
        cfg.stats.ws_mux.fetch_add(1, Ordering::Relaxed);
    }

    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(512);

    let send_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if ws_tx.send(Message::Binary(frame)).await.is_err() {
                break;
            }
        }
    });

    let mut streams: HashMap<u32, StreamHandle> = HashMap::new();
    let mut lane_used = false;
    let mut ping_interval = tokio::time::interval(Duration::from_secs(25));
    ping_interval.tick().await;

    loop {
        tokio::select! {
            msg = ws_rx.next() => {
                let Some(Ok(msg)) = msg else { break; };
                match msg {
                    Message::Binary(data) => {
                        let Some(frames) = parse_frame_batch(data) else { break; };
                        for f in frames {
                            if lane_id > 0 && f.stream_id != lane_id && !(f.stream_id == 0 && (f.frame_type == FRAME_PING || f.frame_type == FRAME_PONG)) {
                                break;
                            }
                            match f.frame_type {
                                FRAME_OPEN => {
                                    if f.stream_id == 0 || !f.payload.is_empty() { break; }
                                    if lane_id > 0 {
                                        if lane_used { break; }
                                        lane_used = true;
                                    }
                                    if !streams.contains_key(&f.stream_id) {
                                        let h = spawn_stream(cfg.clone(), secret, f.stream_id, out_tx.clone());
                                        streams.insert(f.stream_id, h);
                                    }
                                }
                                FRAME_DATA => {
                                    if let Some(h) = streams.get(&f.stream_id) {
                                        if h.tx.send(StreamCmd::Data(f.payload)).await.is_err() {
                                            streams.remove(&f.stream_id);
                                        }
                                    } else {
                                        let _ = out_tx.send(encode_frame(FRAME_CLOSE, f.stream_id, &[])).await;
                                    }
                                }
                                FRAME_CLOSE => {
                                    if let Some(h) = streams.remove(&f.stream_id) {
                                        let _ = h.tx.send(StreamCmd::Close).await;
                                    }
                                }
                                FRAME_WINDOW => {
                                    if f.payload.len() == 4 {
                                        let credit = u32::from_be_bytes([f.payload[0], f.payload[1], f.payload[2], f.payload[3]]);
                                        if let Some(h) = streams.get(&f.stream_id) {
                                            let _ = h.tx.send(StreamCmd::Credit(credit)).await;
                                        }
                                    }
                                }
                                FRAME_PING => {
                                    if f.stream_id == 0 && f.payload.len() <= 64 {
                                        let _ = out_tx.send(encode_frame(FRAME_PONG, 0, &f.payload)).await;
                                    }
                                }
                                FRAME_PONG => {}
                                _ => break,
                            }
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            _ = ping_interval.tick(), if lane_id == 0 => {
                let ts = crate::crypto::unix_now() as u32;
                if out_tx.send(encode_frame(FRAME_PING, 0, &ts.to_be_bytes())).await.is_err() {
                    break;
                }
            }
        }
    }

    for (_, h) in streams.drain() {
        let _ = h.tx.try_send(StreamCmd::Close);
    }
    drop(out_tx);
    send_task.abort();
    cfg.stats.sessions_active.fetch_sub(1, Ordering::Relaxed);
}

/// Native in-memory stateful HTTPS long-polling session (no Durable Objects needed on VPS!).
pub struct HttpsSession {
    pub cfg: Arc<AppConfig>,
    pub secret: [u8; 16],
    pub streams: Mutex<HashMap<u32, StreamHandle>>,
    pub out_tx: mpsc::Sender<Bytes>,
    pub down_queue: Arc<Mutex<VecDeque<Bytes>>>,
    pub down_notify: Arc<Notify>,
    pub next_up_seq: Mutex<u64>,
    pub down_cursor: Mutex<u64>,
    pub last_activity: Mutex<Instant>,
}

impl HttpsSession {
    pub fn new(cfg: Arc<AppConfig>, secret: [u8; 16]) -> Arc<Self> {
        cfg.stats.https_sessions.fetch_add(1, Ordering::Relaxed);
        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(512);
        let down_queue = Arc::new(Mutex::new(VecDeque::new()));
        let down_notify = Arc::new(Notify::new());

        let q = down_queue.clone();
        let n = down_notify.clone();
        tokio::spawn(async move {
            while let Some(frame) = out_rx.recv().await {
                let mut guard = q.lock().await;
                if guard.len() < 4096 {
                    guard.push_back(frame);
                }
                drop(guard);
                n.notify_one();
            }
        });

        Arc::new(Self {
            cfg,
            secret,
            streams: Mutex::new(HashMap::new()),
            out_tx,
            down_queue,
            down_notify,
            next_up_seq: Mutex::new(1),
            down_cursor: Mutex::new(0),
            last_activity: Mutex::new(Instant::now()),
        })
    }

    pub async fn handle_up(&self, seq: u64, body: Bytes) -> u16 {
        *self.last_activity.lock().await = Instant::now();
        let mut next = self.next_up_seq.lock().await;
        if seq < *next {
            return 204;
        }
        if seq > *next {
            return 503;
        }
        let Some(frames) = parse_frame_batch(body) else {
            return 400;
        };
        *next += 1;
        drop(next);

        let mut streams = self.streams.lock().await;
        for f in frames {
            match f.frame_type {
                FRAME_OPEN => {
                    if f.stream_id > 0 && !streams.contains_key(&f.stream_id) {
                        let h = spawn_stream(
                            self.cfg.clone(),
                            self.secret,
                            f.stream_id,
                            self.out_tx.clone(),
                        );
                        streams.insert(f.stream_id, h);
                    }
                }
                FRAME_DATA => {
                    if let Some(h) = streams.get(&f.stream_id) {
                        let _ = h.tx.send(StreamCmd::Data(f.payload)).await;
                    } else {
                        let _ = self.out_tx.send(encode_frame(FRAME_CLOSE, f.stream_id, &[])).await;
                    }
                }
                FRAME_CLOSE => {
                    if let Some(h) = streams.remove(&f.stream_id) {
                        let _ = h.tx.send(StreamCmd::Close).await;
                    }
                }
                FRAME_WINDOW => {
                    if f.payload.len() == 4 {
                        let credit = u32::from_be_bytes([f.payload[0], f.payload[1], f.payload[2], f.payload[3]]);
                        if let Some(h) = streams.get(&f.stream_id) {
                            let _ = h.tx.send(StreamCmd::Credit(credit)).await;
                        }
                    }
                }
                FRAME_PING => {
                    let _ = self.out_tx.send(encode_frame(FRAME_PONG, 0, &f.payload)).await;
                }
                _ => {}
            }
        }
        204
    }

    pub async fn handle_down(&self) -> (u16, u64, Bytes) {
        *self.last_activity.lock().await = Instant::now();
        let empty = self.down_queue.lock().await.is_empty();
        if empty {
            let _ = tokio::time::timeout(Duration::from_secs(25), self.down_notify.notified()).await;
        }
        let mut q = self.down_queue.lock().await;
        if q.is_empty() {
            let cur = *self.down_cursor.lock().await;
            return (204, cur, Bytes::new());
        }
        let mut out = BytesMut::new();
        while let Some(front) = q.front() {
            if !out.is_empty() && out.len() + front.len() > 524_288 {
                break;
            }
            if let Some(b) = q.pop_front() {
                out.extend_from_slice(&b);
            }
        }
        drop(q);
        let mut cur = self.down_cursor.lock().await;
        *cur += 1;
        (200, *cur, out.freeze())
    }

    pub async fn close(&self) {
        let mut streams = self.streams.lock().await;
        for (_, h) in streams.drain() {
            let _ = h.tx.try_send(StreamCmd::Close);
        }
    }
}

pub type HttpsSessionStore = Arc<DashMap<[u8; 16], Arc<HttpsSession>>>;
