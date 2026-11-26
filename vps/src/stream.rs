use crate::config::AppConfig;
use crate::crypto::{new_aes_ctr, sha256, Aes256Ctr};
use crate::dc_dialer::dial_telegram_dc;
use crate::protocol::{
    encode_frame, encode_window_frame, safe_dc_header_prefix, valid_obfuscated2_tag, FRAME_CLOSE,
    FRAME_DATA,
};
use bytes::Bytes;
use ctr::cipher::StreamCipher;
use rand::RngCore;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, Notify};

const INITIAL_WINDOW: i64 = 4 * 1024 * 1024;
const WINDOW_COALESCE_THRESHOLD: u32 = 262_144; // 256 KiB
const DATA_CHUNK: usize = 65_536;

pub enum StreamCmd {
    Data(Bytes),
    Credit(u32),
    Close,
}

pub struct StreamHandle {
    pub tx: mpsc::Sender<StreamCmd>,
}

/// Spawns an isolated async task for a single MTProto stream:
/// - Hardware-accelerated AES-256-CTR on uplink
/// - Fast Mode zero-crypto passthrough on downlink
/// - Coalesced WINDOW credit grants
/// - Happy Eyeballs IPv4+IPv6 DC dialing
pub fn spawn_stream(
    cfg: Arc<AppConfig>,
    secret: [u8; 16],
    stream_id: u32,
    out_tx: mpsc::Sender<Bytes>,
) -> StreamHandle {
    cfg.stats.streams.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel::<StreamCmd>(256);

    tokio::spawn(async move {
        let mut header = [0u8; 64];
        let mut header_len = 0usize;
        let mut backlog: Vec<Bytes> = Vec::new();

        // 1. Collect the 64-byte Obfuscated2 header
        while header_len < 64 {
            match rx.recv().await {
                Some(StreamCmd::Data(chunk)) => {
                    let need = 64 - header_len;
                    let take = need.min(chunk.len());
                    header[header_len..header_len + take].copy_from_slice(&chunk[..take]);
                    header_len += take;
                    if chunk.len() > take {
                        backlog.push(chunk.slice(take..));
                    }
                }
                Some(StreamCmd::Credit(_)) => {}
                Some(StreamCmd::Close) | None => return,
            }
        }

        // 2. Derive client read cipher & verify Obfuscated2 protocol tag + DC ID
        let read_key = sha256(&[&header[8..40], &secret]);
        let mut read_iv = [0u8; 16];
        read_iv.copy_from_slice(&header[40..56]);
        let mut client_read: Aes256Ctr = new_aes_ctr(&read_key, &read_iv, 56);
        let mut tail = [0u8; 8];
        tail.copy_from_slice(&header[56..64]);
        client_read.apply_keystream(&mut tail);

        let tag = &tail[0..4];
        if !valid_obfuscated2_tag(tag) {
            let _ = out_tx.send(encode_frame(FRAME_CLOSE, stream_id, &[])).await;
            return;
        }
        let dc_id = i16::from_le_bytes([tail[4], tail[5]]);

        // 3. Fast Mode: align DC->client keystream with client's expected keystream
        let mut rev48 = [0u8; 48];
        for i in 0..48 {
            rev48[i] = header[55 - i];
        }
        let write_key = sha256(&[&rev48[0..32], &secret]);
        let client_write_iv = &rev48[32..48];

        let mut dc_key_material = [0u8; 48];
        let mut combined = [0u8; 48];
        combined[0..32].copy_from_slice(&write_key);
        combined[32..48].copy_from_slice(client_write_iv);
        for i in 0..48 {
            dc_key_material[i] = combined[47 - i];
        }

        let mut dc_write_key = [0u8; 32];
        dc_write_key.copy_from_slice(&dc_key_material[0..32]);
        let mut dc_write_iv = [0u8; 16];
        dc_write_iv.copy_from_slice(&dc_key_material[32..48]);
        let mut dc_write: Aes256Ctr = new_aes_ctr(&dc_write_key, &dc_write_iv, 56);

        // 4. Dial Telegram DC via Happy Eyeballs
        let tcp = match dial_telegram_dc(&cfg, dc_id).await {
            Ok(s) => s,
            Err(_) => {
                let _ = out_tx.send(encode_frame(FRAME_CLOSE, stream_id, &[])).await;
                return;
            }
        };

        let (mut tcp_read, mut tcp_write) = tcp.into_split();

        // 5. Build and send 64-byte DC Obfuscated2 header
        let mut dc_header = [0u8; 64];
        let mut safe = false;
        for _ in 0..16 {
            rand::thread_rng().fill_bytes(&mut dc_header[0..8]);
            if safe_dc_header_prefix(&dc_header) {
                safe = true;
                break;
            }
        }
        if !safe {
            dc_header[0..8].copy_from_slice(&[0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0]);
        }
        dc_header[8..56].copy_from_slice(&dc_key_material);
        dc_header[56..60].copy_from_slice(tag);
        dc_header[60..62].copy_from_slice(&dc_id.to_le_bytes());
        dc_header[62..64].copy_from_slice(&0u16.to_le_bytes());
        dc_write.apply_keystream(&mut dc_header[56..64]);

        if tcp_write.write_all(&dc_header).await.is_err() {
            let _ = out_tx.send(encode_frame(FRAME_CLOSE, stream_id, &[])).await;
            return;
        }
        // Grant initial 64 bytes
        let _ = out_tx.send(encode_window_frame(stream_id, 64)).await;

        // 6. Spawn downlink pump (Fast Mode: zero crypto!)
        let credit = Arc::new(AtomicI64::new(INITIAL_WINDOW));
        let credit_notify = Arc::new(Notify::new());
        let credit_down = credit.clone();
        let notify_down = credit_notify.clone();
        let out_down = out_tx.clone();
        let cfg_down = cfg.clone();

        let down_task = tokio::spawn(async move {
            let mut buf = vec![0u8; DATA_CHUNK];
            loop {
                while credit_down.load(Ordering::Acquire) <= 0 {
                    notify_down.notified().await;
                }
                let avail = credit_down.load(Ordering::Acquire).min(DATA_CHUNK as i64) as usize;
                match tcp_read.read(&mut buf[..avail]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        credit_down.fetch_sub(n as i64, Ordering::Release);
                        cfg_down.stats.bytes_down.fetch_add(n as u64, Ordering::Relaxed);
                        if out_down
                            .send(encode_frame(FRAME_DATA, stream_id, &buf[..n]))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            let _ = out_down.send(encode_frame(FRAME_CLOSE, stream_id, &[])).await;
        });

        // 7. Uplink pump with hardware AES-256-CTR & coalesced WINDOW grants
        let pending_grant = AtomicU32::new(0);
        let process_chunk = |chunk: Bytes,
                                 client_read: &mut Aes256Ctr,
                                 dc_write: &mut Aes256Ctr|
         -> Vec<u8> {
            let mut data = chunk.to_vec();
            client_read.apply_keystream(&mut data);
            dc_write.apply_keystream(&mut data);
            data
        };

        // Drain any post-header backlog first
        for chunk in backlog.drain(..) {
            let n = chunk.len() as u32;
            let enc = process_chunk(chunk, &mut client_read, &mut dc_write);
            if tcp_write.write_all(&enc).await.is_err() {
                down_task.abort();
                return;
            }
            cfg.stats.bytes_up.fetch_add(n as u64, Ordering::Relaxed);
            pending_grant.fetch_add(n, Ordering::Relaxed);
        }

        let flush_grant = |pending: &AtomicU32| -> Option<Bytes> {
            let amt = pending.swap(0, Ordering::AcqRel);
            if amt > 0 {
                Some(encode_window_frame(stream_id, amt))
            } else {
                None
            }
        };

        if let Some(wf) = flush_grant(&pending_grant) {
            let _ = out_tx.send(wf).await;
        }

        while let Some(cmd) = rx.recv().await {
            match cmd {
                StreamCmd::Data(chunk) => {
                    let n = chunk.len() as u32;
                    let enc = process_chunk(chunk, &mut client_read, &mut dc_write);
                    if tcp_write.write_all(&enc).await.is_err() {
                        break;
                    }
                    cfg.stats.bytes_up.fetch_add(n as u64, Ordering::Relaxed);
                    let total = pending_grant.fetch_add(n, Ordering::AcqRel) + n;
                    if total >= WINDOW_COALESCE_THRESHOLD || rx.is_empty() {
                        if let Some(wf) = flush_grant(&pending_grant) {
                            let _ = out_tx.send(wf).await;
                        }
                    }
                }
                StreamCmd::Credit(amt) => {
                    credit.fetch_add(amt as i64, Ordering::Release);
                    credit_notify.notify_one();
                }
                StreamCmd::Close => break,
            }
        }

        down_task.abort();
        let _ = tcp_write.shutdown().await;
    });

    StreamHandle { tx }
}
