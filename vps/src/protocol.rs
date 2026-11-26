use bytes::{BufMut, Bytes, BytesMut};

pub const FRAME_OPEN: u8 = 0x01;
pub const FRAME_DATA: u8 = 0x02;
pub const FRAME_CLOSE: u8 = 0x03;
pub const FRAME_WINDOW: u8 = 0x04;
pub const FRAME_PING: u8 = 0x05;
pub const FRAME_PONG: u8 = 0x06;

pub const WELCOME: [u8; 8] = [0x11, 0, 0, 0, 0, 0, 0, 0];
pub const MAX_FRAME_SIZE: usize = 1_048_576;
pub const MAX_BATCH_FRAMES: usize = 4096;

#[derive(Debug, Clone)]
pub struct DecodedFrame {
    pub frame_type: u8,
    pub stream_id: u32,
    pub payload: Bytes,
}

pub fn encode_frame(frame_type: u8, stream_id: u32, payload: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(8 + payload.len());
    buf.put_u8(frame_type);
    buf.put_u8(((stream_id >> 16) & 0xff) as u8);
    buf.put_u8(((stream_id >> 8) & 0xff) as u8);
    buf.put_u8((stream_id & 0xff) as u8);
    buf.put_u32(payload.len() as u32);
    buf.extend_from_slice(payload);
    buf.freeze()
}

pub fn encode_window_frame(stream_id: u32, amount: u32) -> Bytes {
    encode_frame(FRAME_WINDOW, stream_id, &amount.to_be_bytes())
}

pub fn parse_frame_batch(data: Bytes) -> Option<Vec<DecodedFrame>> {
    if data.is_empty() {
        return None;
    }
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while offset < data.len() {
        if data.len() - offset < 8 || frames.len() >= MAX_BATCH_FRAMES {
            return None;
        }
        let frame_type = data[offset];
        let stream_id = ((data[offset + 1] as u32) << 16)
            | ((data[offset + 2] as u32) << 8)
            | (data[offset + 3] as u32);
        let size = u32::from_be_bytes([
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ]) as usize;
        let end = offset + 8 + size;
        if size > MAX_FRAME_SIZE || end > data.len() {
            return None;
        }
        let payload = data.slice(offset + 8..end);
        frames.push(DecodedFrame {
            frame_type,
            stream_id,
            payload,
        });
        offset = end;
    }
    Some(frames)
}

pub fn valid_obfuscated2_tag(tag: &[u8]) -> bool {
    matches!(
        tag,
        [0xee, 0xee, 0xee, 0xee] | [0xdd, 0xdd, 0xdd, 0xdd] | [0xef, 0xef, 0xef, 0xef]
    )
}

pub fn safe_dc_header_prefix(bytes: &[u8; 64]) -> bool {
    if bytes[0] == 0xef {
        return false;
    }
    let first4 = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    if matches!(
        first4,
        0x48454144 | 0x504f5354 | 0x47455420 | 0x4f505449 | 0x16030102 | 0xdddddddd | 0xeeeeeeee
    ) {
        return false;
    }
    let second4 = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    second4 != 0
}
