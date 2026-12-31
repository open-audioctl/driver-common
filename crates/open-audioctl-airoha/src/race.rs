//! Airoha RACE binary frame encoding and streaming decoder.

/// Standard RACE channel start byte (`0x05`).
pub const RACE_START_BYTE: u8 = 0x05;

/// Active FOTA RACE channel start byte (`0x15`).
pub const RACE_FOTA_START_BYTE: u8 = 0x15;

/// RACE packet type for commands expecting a `0x5B` response (`0x5A`).
pub const RACE_TYPE_CMD_EXPECT_RESP: u8 = 0x5A;

/// RACE packet type for command responses / acknowledgments (`0x5B`).
pub const RACE_TYPE_RESP: u8 = 0x5B;

/// RACE packet type for fire-and-forget commands (`0x5C`).
pub const RACE_TYPE_CMD_NO_RESP: u8 = 0x5C;

/// RACE packet type for asynchronous indications (`0x5D`).
pub const RACE_TYPE_IND: u8 = 0x5D;

const MAX_FRAME_LEN: usize = 8192;

/// Decoded Airoha RACE frame without its leading channel start byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaceFrame {
    /// Packet type byte (`0x5A`, `0x5B`, `0x5C`, or `0x5D`).
    pub pkt_type: u8,
    /// Little-endian 16-bit RACE command or indication identifier.
    pub race_id: u16,
    /// Raw payload bytes following the 6-byte RACE header.
    pub payload: Vec<u8>,
}

/// Decoded RACE frame paired with its leading channel byte (`0x05` or `0x15`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaggedRaceFrame {
    /// Leading channel byte (`0x05` normal or `0x15` active FOTA).
    pub channel: u8,
    /// Decoded frame body.
    pub frame: RaceFrame,
}

/// Active RACE framing channel selector.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RaceChannelMode {
    /// Normal control channel (`0x05`).
    #[default]
    Normal,
    /// Active FOTA channel (`0x15`).
    Fota,
}

impl RaceChannelMode {
    /// Return the leading channel start byte for this mode.
    #[must_use]
    pub const fn channel_byte(self) -> u8 {
        match self {
            Self::Normal => RACE_START_BYTE,
            Self::Fota => RACE_FOTA_START_BYTE,
        }
    }
}

/// Encode an Airoha RACE frame with an explicit channel byte (`0x05` normal, `0x15` active FOTA).
///
/// Wire layout: `[channel, pkt_type, len_lo, len_hi, id_lo, id_hi, payload...]` where `len` equals
/// `2 + payload.len()`.
#[must_use]
pub fn encode_race_with_channel(
    channel: u8,
    pkt_type: u8,
    race_id: u16,
    payload: &[u8],
) -> Vec<u8> {
    let total_field = u16::try_from(payload.len().saturating_add(2)).unwrap_or(u16::MAX);
    let mut out = Vec::with_capacity(6 + payload.len());
    out.push(channel);
    out.push(pkt_type);
    out.extend_from_slice(&total_field.to_le_bytes());
    out.extend_from_slice(&race_id.to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Encode a standard (`0x05` channel) Airoha RACE frame.
#[must_use]
pub fn encode_race(pkt_type: u8, race_id: u16, payload: &[u8]) -> Vec<u8> {
    encode_race_with_channel(RACE_START_BYTE, pkt_type, race_id, payload)
}

/// Extract the next complete RACE frame (`0x05` or `0x15` channel byte) from a streaming buffer.
///
/// Leading non-sync noise bytes are discarded. Returns `None` when more bytes are needed.
pub fn take_race_frame_any(buf: &mut Vec<u8>) -> Option<TaggedRaceFrame> {
    loop {
        let Some(start) = buf
            .iter()
            .position(|&b| b == RACE_START_BYTE || b == RACE_FOTA_START_BYTE)
        else {
            buf.clear();
            return None;
        };
        if start > 0 {
            buf.drain(..start);
        }
        if buf.len() < 6 {
            return None;
        }
        let channel = buf[0];
        let pkt_type = buf[1];
        let len_field = usize::from(u16::from_le_bytes([buf[2], buf[3]]));
        if !(2..=MAX_FRAME_LEN).contains(&len_field)
            || !matches!(
                pkt_type,
                RACE_TYPE_CMD_EXPECT_RESP | RACE_TYPE_RESP | RACE_TYPE_IND | RACE_TYPE_CMD_NO_RESP
            )
        {
            buf.drain(..1);
            continue;
        }
        let total_len = 4 + len_field;
        if buf.len() < total_len {
            return None;
        }
        let race_id = u16::from_le_bytes([buf[4], buf[5]]);
        let payload = buf[6..total_len].to_vec();
        buf.drain(..total_len);
        return Some(TaggedRaceFrame {
            channel,
            frame: RaceFrame {
                pkt_type,
                race_id,
                payload,
            },
        });
    }
}

/// Extract the next complete standard (`0x05` channel) RACE frame from a streaming buffer.
///
/// Any interleaved `0x15` FOTA frames encountered before the next `0x05` frame are skipped.
pub fn take_race_frame(buf: &mut Vec<u8>) -> Option<RaceFrame> {
    loop {
        let tagged = take_race_frame_any(buf)?;
        if tagged.channel == RACE_START_BYTE {
            return Some(tagged.frame);
        }
    }
}
