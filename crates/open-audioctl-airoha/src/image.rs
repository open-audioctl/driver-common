//! Airoha FOTA constants, CRC-8, image verification, and flash geometry helpers.

use sha2::{Digest, Sha256};

use crate::error::AirohaError;

/// Flash erase sector size (4 KiB).
pub const SECTOR_SIZE: usize = 4096;

/// Flash page programming size (256 bytes).
pub const PAGE_SIZE: usize = 256;

/// Airoha FOTA `.bin` container header size (256 bytes).
pub const HEADER_SIZE: usize = 256;

/// Maximum window size per partition SHA-256 / erased-status query (512 KiB).
pub const EXT_READ_PART_LEN: usize = 512 * 1024;

/// Maximum sliding-window depth for pipelined page programming.
pub const PRE_POLL_WINDOW: usize = 4;

/// `RACE_STORAGE_PAGE_PROGRAM` (`0x0402`).
pub const RACE_STORAGE_PAGE_PROGRAM: u16 = 0x0402;
/// `RACE_STORAGE_PARTITION_ERASE` (`0x0404`).
pub const RACE_STORAGE_PARTITION_ERASE: u16 = 0x0404;
/// `RACE_STORAGE_GET_PARTITION_SHA256` (`0x0431`).
pub const RACE_STORAGE_GET_PARTITION_SHA256: u16 = 0x0431;
/// `RACE_STORAGE_DUAL_PARTITION_ERASE` (`0x0432`).
pub const RACE_STORAGE_DUAL_PARTITION_ERASE: u16 = 0x0432;
/// `RACE_STORAGE_GET_4K_ERASED_STATUS` (`0x0433`).
pub const RACE_STORAGE_GET_4K_ERASED_STATUS: u16 = 0x0433;
/// `RACE_HOSTAUDIO_MMI_SET_ENUM` (`0x0900`).
pub const RACE_HOSTAUDIO_MMI_SET_ENUM: u16 = 0x0900;
/// `RACE_READ_NVKEY` (`0x0A00`).
pub const RACE_READ_NVKEY: u16 = 0x0A00;
/// `RACE_SDK_PRODUCT_PROBE` (`0x0A0C`).
pub const RACE_SDK_PRODUCT_PROBE: u16 = 0x0A0C;
/// `RACE_BLUETOOTH_GET_CLIENT_EXISTENCE` (`0x0CD3`).
pub const RACE_BLUETOOTH_GET_CLIENT_EXISTENCE: u16 = 0x0CD3;
/// `RACE_BLUETOOTH_IS_AGENT_RIGHT` (`0x0CD4`).
pub const RACE_BLUETOOTH_IS_AGENT_RIGHT: u16 = 0x0CD4;
/// `RACE_BLUETOOTH_TWS_GET_BATTERY` (`0x0CD6`).
pub const RACE_BLUETOOTH_TWS_GET_BATTERY: u16 = 0x0CD6;
/// `RACE_BLUETOOTH_ROLE_SWITCH` (`0x0CD7`).
pub const RACE_BLUETOOTH_ROLE_SWITCH: u16 = 0x0CD7;
/// `RACE_RELAY_GET_DST` (`0x0D00`).
pub const RACE_RELAY_GET_DST: u16 = 0x0D00;
/// `RACE_RELAY_PASS_TO_DST` (`0x0D01`).
pub const RACE_RELAY_PASS_TO_DST: u16 = 0x0D01;
/// `RACE_FOTA_PARTITION_INFO_QUERY` (`0x1C00`).
pub const RACE_FOTA_PARTITION_INFO_QUERY: u16 = 0x1C00;
/// `RACE_FOTA_INTEGRITY_CHECK` (`0x1C01`).
pub const RACE_FOTA_INTEGRITY_CHECK: u16 = 0x1C01;
/// `RACE_FOTA_COMMIT` (`0x1C02`).
pub const RACE_FOTA_COMMIT: u16 = 0x1C02;
/// `RACE_FOTA_STOP` (`0x1C03`).
pub const RACE_FOTA_STOP: u16 = 0x1C03;
/// `RACE_FOTA_QUERY_STATE` (`0x1C04`).
pub const RACE_FOTA_QUERY_STATE: u16 = 0x1C04;
/// `RACE_FOTA_WRITE_STATE` (`0x1C06`).
pub const RACE_FOTA_WRITE_STATE: u16 = 0x1C06;
/// `RACE_FOTA_GET_VERSION` (`0x1C07`).
pub const RACE_FOTA_GET_VERSION: u16 = 0x1C07;
/// `RACE_FOTA_START` (`0x1C08`).
pub const RACE_FOTA_START: u16 = 0x1C08;
/// `RACE_FOTA_START_TRANSACTION` (`0x1C0A`).
pub const RACE_FOTA_START_TRANSACTION: u16 = 0x1C0A;
/// `RACE_FOTA_DUAL_START_TRANSACTION` (`0x1C10`).
pub const RACE_FOTA_DUAL_START_TRANSACTION: u16 = 0x1C10;
/// `RACE_FOTA_DUAL_COMMIT` (`0x1C11`).
pub const RACE_FOTA_DUAL_COMMIT: u16 = 0x1C11;
/// `RACE_FOTA_DUAL_QUERY_STATE` (`0x1C12`).
pub const RACE_FOTA_DUAL_QUERY_STATE: u16 = 0x1C12;
/// `RACE_FOTA_DUAL_WRITE_STATE` (`0x1C13`).
pub const RACE_FOTA_DUAL_WRITE_STATE: u16 = 0x1C13;
/// `RACE_FOTA_DUAL_PARTITION_INFO` (`0x1C14`).
pub const RACE_FOTA_DUAL_PARTITION_INFO: u16 = 0x1C14;
/// `RACE_FOTA_PING` (`0x1C1B`).
pub const RACE_FOTA_PING: u16 = 0x1C1B;
/// `RACE_FOTA_QUERY_TRANSMIT_INTERVAL` (`0x1C1C`).
pub const RACE_FOTA_QUERY_TRANSMIT_INTERVAL: u16 = 0x1C1C;
/// `RACE_LEA_SET_LINK_TYPE` (`0x2CB3`).
pub const RACE_LEA_SET_LINK_TYPE: u16 = 0x2CB3;

/// Persistent flash FOTA state: previous commit and reboot succeeded (`0x0101`).
pub const STATE_COMMIT_REBOOT_OK: u16 = 0x0101;
/// Persistent flash FOTA state: single device erasing (`0x0200`).
pub const STATE_SINGLE_ERASING: u16 = 0x0200;
/// Persistent flash FOTA state: single device erased (`0x0201`).
pub const STATE_SINGLE_ERASED: u16 = 0x0201;
/// Persistent flash FOTA state: single device programming (`0x0210`).
pub const STATE_SINGLE_PROGRAMMING: u16 = 0x0210;
/// Persistent flash FOTA state: single device verified and ready to commit (`0x0211`).
pub const STATE_SINGLE_READY: u16 = 0x0211;
/// Persistent flash FOTA state: Dual-TWS erasing (`0x0300`).
pub const STATE_TWS_ERASING: u16 = 0x0300;
/// Persistent flash FOTA state: Dual-TWS erased (`0x0301`).
pub const STATE_TWS_ERASED: u16 = 0x0301;
/// Persistent flash FOTA state: Dual-TWS programming (`0x0310`).
pub const STATE_TWS_PROGRAMMING: u16 = 0x0310;
/// Persistent flash FOTA state: Dual-TWS verified and ready to commit (`0x0311`).
pub const STATE_TWS_READY: u16 = 0x0311;

/// Airoha FOTA mode parameter sent in `RACE_FOTA_START` (`0x1C08`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FotaMode {
    /// Background update while audio stays active (`0x00`).
    Background = 0x00,
    /// Active foreground update (`0x01`).
    Active = 0x01,
    /// Adaptive mode selected by firmware (`0x02`).
    Adaptive = 0x02,
}

/// Parsed metadata from an Airoha FOTA `.bin` container header (`0x0000..0x1000`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AirohaImageInfo {
    /// Total firmware image size in bytes.
    pub file_size: usize,
    /// Verified 32-byte SHA-256 digest stored in bytes `0..32` of the container header.
    pub sha256_header: [u8; 32],
    /// Optional SDK or firmware version string parsed from TLV `0x0013`.
    pub sdk_version: Option<String>,
    /// Optional platform identifier parsed from TLV `0x0020`.
    pub platform_name: Option<String>,
    /// Optional image type identifier parsed from TLV `0x0021`.
    pub image_type: Option<String>,
}

/// Compute Airoha's page CRC-8:
/// polynomial `0x31` (`x^8 + x^5 + x^4 + 1`), MSB-first (`refin = false`), `init = 0x00`,
/// with final 8-bit reversal (`refout = true`).
#[must_use]
pub fn airoha_crc8(data: &[u8]) -> u8 {
    let mut crc = 0u8;
    for &byte in data {
        crc ^= byte;
        for _ in 0..8 {
            if (crc & 0x80) != 0 {
                crc = (crc << 1) ^ 0x31;
            } else {
                crc <<= 1;
            }
        }
    }
    crc.reverse_bits()
}

/// Verify an Airoha FOTA `.bin` image's embedded SHA-256 (`bin[0..32] == SHA256(bin[256..])`)
/// and parse optional TLV metadata starting at offset `0x0100`.
///
/// # Errors
///
/// Returns [`AirohaError::Verification`] if the image is truncated or the embedded SHA-256
/// digest does not match the image payload.
pub fn verify_airoha_fota_image(bin: &[u8]) -> Result<AirohaImageInfo, AirohaError> {
    if bin.len() <= HEADER_SIZE {
        return Err(AirohaError::Verification(format!(
            "airoha fota image too small ({} bytes)",
            bin.len()
        )));
    }
    let mut expected = [0u8; 32];
    expected.copy_from_slice(&bin[0..32]);
    let actual = sha256_bytes(&bin[HEADER_SIZE..]);
    if actual != expected {
        return Err(AirohaError::Verification(
            "airoha fota image sha-256 header verification failed".to_owned(),
        ));
    }

    let mut sdk_version = None;
    let mut platform_name = None;
    let mut image_type = None;

    let mut pos = HEADER_SIZE;
    let tlv_limit = bin.len().min(0x1000);
    while pos + 4 <= tlv_limit {
        let tag = u16::from_le_bytes([bin[pos], bin[pos + 1]]);
        let len = usize::from(u16::from_le_bytes([bin[pos + 2], bin[pos + 3]]));
        pos += 4;
        if tag == 0xFFFF || pos + len > bin.len() {
            break;
        }
        let val = &bin[pos..pos + len];
        let clean_str = || {
            let trimmed: Vec<u8> = val
                .iter()
                .copied()
                .take_while(|&b| b != 0 && b != 0xFF)
                .filter(|&b| (0x20..0x7F).contains(&b))
                .collect();
            (!trimmed.is_empty()).then(|| String::from_utf8_lossy(&trimmed).into_owned())
        };
        match tag {
            0x0013 => sdk_version = clean_str(),
            0x0020 => platform_name = clean_str(),
            0x0021 => image_type = clean_str(),
            _ => {}
        }
        pos += len;
    }

    Ok(AirohaImageInfo {
        file_size: bin.len(),
        sha256_header: expected,
        sdk_version,
        platform_name,
        image_type,
    })
}

/// Align `len` up to the next 4 KiB sector boundary.
#[must_use]
pub const fn align_4k(len: usize) -> usize {
    len.div_ceil(SECTOR_SIZE).saturating_mul(SECTOR_SIZE)
}

/// Build the payload for `RACE_STORAGE_PAGE_PROGRAM` (`0x0402`):
/// `[storage_type, page_count, (crc8, addr_u32_le, data[256])*]`.
#[must_use]
pub fn build_page_program_payload(storage_type: u8, pages: &[(u32, [u8; PAGE_SIZE])]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + pages.len() * (1 + 4 + PAGE_SIZE));
    out.push(storage_type);
    out.push(u8::try_from(pages.len()).unwrap_or(u8::MAX));
    for (addr, data) in pages {
        out.push(airoha_crc8(data));
        out.extend_from_slice(&addr.to_le_bytes());
        out.extend_from_slice(data);
    }
    out
}

/// Slice a firmware image (or selected sectors) into non-blank 256-byte pages (`0xFF`-padded).
#[must_use]
pub fn collect_non_blank_pages(
    bin: &[u8],
    partition_addr: u32,
    sector_mask: Option<&[bool]>,
) -> Vec<(u32, [u8; PAGE_SIZE])> {
    let sector_count = bin.len().div_ceil(SECTOR_SIZE);
    let mut pages = Vec::new();
    for sec in 0..sector_count {
        if let Some(mask) = sector_mask
            && !mask.get(sec).copied().unwrap_or(true)
        {
            continue;
        }
        let sec_start = sec * SECTOR_SIZE;
        let sec_end = (sec_start + SECTOR_SIZE).min(bin.len());
        let mut off = sec_start;
        while off < sec_end {
            let mut page = [0xFFu8; PAGE_SIZE];
            let chunk_end = (off + PAGE_SIZE).min(sec_end);
            let slice = &bin[off..chunk_end];
            page[..slice.len()].copy_from_slice(slice);
            if page.iter().any(|&b| b != 0xFF) {
                let addr = partition_addr.saturating_add(u32::try_from(off).unwrap_or(u32::MAX));
                pages.push((addr, page));
            }
            off += PAGE_SIZE;
        }
    }
    pages
}

/// Decode the MSB-first 4 KiB erased-sector bitmap returned by `RACE 0x0433`.
#[must_use]
pub fn parse_erased_bitmap(bitmap: &[u8], sector_count: usize) -> Vec<bool> {
    (0..sector_count)
        .map(|i| {
            bitmap
                .get(i / 8)
                .is_some_and(|&byte| (byte & (0x80 >> (i % 8))) != 0)
        })
        .collect()
}

/// Return a slice of `bin` padded with `0xFF` up to `len` bytes for flash comparison.
#[must_use]
pub fn padded_flash_slice(bin: &[u8], offset: usize, len: usize) -> Vec<u8> {
    let mut out = vec![0xFFu8; len];
    if offset < bin.len() {
        let avail = (bin.len() - offset).min(len);
        out[..avail].copy_from_slice(&bin[offset..offset + avail]);
    }
    out
}

/// Parse an ASCII version string returned by `RACE_FOTA_GET_VERSION` (`0x1C07` indication).
#[must_use]
pub fn parse_fota_version_ind(payload: &[u8]) -> Option<String> {
    if payload.len() < 3 || payload[0] != 0 {
        return None;
    }
    let len = usize::from(payload[2]);
    let raw = payload.get(3..3 + len)?;
    let cleaned: Vec<u8> = raw
        .iter()
        .copied()
        .filter(|&b| (0x20..0x7F).contains(&b))
        .collect();
    let s = String::from_utf8_lossy(&cleaned).trim().to_owned();
    (!s.is_empty()).then_some(s)
}

pub(crate) fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

pub(crate) fn sha256_padded_flash_slice(bin: &[u8], offset: usize, len: usize) -> [u8; 32] {
    const FF_CHUNK: [u8; SECTOR_SIZE] = [0xFFu8; SECTOR_SIZE];
    let mut hasher = Sha256::new();
    let avail = if offset < bin.len() {
        let take = (bin.len() - offset).min(len);
        hasher.update(&bin[offset..offset + take]);
        take
    } else {
        0
    };
    let mut pad_remaining = len.saturating_sub(avail);
    while pad_remaining > 0 {
        let step = pad_remaining.min(FF_CHUNK.len());
        hasher.update(&FF_CHUNK[..step]);
        pad_remaining -= step;
    }
    hasher.finalize().into()
}
