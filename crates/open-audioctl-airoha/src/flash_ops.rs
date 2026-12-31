//! Shared flash erase-bitmap query, prefix SHA-256 verification, and pipelined page writes.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use open_audioctl_transport::Clock;

use crate::error::{AirohaError, check_cancelled};
use crate::image::{
    EXT_READ_PART_LEN, PAGE_SIZE, RACE_STORAGE_GET_4K_ERASED_STATUS,
    RACE_STORAGE_GET_PARTITION_SHA256, RACE_STORAGE_PAGE_PROGRAM, SECTOR_SIZE,
    build_page_program_payload, parse_erased_bitmap, sha256_padded_flash_slice,
};
use crate::race::{RACE_FOTA_START_BYTE, RACE_TYPE_CMD_EXPECT_RESP, RACE_TYPE_RESP};
use crate::transport::{RaceLink, check_race_status, exchange_ind, wait_frame};

const CMD_TIMEOUT: Duration = Duration::from_secs(9);

/// Query the 4 KiB erased-sector bitmap for `role` (`0` = Agent, `1` = Partner) in 512 KiB
/// windows via `RACE 0x0433`.
///
/// # Errors
///
/// Returns [`AirohaError`] if querying the erased bitmap fails or times out.
pub async fn query_erased_sectors(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    storage_type: u8,
    role: u8,
    part_addr: u32,
    sector_count: usize,
) -> Result<Vec<bool>, AirohaError> {
    let total_bytes = sector_count * SECTOR_SIZE;
    let mut erased = Vec::with_capacity(sector_count);
    let mut offset = 0usize;
    while offset < total_bytes {
        let chunk_len = (total_bytes - offset).min(EXT_READ_PART_LEN);
        let addr = part_addr.saturating_add(u32::try_from(offset).unwrap_or(u32::MAX));
        let mut payload = Vec::with_capacity(10);
        payload.push(storage_type);
        payload.push(role);
        payload.extend_from_slice(&addr.to_le_bytes());
        payload.extend_from_slice(&u32::try_from(chunk_len).unwrap_or(u32::MAX).to_le_bytes());

        let ind = exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_STORAGE_GET_4K_ERASED_STATUS,
            &payload,
            CMD_TIMEOUT,
            CMD_TIMEOUT,
        )
        .await?;
        let chunk_sectors = chunk_len / SECTOR_SIZE;
        let bitmap = ind.get(13..).unwrap_or(&[]);
        erased.extend(parse_erased_bitmap(bitmap, chunk_sectors));
        offset += chunk_len;
    }
    Ok(erased)
}

/// Verify flash contents against `image` across sectors `0..=last_sector` via `RACE 0x0431`
/// partition SHA-256 queries.
///
/// # Errors
///
/// Returns [`AirohaError`] on transport, timeout, or protocol error.
pub async fn verify_prefix_sha256(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    storage_type: u8,
    role: u8,
    part_addr: u32,
    last_sector: usize,
) -> Result<bool, AirohaError> {
    let tail_off = last_sector * SECTOR_SIZE;
    let range = ShaRange {
        storage_type,
        role,
        part_addr,
    };
    if !check_sha256_range(link, clock, image, range, tail_off, SECTOR_SIZE).await? {
        return Ok(false);
    }
    let mut off = 0usize;
    let prefix_bytes = last_sector * SECTOR_SIZE;
    while off < prefix_bytes {
        let len = (prefix_bytes - off).min(EXT_READ_PART_LEN);
        if !check_sha256_range(link, clock, image, range, off, len).await? {
            return Ok(false);
        }
        off += len;
    }
    Ok(true)
}

#[derive(Clone, Copy)]
struct ShaRange {
    storage_type: u8,
    role: u8,
    part_addr: u32,
}

async fn check_sha256_range(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    range: ShaRange,
    offset: usize,
    len: usize,
) -> Result<bool, AirohaError> {
    let addr = range
        .part_addr
        .saturating_add(u32::try_from(offset).unwrap_or(u32::MAX));
    let mut payload = Vec::with_capacity(10);
    payload.push(range.storage_type);
    payload.push(range.role);
    payload.extend_from_slice(&addr.to_le_bytes());
    payload.extend_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_le_bytes());

    let ind = exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_PARTITION_SHA256,
        &payload,
        CMD_TIMEOUT,
        CMD_TIMEOUT,
    )
    .await?;
    if ind.len() < 11 + 32 {
        return Ok(false);
    }
    let expected = sha256_padded_flash_slice(image, offset, len);
    Ok(&ind[11..43] == expected.as_slice())
}

/// Determine whether missing tail page-program ACKs fall within the final in-flight window.
///
/// When all batches have been transmitted and at most `window` commands remain unacknowledged at
/// the tail, USB HID relays may tolerate the missing tail ACK(s) and rely on `0x1C01` SHA-256.
#[must_use]
pub const fn should_tolerate_tail_timeout(
    sent_batches: usize,
    acked_batches: usize,
    total_batches: usize,
    window: usize,
) -> bool {
    let in_flight = sent_batches.saturating_sub(acked_batches);
    total_batches > 0 && sent_batches == total_batches && in_flight > 0 && in_flight <= window
}

/// Parameters controlling sliding-window page programming over `RACE 0x0402`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageProgramConfig {
    /// Target flash storage type identifier returned by partition query.
    pub storage_type: u8,
    /// Number of 256-byte pages packed into each `0x0402` command.
    pub pages_per_pkt: usize,
    /// Maximum number of unacknowledged commands kept in flight.
    pub window: usize,
    /// Optional inter-command delay in milliseconds.
    pub pacing_ms: u64,
    /// Whether to tolerate up to one window of missing tail ACKs after all batches are sent.
    pub tolerate_tail_timeout: bool,
}

/// Program 256-byte pages directly via `RACE 0x0402` with sliding-window pipelining and retry
/// resynchronization.
///
/// # Errors
///
/// Returns [`AirohaError`] on cancellation, transport error, timeout, or repeated write failure.
pub async fn program_pages_direct<F>(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    pages: &[(u32, [u8; PAGE_SIZE])],
    cfg: PageProgramConfig,
    cancel: &AtomicBool,
    mut on_progress: F,
) -> Result<(), AirohaError>
where
    F: FnMut(usize, usize),
{
    let pages_per_pkt = cfg.pages_per_pkt.max(1);
    let max_window = cfg.window.max(1);
    let batches: Vec<&[(u32, [u8; PAGE_SIZE])]> = pages.chunks(pages_per_pkt).collect();
    let total_pages = pages.len();
    let mut acked_batches = 0usize;
    let mut sent_batches = 0usize;
    let mut retries = 0u8;

    while acked_batches < batches.len() {
        check_cancelled(cancel)?;
        while sent_batches < batches.len() && (sent_batches - acked_batches) < max_window {
            let payload = build_page_program_payload(cfg.storage_type, batches[sent_batches]);
            link.send_raw(
                RACE_FOTA_START_BYTE,
                RACE_TYPE_CMD_EXPECT_RESP,
                RACE_STORAGE_PAGE_PROGRAM,
                &payload,
            )
            .await?;
            sent_batches += 1;
            if cfg.pacing_ms > 0 {
                clock.sleep(Duration::from_millis(cfg.pacing_ms)).await;
            }
        }

        match wait_frame(
            link,
            clock,
            RACE_TYPE_RESP,
            RACE_STORAGE_PAGE_PROGRAM,
            CMD_TIMEOUT,
        )
        .await
        {
            Ok(resp) => match check_race_status(&resp, RACE_STORAGE_PAGE_PROGRAM) {
                Ok(()) => {
                    acked_batches += 1;
                    retries = 0;
                    let done_pages = (acked_batches * pages_per_pkt).min(total_pages);
                    on_progress(done_pages, total_pages);
                }
                Err(status_err) => {
                    retries += 1;
                    if retries > 5 {
                        return Err(AirohaError::Protocol(format!(
                            "page program retry limit exceeded ({acked_batches}/{}): {status_err}",
                            batches.len()
                        )));
                    }
                    check_cancelled(cancel)?;
                    clock
                        .sleep(Duration::from_millis(200 * u64::from(retries)))
                        .await;
                    link.drain_rx();
                    sent_batches = acked_batches;
                }
            },
            Err(AirohaError::Timeout(msg)) => {
                if cfg.tolerate_tail_timeout
                    && should_tolerate_tail_timeout(
                        sent_batches,
                        acked_batches,
                        batches.len(),
                        max_window,
                    )
                {
                    on_progress(total_pages, total_pages);
                    break;
                }
                retries += 1;
                if retries > 5 {
                    return Err(AirohaError::Timeout(format!(
                        "page program retry limit exceeded ({acked_batches}/{}): {msg}",
                        batches.len()
                    )));
                }
                check_cancelled(cancel)?;
                clock
                    .sleep(Duration::from_millis(200 * u64::from(retries)))
                    .await;
                link.drain_rx();
                sent_batches = acked_batches;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}
