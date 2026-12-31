//! Single-device Airoha RACE FOTA state machine (e.g. headphones or USB wireless dongles).

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use open_audioctl_transport::Clock;

use crate::error::{
    AirohaError, FotaPhase, FotaProgressCallback, FotaProgressUpdate, FotaSide, check_cancelled,
};
use crate::flash_ops::{
    PageProgramConfig, program_pages_direct, query_erased_sectors, verify_prefix_sha256,
};
use crate::image::{
    FotaMode, PRE_POLL_WINDOW, RACE_BLUETOOTH_TWS_GET_BATTERY, RACE_FOTA_COMMIT,
    RACE_FOTA_GET_VERSION, RACE_FOTA_INTEGRITY_CHECK, RACE_FOTA_PARTITION_INFO_QUERY,
    RACE_FOTA_QUERY_STATE, RACE_FOTA_QUERY_TRANSMIT_INTERVAL, RACE_FOTA_START,
    RACE_FOTA_START_TRANSACTION, RACE_FOTA_WRITE_STATE, RACE_SDK_PRODUCT_PROBE,
    RACE_STORAGE_PARTITION_ERASE, SECTOR_SIZE, STATE_SINGLE_ERASED, STATE_SINGLE_ERASING,
    STATE_SINGLE_PROGRAMMING, STATE_SINGLE_READY, align_4k, collect_non_blank_pages,
};
use crate::race::{
    RACE_FOTA_START_BYTE, RACE_START_BYTE, RACE_TYPE_CMD_EXPECT_RESP, RACE_TYPE_RESP,
    RaceChannelMode,
};
use crate::transport::{
    RaceLink, check_race_status, exchange_ind, exchange_resp, send_fota_cancel, wait_frame,
};

const CMD_TIMEOUT: Duration = Duration::from_secs(9);
const INTEGRITY_TIMEOUT: Duration = Duration::from_secs(90);
const SHORT_TIMEOUT: Duration = Duration::from_secs(3);

/// Device-specific parameters for [`run_single_fota`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleFotaConfig {
    /// FOTA mode byte sent in `RACE_FOTA_START` (`0x1C08`).
    pub fota_mode: FotaMode,
    /// Number of 256-byte pages bundled per `RACE_STORAGE_PAGE_PROGRAM` (`0x0402`) command.
    pub pages_per_packet: usize,
    /// Maximum in-flight page-program commands (clamped to `1..=PRE_POLL_WINDOW`).
    pub window_size: usize,
    /// Inter-command delay in milliseconds between pipelined page writes.
    pub pacing_ms: u64,
    /// Whether the target supports persistent FOTA state queries and resume masks.
    pub resumable: bool,
    /// Whether to run the `RACE_SDK_PRODUCT_PROBE` (`0x0A0C`) handshake before FOTA.
    pub run_sdk_probe: bool,
    /// Whether `RACE_FOTA_COMMIT` (`0x1C02`) echoes `0x5A` instead of `0x5B`.
    pub commit_expects_cmd_type: bool,
    /// Payload bytes sent with `RACE_FOTA_COMMIT` (`0x1C02`).
    pub commit_payload: Vec<u8>,
    /// Payload bytes sent with `RACE_FOTA_STOP` (`0x1C03`) when aborting on error.
    pub cancel_payload: Vec<u8>,
    /// Minimum required battery percentage (inclusive: `level < min` fails precondition).
    pub min_battery_pct: Option<u8>,
}

/// Execute a full Single-device Airoha RACE FOTA update.
///
/// On failure after entering the FOTA channel (`0x15`), sends a best-effort `0x1C03` cancel
/// frame before returning the error.
///
/// # Errors
///
/// Returns [`AirohaError`] if cancellation, precondition checks, erase, transfer, integrity
/// verification, or commit fails.
pub async fn run_single_fota(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &SingleFotaConfig,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let result = run_single_fota_inner(link, clock, image, cfg, cancel, on_progress).await;
    if result.is_err() && link.channel_byte() == RACE_FOTA_START_BYTE {
        send_fota_cancel(link, clock, &cfg.cancel_payload).await;
    }
    result
}

async fn run_single_fota_inner(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &SingleFotaConfig,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    check_cancelled(cancel)?;
    emit(on_progress, FotaPhase::Preparing, 5, None, None);

    if cfg.run_sdk_probe {
        run_sdk_probe(link, clock).await?;
    }

    if let Some(min_batt) = cfg.min_battery_pct {
        check_single_battery(link, clock, min_batt).await?;
    }

    // Best-effort version probe matching standard Airoha single-device flows.
    let _ = exchange_ind(
        link,
        clock,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0x00],
        SHORT_TIMEOUT,
        SHORT_TIMEOUT,
    )
    .await;

    let already_ready = if cfg.resumable {
        query_single_state(link, clock)
            .await
            .is_ok_and(|s| s == STATE_SINGLE_READY)
    } else {
        false
    };

    let (storage_type, part_addr, part_len) = query_single_partition(link, clock).await?;
    let aligned_len = align_4k(image.len());
    let usable_len = if cfg.resumable {
        part_len.saturating_sub(SECTOR_SIZE)
    } else {
        part_len
    };
    if aligned_len > usable_len {
        return Err(AirohaError::Verification(format!(
            "firmware image ({aligned_len} bytes) exceeds device partition ({usable_len} bytes)"
        )));
    }

    // Enter FOTA channel framing (0x05 -> 0x15).
    link.set_channel_mode(RaceChannelMode::Fota);
    if cfg.resumable {
        exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_START,
            &[0x01, cfg.fota_mode as u8],
            CMD_TIMEOUT,
            CMD_TIMEOUT,
        )
        .await?;
    } else {
        exchange_resp(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_START,
            &[0x01, cfg.fota_mode as u8],
            CMD_TIMEOUT,
        )
        .await?;
    }

    if !already_ready {
        transfer_single_image(
            link,
            clock,
            image,
            cfg,
            SinglePartition {
                storage_type,
                part_addr,
            },
            cancel,
            on_progress,
        )
        .await?;
    }

    // Final cancellation barrier before non-cancellable commit & reboot.
    check_cancelled(cancel)?;
    emit(on_progress, FotaPhase::Committing, 96, None, None);
    commit_single(link, clock, cfg).await?;
    emit(on_progress, FotaPhase::Rebooting, 100, None, None);
    Ok(())
}

#[derive(Clone, Copy)]
struct SinglePartition {
    storage_type: u8,
    part_addr: u32,
}

async fn transfer_single_image(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &SingleFotaConfig,
    part: SinglePartition,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let pacing_ms = resolve_pacing_ms(link, clock, cfg).await;
    let sector_count = image.len().div_ceil(SECTOR_SIZE);
    let (need_erase, need_write) = if cfg.resumable {
        determine_single_resume_masks(link, clock, image, part, sector_count).await?
    } else {
        (vec![true; sector_count], vec![true; sector_count])
    };

    let any_erase = need_erase.iter().any(|&v| v);
    let any_write = need_write.iter().any(|&v| v);

    if any_erase || !cfg.resumable {
        exchange_resp(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_START_TRANSACTION,
            &[],
            CMD_TIMEOUT,
        )
        .await?;
    }

    if any_erase {
        if cfg.resumable {
            write_single_state(link, clock, STATE_SINGLE_ERASING).await?;
        }
        erase_single_sectors(link, clock, part, &need_erase, cfg, cancel, on_progress).await?;
        if cfg.resumable {
            write_single_state(link, clock, STATE_SINGLE_ERASED).await?;
        }
    }

    if any_write {
        if cfg.resumable {
            write_single_state(link, clock, STATE_SINGLE_PROGRAMMING).await?;
        }
        let pages = collect_non_blank_pages(image, part.part_addr, Some(&need_write));
        let tolerate_tail = link.prefers_tail_timeout_tolerance();
        program_pages_direct(
            link,
            clock,
            &pages,
            PageProgramConfig {
                storage_type: part.storage_type,
                pages_per_pkt: cfg.pages_per_packet.max(1),
                window: cfg.window_size.clamp(1, PRE_POLL_WINDOW),
                pacing_ms,
                tolerate_tail_timeout: tolerate_tail,
            },
            cancel,
            |done, total| {
                let pct = 25 + u8::try_from((done * 65) / total.max(1)).unwrap_or(65);
                emit(
                    on_progress,
                    FotaPhase::Transferring,
                    pct,
                    Some(done),
                    Some(total),
                );
            },
        )
        .await?;
    }

    // Device-side integrity check (SHA-256 + internal signature).
    check_cancelled(cancel)?;
    emit(on_progress, FotaPhase::VerifyingDevice, 92, None, None);
    exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0x01, 0x00, part.storage_type],
        CMD_TIMEOUT,
        INTEGRITY_TIMEOUT,
    )
    .await?;

    if cfg.resumable {
        write_single_state(link, clock, STATE_SINGLE_READY).await?;
        let state = query_single_state(link, clock).await?;
        if state != STATE_SINGLE_READY {
            return Err(AirohaError::Protocol(format!(
                "expected fota state 0x{STATE_SINGLE_READY:04x}, got 0x{state:04x}"
            )));
        }
    }
    Ok(())
}

async fn resolve_pacing_ms(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    cfg: &SingleFotaConfig,
) -> u64 {
    let mut pacing_ms = cfg.pacing_ms;
    if cfg.resumable
        && let Ok(ind) = exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_QUERY_TRANSMIT_INTERVAL,
            &[0x01, 0x00],
            SHORT_TIMEOUT,
            SHORT_TIMEOUT,
        )
        .await
        && ind.len() >= 5
    {
        let dev_ms = u16::from_le_bytes([ind[3], ind[4]]);
        if dev_ms > 0 {
            pacing_ms = u64::from(dev_ms);
        }
    }
    pacing_ms
}

async fn run_sdk_probe(link: &mut dyn RaceLink, clock: &dyn Clock) -> Result<(), AirohaError> {
    exchange_resp(
        link,
        clock,
        RACE_START_BYTE,
        RACE_SDK_PRODUCT_PROBE,
        &[0x02, 0x10, 0xE8, 0x03, 0x00, 0x00],
        SHORT_TIMEOUT,
    )
    .await?;
    // Secondary target=0x01 probe is optional.
    let _ = exchange_resp(
        link,
        clock,
        RACE_START_BYTE,
        RACE_SDK_PRODUCT_PROBE,
        &[0x01, 0x10, 0xE8, 0x03, 0x00, 0x00],
        SHORT_TIMEOUT,
    )
    .await;
    Ok(())
}

async fn check_single_battery(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    min_pct: u8,
) -> Result<(), AirohaError> {
    let ind = exchange_ind(
        link,
        clock,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0x00],
        SHORT_TIMEOUT,
        SHORT_TIMEOUT,
    )
    .await?;
    let Some(&level) = ind.get(2) else {
        return Err(AirohaError::Precondition(format!(
            "device battery query returned truncated indication ({} bytes)",
            ind.len()
        )));
    };
    if level > 100 {
        return Err(AirohaError::Precondition(format!(
            "device battery query returned invalid level ({level}%)"
        )));
    }
    if level < min_pct {
        return Err(AirohaError::Precondition(format!(
            "device battery {level}% is below required threshold ({min_pct}%)"
        )));
    }
    Ok(())
}

async fn query_single_state(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
) -> Result<u16, AirohaError> {
    let ch = link.channel_byte();
    let resp = exchange_resp(link, clock, ch, RACE_FOTA_QUERY_STATE, &[], SHORT_TIMEOUT).await?;
    if resp.len() < 3 {
        return Err(AirohaError::Protocol(
            "race fota query state response truncated".to_owned(),
        ));
    }
    Ok(u16::from_le_bytes([resp[1], resp[2]]))
}

async fn write_single_state(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    state: u16,
) -> Result<(), AirohaError> {
    exchange_resp(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_WRITE_STATE,
        &state.to_le_bytes(),
        CMD_TIMEOUT,
    )
    .await?;
    Ok(())
}

async fn query_single_partition(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
) -> Result<(u8, u32, usize), AirohaError> {
    let resp = exchange_resp(
        link,
        clock,
        RACE_START_BYTE,
        RACE_FOTA_PARTITION_INFO_QUERY,
        &[0x00],
        SHORT_TIMEOUT,
    )
    .await?;
    if resp.len() < 11 {
        return Err(AirohaError::Protocol(format!(
            "race fota partition info response truncated ({} bytes)",
            resp.len()
        )));
    }
    let storage_type = resp[2];
    let addr = u32::from_le_bytes([resp[3], resp[4], resp[5], resp[6]]);
    let len = usize::try_from(u32::from_le_bytes([resp[7], resp[8], resp[9], resp[10]]))
        .unwrap_or(usize::MAX);
    Ok((storage_type, addr, len))
}

async fn determine_single_resume_masks(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    part: SinglePartition,
    sector_count: usize,
) -> Result<(Vec<bool>, Vec<bool>), AirohaError> {
    let erased = query_erased_sectors(
        link,
        clock,
        part.storage_type,
        0x00,
        part.part_addr,
        sector_count,
    )
    .await?;
    if erased.iter().all(|&e| e) {
        return Ok((vec![false; sector_count], vec![true; sector_count]));
    }
    if erased.first().copied() == Some(true) {
        let need_erase = erased.iter().map(|&e| !e).collect();
        return Ok((need_erase, vec![true; sector_count]));
    }

    let last_written = erased.iter().rposition(|&e| !e).unwrap_or(0);
    let prefix_ok = verify_prefix_sha256(
        link,
        clock,
        image,
        part.storage_type,
        0x00,
        part.part_addr,
        last_written,
    )
    .await?;
    if prefix_ok {
        let mut need_erase = vec![false; sector_count];
        let mut need_write = vec![false; sector_count];
        for s in (last_written + 1)..sector_count {
            need_erase[s] = !erased[s];
            need_write[s] = true;
        }
        Ok((need_erase, need_write))
    } else {
        let need_erase = erased.iter().map(|&e| !e).collect();
        Ok((need_erase, vec![true; sector_count]))
    }
}

async fn erase_single_sectors(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    part: SinglePartition,
    need_erase: &[bool],
    cfg: &SingleFotaConfig,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let targets: Vec<usize> = need_erase
        .iter()
        .enumerate()
        .filter_map(|(idx, &yes)| yes.then_some(idx))
        .collect();
    let total = targets.len().max(1);
    for (done, sec) in targets.into_iter().enumerate() {
        check_cancelled(cancel)?;
        let addr = part
            .part_addr
            .saturating_add(u32::try_from(sec * SECTOR_SIZE).unwrap_or(u32::MAX));
        let mut payload = Vec::with_capacity(9);
        payload.push(part.storage_type);
        payload.extend_from_slice(&u32::try_from(SECTOR_SIZE).unwrap_or(4096).to_le_bytes());
        payload.extend_from_slice(&addr.to_le_bytes());

        let mut last_err = None;
        for attempt in 0..3u8 {
            let res = if cfg.resumable {
                exchange_ind(
                    link,
                    clock,
                    RACE_FOTA_START_BYTE,
                    RACE_STORAGE_PARTITION_ERASE,
                    &payload,
                    CMD_TIMEOUT,
                    CMD_TIMEOUT,
                )
                .await
            } else {
                exchange_resp(
                    link,
                    clock,
                    RACE_FOTA_START_BYTE,
                    RACE_STORAGE_PARTITION_ERASE,
                    &payload,
                    CMD_TIMEOUT,
                )
                .await
            };
            match res {
                Ok(_) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    last_err = Some(err);
                    link.drain_rx();
                    clock
                        .sleep(Duration::from_millis(50 * u64::from(attempt + 1)))
                        .await;
                }
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        if !cfg.resumable {
            clock.sleep(Duration::from_millis(5)).await;
        }
        let pct = 10 + u8::try_from(((done + 1) * 15) / total).unwrap_or(15);
        emit(
            on_progress,
            FotaPhase::Erasing,
            pct,
            Some(done + 1),
            Some(total),
        );
    }
    Ok(())
}

async fn commit_single(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    cfg: &SingleFotaConfig,
) -> Result<(), AirohaError> {
    let ch = if cfg.commit_expects_cmd_type {
        RACE_FOTA_START_BYTE
    } else {
        RACE_START_BYTE
    };
    link.send_raw(
        ch,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_COMMIT,
        &cfg.commit_payload,
    )
    .await?;
    let expected_type = if cfg.commit_expects_cmd_type {
        RACE_TYPE_CMD_EXPECT_RESP
    } else {
        RACE_TYPE_RESP
    };
    // Device may reboot immediately upon accepting commit, closing the link.
    match wait_frame(
        link,
        clock,
        expected_type,
        RACE_FOTA_COMMIT,
        Duration::from_secs(15),
    )
    .await
    {
        Ok(resp) => check_race_status(&resp, RACE_FOTA_COMMIT),
        Err(AirohaError::Transport(_)) => Ok(()),
        Err(err) => Err(err),
    }
}

fn emit(
    on_progress: &mut FotaProgressCallback<'_>,
    phase: FotaPhase,
    percent: u8,
    done: Option<usize>,
    total: Option<usize>,
) {
    on_progress(FotaProgressUpdate {
        phase,
        side: FotaSide::Single,
        stage_index: 1,
        percent,
        done,
        total,
    });
}
