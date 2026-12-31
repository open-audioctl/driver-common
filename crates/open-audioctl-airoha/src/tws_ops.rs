//! Internal Dual-TWS RACE wire helpers, resume classification, and dual-sector erase logic.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use open_audioctl_transport::Clock;

use crate::error::{
    AirohaError, FotaPhase, FotaProgressCallback, FotaProgressUpdate, FotaSide, check_cancelled,
};
use crate::flash_ops::{PageProgramConfig, program_pages_direct, verify_prefix_sha256};
use crate::image::{
    PRE_POLL_WINDOW, RACE_BLUETOOTH_IS_AGENT_RIGHT, RACE_BLUETOOTH_TWS_GET_BATTERY,
    RACE_FOTA_DUAL_COMMIT, RACE_FOTA_DUAL_PARTITION_INFO, RACE_FOTA_DUAL_QUERY_STATE,
    RACE_FOTA_DUAL_START_TRANSACTION, RACE_FOTA_DUAL_WRITE_STATE, RACE_FOTA_INTEGRITY_CHECK,
    RACE_FOTA_START_TRANSACTION, RACE_FOTA_WRITE_STATE, RACE_STORAGE_DUAL_PARTITION_ERASE,
    SECTOR_SIZE, STATE_TWS_ERASED, STATE_TWS_ERASING, STATE_TWS_PROGRAMMING, STATE_TWS_READY,
    collect_non_blank_pages,
};
use crate::race::{RACE_FOTA_START_BYTE, RACE_START_BYTE, RACE_TYPE_CMD_EXPECT_RESP};
use crate::transport::{RaceLink, check_race_status, exchange_ind, exchange_resp, wait_frame};
use crate::tws::TwsRhoFotaConfig;

pub(crate) const CMD_TIMEOUT: Duration = Duration::from_secs(9);
pub(crate) const INTEGRITY_TIMEOUT: Duration = Duration::from_secs(90);
pub(crate) const SHORT_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SideSkip {
    None,
    EraseOnly,
    AllStages,
}

#[derive(Clone, Copy)]
pub(crate) struct PassContext {
    pub(crate) pass: u8,
    pub(crate) side: FotaSide,
    pub(crate) stage_index: u8,
}

#[derive(Clone, Copy)]
pub(crate) struct DualPartition {
    pub(crate) agent_storage: u8,
    pub(crate) agent_addr: u32,
    pub(crate) agent_len: usize,
    pub(crate) partner_storage: u8,
    pub(crate) partner_addr: u32,
    pub(crate) partner_len: usize,
}

pub(crate) struct SideResume {
    pub(crate) skip: SideSkip,
    pub(crate) need_erase: Vec<bool>,
    pub(crate) need_write: Vec<bool>,
}

pub(crate) fn emit(on_progress: &mut FotaProgressCallback<'_>, update: FotaProgressUpdate) {
    on_progress(update);
}

pub(crate) async fn detect_active_side(link: &mut dyn RaceLink, clock: &dyn Clock) -> FotaSide {
    match exchange_resp(
        link,
        clock,
        RACE_START_BYTE,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[],
        SHORT_TIMEOUT,
    )
    .await
    {
        Ok(resp) if resp.len() >= 2 && resp[0] == 0 => {
            if resp[1] == 1 {
                FotaSide::Right
            } else {
                FotaSide::Left
            }
        }
        _ => FotaSide::Single,
    }
}

pub(crate) async fn query_dual_partition(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
) -> Result<DualPartition, AirohaError> {
    let ind = exchange_ind(
        link,
        clock,
        RACE_START_BYTE,
        RACE_FOTA_DUAL_PARTITION_INFO,
        &[0x00],
        SHORT_TIMEOUT,
        CMD_TIMEOUT,
    )
    .await?;
    if ind.len() < 17 {
        return Err(AirohaError::Protocol(format!(
            "race fota dual partition info truncated ({} bytes)",
            ind.len()
        )));
    }
    let agent_len = usize::try_from(u32::from_le_bytes([ind[7], ind[8], ind[9], ind[10]]))
        .unwrap_or(usize::MAX);
    let partner_len = if ind.len() >= 20 {
        usize::try_from(u32::from_le_bytes([ind[16], ind[17], ind[18], ind[19]]))
            .unwrap_or(usize::MAX)
    } else {
        agent_len
    };
    Ok(DualPartition {
        agent_storage: ind[2],
        agent_addr: u32::from_le_bytes([ind[3], ind[4], ind[5], ind[6]]),
        agent_len,
        partner_storage: ind[11],
        partner_addr: u32::from_le_bytes([ind[12], ind[13], ind[14], ind[15]]),
        partner_len,
    })
}

pub(crate) async fn classify_side_resume(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    storage_type: u8,
    role: u8,
    part_addr: u32,
    erased: &[bool],
) -> Result<SideResume, AirohaError> {
    let sector_count = erased.len();
    if erased.iter().all(|&e| e) {
        return Ok(SideResume {
            skip: SideSkip::EraseOnly,
            need_erase: vec![false; sector_count],
            need_write: vec![true; sector_count],
        });
    }
    if erased.first().copied() == Some(true) {
        return Ok(SideResume {
            skip: SideSkip::None,
            need_erase: erased.iter().map(|&e| !e).collect(),
            need_write: vec![true; sector_count],
        });
    }
    let last_written = erased.iter().rposition(|&e| !e).unwrap_or(0);
    let ok = verify_prefix_sha256(
        link,
        clock,
        image,
        storage_type,
        role,
        part_addr,
        last_written,
    )
    .await?;
    if ok && last_written + 1 == sector_count {
        return Ok(SideResume {
            skip: SideSkip::AllStages,
            need_erase: vec![false; sector_count],
            need_write: vec![false; sector_count],
        });
    }
    if ok {
        let mut need_erase = vec![false; sector_count];
        let mut need_write = vec![false; sector_count];
        for s in (last_written + 1)..sector_count {
            need_erase[s] = !erased[s];
            need_write[s] = true;
        }
        return Ok(SideResume {
            skip: SideSkip::EraseOnly,
            need_erase,
            need_write,
        });
    }
    Ok(SideResume {
        skip: SideSkip::None,
        need_erase: erased.iter().map(|&e| !e).collect(),
        need_write: vec![true; sector_count],
    })
}

pub(crate) async fn start_tws_transaction(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    agent_skip: SideSkip,
    partner_skip: SideSkip,
) -> Result<(), AirohaError> {
    if partner_skip == SideSkip::None && agent_skip == SideSkip::None {
        exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_DUAL_START_TRANSACTION,
            &[],
            CMD_TIMEOUT,
            CMD_TIMEOUT,
        )
        .await?;
    } else if agent_skip != SideSkip::AllStages {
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
    Ok(())
}

pub(crate) async fn run_tws_erase_stage(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    part: DualPartition,
    masks: (&[bool], &[bool]),
    stage: (SideSkip, PassContext),
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let (agent_need_erase, partner_need_erase) = masks;
    let (partner_skip, ctx) = stage;
    let any_agent_erase = agent_need_erase.iter().any(|&v| v);
    let any_partner_erase =
        partner_skip != SideSkip::AllStages && partner_need_erase.iter().any(|&v| v);
    if !any_agent_erase && !any_partner_erase {
        return Ok(());
    }

    if any_partner_erase {
        write_dual_state(link, clock, STATE_TWS_ERASING).await?;
    } else {
        write_agent_state(link, clock, STATE_TWS_ERASING).await?;
    }

    let empty_mask = vec![false; agent_need_erase.len()];
    let partner_mask = if partner_skip == SideSkip::AllStages {
        &empty_mask
    } else {
        partner_need_erase
    };
    erase_dual_sectors(
        link,
        clock,
        part,
        (agent_need_erase, partner_mask),
        ctx,
        cancel,
        on_progress,
    )
    .await?;

    if any_partner_erase {
        write_dual_state(link, clock, STATE_TWS_ERASED).await?;
    } else {
        write_agent_state(link, clock, STATE_TWS_ERASED).await?;
    }
    Ok(())
}

async fn erase_dual_sectors(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    part: DualPartition,
    masks: (&[bool], &[bool]),
    ctx: PassContext,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let (agent_mask, partner_mask) = masks;
    let agent_secs: Vec<usize> = agent_mask
        .iter()
        .enumerate()
        .filter_map(|(i, &y)| y.then_some(i))
        .collect();
    let partner_secs: Vec<usize> = partner_mask
        .iter()
        .enumerate()
        .filter_map(|(i, &y)| y.then_some(i))
        .collect();
    let count = agent_secs.len().max(partner_secs.len());
    let total = count.max(1);

    for idx in 0..count {
        check_cancelled(cancel)?;
        let (a_len, a_addr) = sector_erase_span(agent_secs.get(idx).copied(), part.agent_addr);
        let (p_len, p_addr) = sector_erase_span(partner_secs.get(idx).copied(), part.partner_addr);

        let mut payload = Vec::with_capacity(18);
        payload.push(part.agent_storage);
        payload.extend_from_slice(&a_len.to_le_bytes());
        payload.extend_from_slice(&a_addr.to_le_bytes());
        payload.push(part.partner_storage);
        payload.extend_from_slice(&p_len.to_le_bytes());
        payload.extend_from_slice(&p_addr.to_le_bytes());

        exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_STORAGE_DUAL_PARTITION_ERASE,
            &payload,
            CMD_TIMEOUT,
            CMD_TIMEOUT,
        )
        .await?;

        let base = if ctx.pass == 0 { 8u8 } else { 52u8 };
        let pct = base + u8::try_from(((idx + 1) * 7) / total).unwrap_or(7);
        emit(
            on_progress,
            FotaProgressUpdate {
                phase: FotaPhase::Erasing,
                side: FotaSide::Single,
                stage_index: ctx.stage_index,
                percent: pct,
                done: Some(idx + 1),
                total: Some(total),
            },
        );
    }
    Ok(())
}

fn sector_erase_span(sector: Option<usize>, base_addr: u32) -> (u32, u32) {
    sector.map_or((0u32, base_addr), |sec| {
        (
            u32::try_from(SECTOR_SIZE).unwrap_or(4096),
            base_addr.saturating_add(u32::try_from(sec * SECTOR_SIZE).unwrap_or(u32::MAX)),
        )
    })
}

pub(crate) async fn run_tws_program_and_verify(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    target: (DualPartition, &TwsRhoFotaConfig, PassContext),
    plan: (&[bool], SideSkip),
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let (part, cfg, ctx) = target;
    let (agent_need_write, partner_skip) = plan;
    write_agent_state(link, clock, STATE_TWS_PROGRAMMING).await?;
    let pages = collect_non_blank_pages(image, part.agent_addr, Some(agent_need_write));
    let (base_pct, span_pct) = if partner_skip == SideSkip::AllStages || ctx.pass > 0 {
        (55u8, 35u8)
    } else {
        (15u8, 33u8)
    };
    let tolerate_tail = link.prefers_tail_timeout_tolerance();
    program_pages_direct(
        link,
        clock,
        &pages,
        PageProgramConfig {
            storage_type: part.agent_storage,
            pages_per_pkt: cfg.pages_per_packet.max(1),
            window: PRE_POLL_WINDOW,
            pacing_ms: 0,
            tolerate_tail_timeout: tolerate_tail,
        },
        cancel,
        |done, total| {
            let pct = base_pct
                + u8::try_from((done * usize::from(span_pct)) / total.max(1)).unwrap_or(span_pct);
            emit(
                on_progress,
                FotaProgressUpdate {
                    phase: FotaPhase::Transferring,
                    side: ctx.side,
                    stage_index: ctx.stage_index,
                    percent: pct,
                    done: Some(done),
                    total: Some(total),
                },
            );
        },
    )
    .await?;

    check_cancelled(cancel)?;
    emit(
        on_progress,
        FotaProgressUpdate {
            phase: FotaPhase::VerifyingDevice,
            side: ctx.side,
            stage_index: ctx.stage_index,
            percent: if ctx.pass > 0 { 92 } else { 49 },
            done: None,
            total: None,
        },
    );
    exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0x01, 0x00, part.agent_storage],
        CMD_TIMEOUT,
        INTEGRITY_TIMEOUT,
    )
    .await?;
    write_agent_state(link, clock, STATE_TWS_READY).await?;
    Ok(())
}

pub(crate) async fn query_dual_state(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
) -> Result<(u16, u16), AirohaError> {
    let ch = link.channel_byte();
    let ind = exchange_ind(
        link,
        clock,
        ch,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[],
        SHORT_TIMEOUT,
        CMD_TIMEOUT,
    )
    .await?;
    if ind.len() < 5 {
        return Err(AirohaError::Protocol(
            "race fota dual query state response truncated".to_owned(),
        ));
    }
    Ok((
        u16::from_le_bytes([ind[1], ind[2]]),
        u16::from_le_bytes([ind[3], ind[4]]),
    ))
}

pub(crate) async fn write_agent_state(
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

pub(crate) async fn write_dual_state(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    state: u16,
) -> Result<(), AirohaError> {
    let mut payload = [0u8; 4];
    payload[0..2].copy_from_slice(&state.to_le_bytes());
    payload[2..4].copy_from_slice(&state.to_le_bytes());
    exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_WRITE_STATE,
        &payload,
        CMD_TIMEOUT,
        CMD_TIMEOUT,
    )
    .await?;
    Ok(())
}

pub(crate) async fn check_tws_battery(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    min_pct: u8,
) -> Result<(), AirohaError> {
    for (role, label) in [(0x00u8, "agent"), (0x01u8, "partner")] {
        let ind = exchange_ind(
            link,
            clock,
            RACE_START_BYTE,
            RACE_BLUETOOTH_TWS_GET_BATTERY,
            &[role],
            SHORT_TIMEOUT,
            SHORT_TIMEOUT,
        )
        .await?;
        let Some(&level) = ind.get(2) else {
            return Err(AirohaError::Precondition(format!(
                "{label} earbud battery query returned truncated indication ({} bytes)",
                ind.len()
            )));
        };
        if level > 100 {
            return Err(AirohaError::Precondition(format!(
                "{label} earbud battery query returned invalid level ({level}%)"
            )));
        }
        if level < min_pct {
            return Err(AirohaError::Precondition(format!(
                "{label} earbud battery {level}% is below required threshold ({min_pct}%)"
            )));
        }
    }
    Ok(())
}

pub(crate) async fn commit_dual(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
) -> Result<(), AirohaError> {
    link.send_raw(
        RACE_FOTA_START_BYTE,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_DUAL_COMMIT,
        &[],
    )
    .await?;
    match wait_frame(
        link,
        clock,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_DUAL_COMMIT,
        Duration::from_secs(15),
    )
    .await
    {
        Ok(resp) => check_race_status(&resp, RACE_FOTA_DUAL_COMMIT),
        Err(AirohaError::Transport(_)) => Ok(()),
        Err(err) => Err(err),
    }
}
