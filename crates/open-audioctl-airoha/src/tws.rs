//! Dual-TWS Airoha RACE FOTA state machine with Role Handover (RHO).

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use open_audioctl_transport::{BoxFuture, Clock};

use crate::error::{
    AirohaError, FotaPhase, FotaProgressCallback, FotaProgressUpdate, FotaSide, check_cancelled,
};
use crate::flash_ops::query_erased_sectors;
use crate::image::{
    FotaMode, RACE_BLUETOOTH_ROLE_SWITCH, RACE_FOTA_GET_VERSION, RACE_FOTA_INTEGRITY_CHECK,
    RACE_FOTA_QUERY_TRANSMIT_INTERVAL, RACE_FOTA_START, RACE_HOSTAUDIO_MMI_SET_ENUM, SECTOR_SIZE,
    STATE_TWS_READY, align_4k,
};
use crate::race::{RACE_FOTA_START_BYTE, RACE_START_BYTE, RaceChannelMode};
use crate::transport::{RaceLink, exchange_ind, send_fota_cancel};
use crate::tws_ops::{
    CMD_TIMEOUT, INTEGRITY_TIMEOUT, PassContext, SHORT_TIMEOUT, SideSkip, check_tws_battery,
    classify_side_resume, commit_dual, detect_active_side, emit, query_dual_partition,
    query_dual_state, run_tws_erase_stage, run_tws_program_and_verify, start_tws_transaction,
    write_dual_state,
};

const RHO_TIMEOUT: Duration = Duration::from_secs(20);

/// Factory called after Role Handover (RHO) when the earbuds drop and re-establish the link.
pub type ReconnectLinkFn =
    Box<dyn FnMut() -> BoxFuture<'static, Result<Box<dyn RaceLink>, AirohaError>> + Send>;

/// Configuration for Dual-TWS RHO FOTA over Bluetooth Classic SPP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwsRhoFotaConfig {
    /// Minimum required battery percentage on both earbuds before starting transfer (`0` disables).
    pub min_transfer_battery_pct: u8,
    /// Minimum required battery percentage on both earbuds before committing (`0` disables).
    pub min_commit_battery_pct: u8,
    /// Number of 256-byte pages bundled per `RACE_STORAGE_PAGE_PROGRAM` (`0x0402`) command.
    pub pages_per_packet: usize,
}

/// Run the full Airoha Dual-TWS FOTA update with Role Handover (RHO):
/// Pass 1 (erase both + program Agent) -> RHO (`0x0CD7`) -> Pass 2 (program former Partner) ->
/// Dual Commit (`0x1C11`).
///
/// On failure while in FOTA channel mode (`0x15`), sends a best-effort `0x1C03` cancel frame.
///
/// # Errors
///
/// Returns [`AirohaError`] on cancellation, precondition failure, transfer/integrity error,
/// role-handover failure, or commit error.
pub async fn run_tws_rho_fota(
    mut link: Box<dyn RaceLink>,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &TwsRhoFotaConfig,
    mut reconnect: ReconnectLinkFn,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let result = run_tws_rho_inner(
        &mut link,
        clock,
        image,
        cfg,
        &mut reconnect,
        cancel,
        on_progress,
    )
    .await;
    if result.is_err() && link.channel_byte() == RACE_FOTA_START_BYTE {
        send_fota_cancel(link.as_mut(), clock, &[0x07, 0x03, 0x00]).await;
    }
    result
}

async fn run_tws_rho_inner(
    link: &mut Box<dyn RaceLink>,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &TwsRhoFotaConfig,
    reconnect: &mut ReconnectLinkFn,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    let mut both_ready = false;
    for pass in 0u8..3 {
        check_cancelled(cancel)?;
        link.set_channel_mode(RaceChannelMode::Normal);

        let active_side = detect_active_side(link.as_mut(), clock).await;
        let ctx = PassContext {
            pass,
            side: active_side,
            stage_index: (pass + 1).min(2),
        };

        // [1] Query Phase (channel 0x05)
        emit(
            on_progress,
            FotaProgressUpdate {
                phase: FotaPhase::Preparing,
                side: ctx.side,
                stage_index: ctx.stage_index,
                percent: if pass == 0 { 5 } else { 52 },
                done: None,
                total: None,
            },
        );
        if pass == 0 && cfg.min_transfer_battery_pct > 0 {
            check_tws_battery(link.as_mut(), clock, cfg.min_transfer_battery_pct).await?;
        }
        probe_dual_versions(link.as_mut(), clock).await;
        let (agent_state, partner_state) = query_dual_state(link.as_mut(), clock).await?;

        // [2] State Dispatch
        if agent_state == STATE_TWS_READY && partner_state == STATE_TWS_READY && pass > 0 {
            both_ready = true;
            break;
        }
        if agent_state == STATE_TWS_READY && partner_state != STATE_TWS_READY {
            perform_role_switch(link, clock, reconnect, ctx.stage_index, cancel, on_progress)
                .await?;
            continue;
        }

        // [3] Transfer Pass (one earbud programmed per pass)
        let (agent_done, partner_done) =
            run_tws_transfer_pass(link.as_mut(), clock, image, cfg, ctx, cancel, on_progress)
                .await?;

        if agent_done && partner_done {
            both_ready = true;
            break;
        }
        if agent_done {
            perform_role_switch(link, clock, reconnect, ctx.stage_index, cancel, on_progress)
                .await?;
        }
    }

    if !both_ready {
        return Err(AirohaError::Verification(
            "tws pair not in ready state before commit".to_owned(),
        ));
    }

    // [5] Commit & Reboot (non-cancellable once commit is transmitted)
    check_cancelled(cancel)?;
    emit(
        on_progress,
        FotaProgressUpdate {
            phase: FotaPhase::Committing,
            side: FotaSide::Single,
            stage_index: 2,
            percent: 96,
            done: None,
            total: None,
        },
    );
    if cfg.min_commit_battery_pct > 0 {
        check_tws_battery(link.as_mut(), clock, cfg.min_commit_battery_pct).await?;
    }
    let (a_st, p_st) = query_dual_state(link.as_mut(), clock).await?;
    if a_st != STATE_TWS_READY || p_st != STATE_TWS_READY {
        return Err(AirohaError::Verification(format!(
            "tws pair not in ready state before commit (agent=0x{a_st:04x}, partner=0x{p_st:04x})"
        )));
    }
    commit_dual(link.as_mut(), clock).await?;
    emit(
        on_progress,
        FotaProgressUpdate {
            phase: FotaPhase::Rebooting,
            side: FotaSide::Single,
            stage_index: 2,
            percent: 100,
            done: None,
            total: None,
        },
    );
    Ok(())
}

async fn probe_dual_versions(link: &mut dyn RaceLink, clock: &dyn Clock) {
    for role in [0x00u8, 0x01u8] {
        let _ = exchange_ind(
            link,
            clock,
            RACE_START_BYTE,
            RACE_FOTA_GET_VERSION,
            &[role],
            SHORT_TIMEOUT,
            SHORT_TIMEOUT,
        )
        .await;
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "sequential Dual-TWS FOTA transfer pass (partition, start, resume, erase, program, integrity)"
)]
async fn run_tws_transfer_pass(
    link: &mut dyn RaceLink,
    clock: &dyn Clock,
    image: &[u8],
    cfg: &TwsRhoFotaConfig,
    ctx: PassContext,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(bool, bool), AirohaError> {
    let part = query_dual_partition(link, clock).await?;
    let aligned_len = align_4k(image.len());
    if aligned_len > part.agent_len.saturating_sub(SECTOR_SIZE)
        || aligned_len > part.partner_len.saturating_sub(SECTOR_SIZE)
    {
        return Err(AirohaError::Verification(format!(
            "firmware image ({aligned_len} bytes) exceeds earbud partition capacity"
        )));
    }

    // Enter FOTA channel 0x15.
    link.set_channel_mode(RaceChannelMode::Fota);
    exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_START,
        &[0x03, FotaMode::Active as u8],
        CMD_TIMEOUT,
        CMD_TIMEOUT,
    )
    .await?;

    let _ = exchange_ind(
        link,
        clock,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_QUERY_TRANSMIT_INTERVAL,
        &[0x01, 0x00],
        SHORT_TIMEOUT,
        SHORT_TIMEOUT,
    )
    .await;

    let sector_count = image.len().div_ceil(SECTOR_SIZE);
    let agent_erased = query_erased_sectors(
        link,
        clock,
        part.agent_storage,
        0x00,
        part.agent_addr,
        sector_count,
    )
    .await?;
    let partner_erased = query_erased_sectors(
        link,
        clock,
        part.partner_storage,
        0x01,
        part.partner_addr,
        sector_count,
    )
    .await?;

    let agent_resume = classify_side_resume(
        link,
        clock,
        image,
        part.agent_storage,
        0x00,
        part.agent_addr,
        &agent_erased,
    )
    .await?;
    let partner_resume = classify_side_resume(
        link,
        clock,
        image,
        part.partner_storage,
        0x01,
        part.partner_addr,
        &partner_erased,
    )
    .await?;

    start_tws_transaction(link, clock, agent_resume.skip, partner_resume.skip).await?;
    run_tws_erase_stage(
        link,
        clock,
        part,
        (&agent_resume.need_erase, &partner_resume.need_erase),
        (partner_resume.skip, ctx),
        cancel,
        on_progress,
    )
    .await?;

    if agent_resume.skip != SideSkip::AllStages {
        run_tws_program_and_verify(
            link,
            clock,
            image,
            (part, cfg, ctx),
            (&agent_resume.need_write, partner_resume.skip),
            cancel,
            on_progress,
        )
        .await?;
    }

    if partner_resume.skip == SideSkip::AllStages {
        exchange_ind(
            link,
            clock,
            RACE_FOTA_START_BYTE,
            RACE_FOTA_INTEGRITY_CHECK,
            &[0x01, 0x01, part.partner_storage],
            CMD_TIMEOUT,
            INTEGRITY_TIMEOUT,
        )
        .await?;
        write_dual_state(link, clock, STATE_TWS_READY).await?;
    }

    let (a_st, p_st) = query_dual_state(link, clock).await?;
    Ok((a_st == STATE_TWS_READY, p_st == STATE_TWS_READY))
}

async fn perform_role_switch(
    link: &mut Box<dyn RaceLink>,
    clock: &dyn Clock,
    reconnect: &mut ReconnectLinkFn,
    stage_index: u8,
    cancel: &AtomicBool,
    on_progress: &mut FotaProgressCallback<'_>,
) -> Result<(), AirohaError> {
    emit(
        on_progress,
        FotaProgressUpdate {
            phase: FotaPhase::RoleSwitching,
            side: FotaSide::Single,
            stage_index,
            percent: 50,
            done: None,
            total: None,
        },
    );
    let mut disconnected = false;
    match exchange_ind(
        link.as_mut(),
        clock,
        RACE_FOTA_START_BYTE,
        RACE_BLUETOOTH_ROLE_SWITCH,
        &[],
        RHO_TIMEOUT,
        RHO_TIMEOUT,
    )
    .await
    {
        Ok(_) => {
            let deadline = clock.now() + Duration::from_secs(5);
            loop {
                match link.read_next(clock, deadline).await {
                    Ok(tagged)
                        if tagged.frame.race_id == RACE_HOSTAUDIO_MMI_SET_ENUM
                            && tagged.frame.payload.len() >= 3
                            && u16::from_le_bytes([
                                tagged.frame.payload[0],
                                tagged.frame.payload[1],
                            ]) == 0x0014 =>
                    {
                        break;
                    }
                    Ok(_) => {}
                    Err(AirohaError::Transport(_)) => {
                        disconnected = true;
                        break;
                    }
                    Err(AirohaError::Timeout(_)) => break,
                    Err(err) => return Err(err),
                }
            }
        }
        Err(AirohaError::Transport(_)) => disconnected = true,
        Err(err) => return Err(err),
    }

    clock.sleep(Duration::from_millis(250)).await;
    if disconnected {
        let mut last_err = None;
        for _ in 0..8u8 {
            check_cancelled(cancel)?;
            match reconnect().await {
                Ok(new_link) => {
                    *link = new_link;
                    return Ok(());
                }
                Err(err) => {
                    last_err = Some(err);
                    clock.sleep(Duration::from_secs(2)).await;
                }
            }
        }
        return Err(last_err.unwrap_or_else(|| {
            AirohaError::Transport("failed to reconnect after role handover".to_owned())
        }));
    }
    Ok(())
}
