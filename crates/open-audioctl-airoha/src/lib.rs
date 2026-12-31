//! OS- and runtime-agnostic Airoha RACE framing and FOTA protocol routines.
//!
//! This crate provides shared framing, image verification, flash erase/program helpers, and
//! Single-device / Dual-TWS Role Handover (RHO) FOTA state machines layered over the abstract
//! [`open_audioctl_transport`] traits. Vendor-specific adapters (such as USB HID relays) and
//! localized user-facing strings stay in the owning driver crates.

pub mod error;
pub mod flash_ops;
pub mod image;
pub mod race;
pub mod single;
pub mod transport;
pub mod tws;
mod tws_ops;

pub use error::{AirohaError, FotaPhase, FotaProgressCallback, FotaProgressUpdate, FotaSide};
pub use flash_ops::{
    PageProgramConfig, program_pages_direct, query_erased_sectors, should_tolerate_tail_timeout,
    verify_prefix_sha256,
};
pub use image::{
    AirohaImageInfo, EXT_READ_PART_LEN, FotaMode, HEADER_SIZE, PAGE_SIZE, PRE_POLL_WINDOW,
    RACE_BLUETOOTH_GET_CLIENT_EXISTENCE, RACE_BLUETOOTH_IS_AGENT_RIGHT, RACE_BLUETOOTH_ROLE_SWITCH,
    RACE_BLUETOOTH_TWS_GET_BATTERY, RACE_FOTA_COMMIT, RACE_FOTA_DUAL_COMMIT,
    RACE_FOTA_DUAL_PARTITION_INFO, RACE_FOTA_DUAL_QUERY_STATE, RACE_FOTA_DUAL_START_TRANSACTION,
    RACE_FOTA_DUAL_WRITE_STATE, RACE_FOTA_GET_VERSION, RACE_FOTA_INTEGRITY_CHECK,
    RACE_FOTA_PARTITION_INFO_QUERY, RACE_FOTA_PING, RACE_FOTA_QUERY_STATE,
    RACE_FOTA_QUERY_TRANSMIT_INTERVAL, RACE_FOTA_START, RACE_FOTA_START_TRANSACTION,
    RACE_FOTA_STOP, RACE_FOTA_WRITE_STATE, RACE_HOSTAUDIO_MMI_SET_ENUM, RACE_LEA_SET_LINK_TYPE,
    RACE_READ_NVKEY, RACE_RELAY_GET_DST, RACE_RELAY_PASS_TO_DST, RACE_SDK_PRODUCT_PROBE,
    RACE_STORAGE_DUAL_PARTITION_ERASE, RACE_STORAGE_GET_4K_ERASED_STATUS,
    RACE_STORAGE_GET_PARTITION_SHA256, RACE_STORAGE_PAGE_PROGRAM, RACE_STORAGE_PARTITION_ERASE,
    SECTOR_SIZE, STATE_COMMIT_REBOOT_OK, STATE_SINGLE_ERASED, STATE_SINGLE_ERASING,
    STATE_SINGLE_PROGRAMMING, STATE_SINGLE_READY, STATE_TWS_ERASED, STATE_TWS_ERASING,
    STATE_TWS_PROGRAMMING, STATE_TWS_READY, airoha_crc8, align_4k, build_page_program_payload,
    collect_non_blank_pages, padded_flash_slice, parse_erased_bitmap, parse_fota_version_ind,
    verify_airoha_fota_image,
};
pub use race::{
    RACE_FOTA_START_BYTE, RACE_START_BYTE, RACE_TYPE_CMD_EXPECT_RESP, RACE_TYPE_CMD_NO_RESP,
    RACE_TYPE_IND, RACE_TYPE_RESP, RaceChannelMode, RaceFrame, TaggedRaceFrame, encode_race,
    encode_race_with_channel, take_race_frame, take_race_frame_any,
};
pub use single::{SingleFotaConfig, run_single_fota};
pub use transport::{
    BoxedByteStream, RaceLink, SppRaceLink, check_race_status, exchange_ind, exchange_resp,
    send_cmd, send_fota_cancel, wait_frame,
};
pub use tws::{ReconnectLinkFn, TwsRhoFotaConfig, run_tws_rho_fota};
