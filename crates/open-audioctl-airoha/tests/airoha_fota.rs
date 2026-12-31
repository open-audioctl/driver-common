//! Integration tests for Airoha RACE framing, image verification, and FOTA state machines.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use open_audioctl_airoha::{
    AirohaError, FotaMode, FotaPhase, FotaProgressUpdate, FotaSide, HEADER_SIZE, PRE_POLL_WINDOW,
    RACE_BLUETOOTH_IS_AGENT_RIGHT, RACE_BLUETOOTH_ROLE_SWITCH, RACE_BLUETOOTH_TWS_GET_BATTERY,
    RACE_FOTA_COMMIT, RACE_FOTA_DUAL_COMMIT, RACE_FOTA_DUAL_PARTITION_INFO,
    RACE_FOTA_DUAL_QUERY_STATE, RACE_FOTA_DUAL_START_TRANSACTION, RACE_FOTA_DUAL_WRITE_STATE,
    RACE_FOTA_GET_VERSION, RACE_FOTA_INTEGRITY_CHECK, RACE_FOTA_PARTITION_INFO_QUERY,
    RACE_FOTA_QUERY_STATE, RACE_FOTA_QUERY_TRANSMIT_INTERVAL, RACE_FOTA_START,
    RACE_FOTA_START_BYTE, RACE_FOTA_START_TRANSACTION, RACE_FOTA_STOP, RACE_FOTA_WRITE_STATE,
    RACE_HOSTAUDIO_MMI_SET_ENUM, RACE_START_BYTE, RACE_STORAGE_DUAL_PARTITION_ERASE,
    RACE_STORAGE_GET_4K_ERASED_STATUS, RACE_STORAGE_GET_PARTITION_SHA256,
    RACE_STORAGE_PAGE_PROGRAM, RACE_STORAGE_PARTITION_ERASE, RACE_TYPE_CMD_EXPECT_RESP,
    RACE_TYPE_IND, RACE_TYPE_RESP, RaceChannelMode, RaceLink, ReconnectLinkFn,
    STATE_COMMIT_REBOOT_OK, STATE_SINGLE_READY, STATE_TWS_ERASED, STATE_TWS_READY,
    SingleFotaConfig, SppRaceLink, TaggedRaceFrame, TwsRhoFotaConfig, airoha_crc8,
    collect_non_blank_pages, encode_race, encode_race_with_channel, parse_erased_bitmap,
    run_single_fota, run_tws_rho_fota, should_tolerate_tail_timeout, take_race_frame,
    take_race_frame_any, verify_airoha_fota_image,
};
use open_audioctl_transport::mock::{MockByteStream, MockClock};
use open_audioctl_transport::{BoxFuture, Clock, TransportError};
use sha2::{Digest, Sha256};

struct RecordingRaceLink {
    inner: SppRaceLink<MockByteStream>,
    sent_race_ids: Arc<Mutex<Vec<u16>>>,
}

impl RecordingRaceLink {
    fn new(stream: MockByteStream) -> (Self, Arc<Mutex<Vec<u16>>>) {
        let sent_race_ids = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                inner: SppRaceLink::new(stream),
                sent_race_ids: Arc::clone(&sent_race_ids),
            },
            sent_race_ids,
        )
    }
}

impl RaceLink for RecordingRaceLink {
    fn channel_byte(&self) -> u8 {
        self.inner.channel_byte()
    }

    fn set_channel_mode(&mut self, mode: RaceChannelMode) {
        self.inner.set_channel_mode(mode);
    }

    fn send_raw<'a>(
        &'a mut self,
        channel: u8,
        pkt_type: u8,
        race_id: u16,
        payload: &'a [u8],
    ) -> BoxFuture<'a, Result<(), AirohaError>> {
        if let Ok(mut guard) = self.sent_race_ids.lock() {
            guard.push(race_id);
        }
        self.inner.send_raw(channel, pkt_type, race_id, payload)
    }

    fn read_next<'a>(
        &'a mut self,
        clock: &'a dyn Clock,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<TaggedRaceFrame, AirohaError>> {
        self.inner.read_next(clock, deadline)
    }

    fn drain_rx(&mut self) {
        self.inner.drain_rx();
    }

    fn prefers_tail_timeout_tolerance(&self) -> bool {
        self.inner.prefers_tail_timeout_tolerance()
    }
}

fn decode_written_frames(chunks: &[Vec<u8>]) -> Vec<TaggedRaceFrame> {
    let mut buf = Vec::new();
    for chunk in chunks {
        buf.extend_from_slice(chunk);
    }
    let mut frames = Vec::new();
    while let Some(tagged) = take_race_frame_any(&mut buf) {
        frames.push(tagged);
    }
    frames
}

fn default_single_cfg() -> SingleFotaConfig {
    SingleFotaConfig {
        fota_mode: FotaMode::Active,
        pages_per_packet: 2,
        window_size: 4,
        pacing_ms: 0,
        resumable: true,
        run_sdk_probe: false,
        commit_expects_cmd_type: true,
        commit_payload: vec![0x00],
        cancel_payload: vec![0x07, 0x01, 0x00],
        min_battery_pct: None,
    }
}

fn push_frame(s: &mut MockByteStream, ch: u8, pkt_type: u8, id: u16, payload: &[u8]) {
    s.push_inbound(encode_race_with_channel(ch, pkt_type, id, payload));
}

fn push_resp_ind(s: &mut MockByteStream, ch: u8, id: u16, resp: &[u8], ind: &[u8]) {
    push_frame(s, ch, RACE_TYPE_RESP, id, resp);
    push_frame(s, ch, RACE_TYPE_IND, id, ind);
}

fn dual_state_payload(agent: u16, partner: u16) -> [u8; 5] {
    let [a0, a1] = agent.to_le_bytes();
    let [p0, p1] = partner.to_le_bytes();
    [0, a0, a1, p0, p1]
}

fn dual_partition_payload() -> Vec<u8> {
    let mut p = vec![0, 0, 0];
    p.extend_from_slice(&0x0010_0000u32.to_le_bytes());
    p.extend_from_slice(&0x0020_0000u32.to_le_bytes());
    p.push(0);
    p.extend_from_slice(&0x0010_0000u32.to_le_bytes());
    p.extend_from_slice(&0x0020_0000u32.to_le_bytes());
    p
}

#[expect(
    clippy::too_many_lines,
    reason = "scripted RACE wire sequence for single FOTA pre-commit fixture"
)]
fn queue_single_fota_pre_commit(s: &mut MockByteStream) {
    let [s0, s1] = STATE_COMMIT_REBOOT_OK.to_le_bytes();
    let [r0, r1] = STATE_SINGLE_READY.to_le_bytes();
    let mut part = vec![0, 0, 0];
    part.extend_from_slice(&0x0010_0000u32.to_le_bytes());
    part.extend_from_slice(&0x0020_0000u32.to_le_bytes());

    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 0, 5, b'1', b'.', b'0', b'.', b'0'],
    );
    push_frame(
        s,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_QUERY_STATE,
        &[0, s0, s1],
    );
    push_frame(
        s,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_PARTITION_INFO_QUERY,
        &part,
    );
    push_resp_ind(s, RACE_FOTA_START_BYTE, RACE_FOTA_START, &[0], &[0]);
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_QUERY_TRANSMIT_INTERVAL,
        &[0],
        &[0, 1, 0, 0, 0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_4K_ERASED_STATUS,
        &[0],
        &[0u8; 14],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_PARTITION_SHA256,
        &[0],
        &[0u8; 43],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_START_TRANSACTION,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_PARTITION_ERASE,
        &[0],
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_STORAGE_PAGE_PROGRAM,
        &[0, 0, 2],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0],
        &[0, 1, 0, 0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_QUERY_STATE,
        &[0, r0, r1],
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "scripted RACE wire sequence for Dual-TWS pass 1 and RHO fixture"
)]
fn queue_tws_pass1_and_rho(s: &mut MockByteStream, dpart: &[u8]) {
    push_frame(
        s,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[0, 1],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 0, 85],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 1, 85],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 0, 3, b'1', b'.', b'0'],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 1, 3, b'1', b'.', b'0'],
    );
    let init_st = dual_state_payload(STATE_COMMIT_REBOOT_OK, STATE_COMMIT_REBOOT_OK);
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[0],
        &init_st,
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_DUAL_PARTITION_INFO,
        &[0],
        dpart,
    );
    push_resp_ind(s, RACE_FOTA_START_BYTE, RACE_FOTA_START, &[0], &[0]);
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_QUERY_TRANSMIT_INTERVAL,
        &[0],
        &[0, 1, 0, 0, 0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_4K_ERASED_STATUS,
        &[0],
        &[0u8; 14],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_4K_ERASED_STATUS,
        &[0],
        &[0u8; 14],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_PARTITION_SHA256,
        &[0],
        &[0u8; 43],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_PARTITION_SHA256,
        &[0],
        &[0u8; 43],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_START_TRANSACTION,
        &[0],
        &[0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_WRITE_STATE,
        &[0],
        &[0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_DUAL_PARTITION_ERASE,
        &[0],
        &[0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_WRITE_STATE,
        &[0],
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_STORAGE_PAGE_PROGRAM,
        &[0, 0, 1],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0],
        &[0, 1, 0, 0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    let after_p1 = dual_state_payload(STATE_TWS_READY, STATE_TWS_ERASED);
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[0],
        &after_p1,
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_BLUETOOTH_ROLE_SWITCH,
        &[0],
        &[0],
    );
    push_frame(
        s,
        RACE_START_BYTE,
        RACE_TYPE_IND,
        RACE_HOSTAUDIO_MMI_SET_ENUM,
        &[0x14, 0x00, 0x00],
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "scripted RACE wire sequence for Dual-TWS pass 2 and commit fixture"
)]
fn queue_tws_pass2_and_commit(s: &mut MockByteStream, dpart: &[u8], image: &[u8]) {
    let mut erased_one = [0u8; 14];
    erased_one[13] = 0x80;
    let partner_digest: [u8; 32] = Sha256::digest(image).into();
    let mut sha_match = [0u8; 43];
    sha_match[11..43].copy_from_slice(&partner_digest);

    push_frame(
        s,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[0, 0],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 0, 3, b'1', b'.', b'0'],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 1, 3, b'1', b'.', b'0'],
    );
    let p2_st = dual_state_payload(STATE_TWS_ERASED, STATE_TWS_READY);
    push_resp_ind(s, RACE_START_BYTE, RACE_FOTA_DUAL_QUERY_STATE, &[0], &p2_st);
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_FOTA_DUAL_PARTITION_INFO,
        &[0],
        dpart,
    );
    push_resp_ind(s, RACE_FOTA_START_BYTE, RACE_FOTA_START, &[0], &[0]);
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_QUERY_TRANSMIT_INTERVAL,
        &[0],
        &[0, 1, 0, 0, 0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_4K_ERASED_STATUS,
        &[0],
        &erased_one,
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_4K_ERASED_STATUS,
        &[0],
        &[0u8; 14],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_STORAGE_GET_PARTITION_SHA256,
        &[0],
        &sha_match,
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_START_TRANSACTION,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_STORAGE_PAGE_PROGRAM,
        &[0, 0, 1],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0],
        &[0, 1, 0, 0],
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_WRITE_STATE,
        &[0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_INTEGRITY_CHECK,
        &[0],
        &[0, 1, 0, 0],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_WRITE_STATE,
        &[0],
        &[0],
    );
    let both_ready = dual_state_payload(STATE_TWS_READY, STATE_TWS_READY);
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[0],
        &both_ready,
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 0, 80],
    );
    push_resp_ind(
        s,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 1, 80],
    );
    push_resp_ind(
        s,
        RACE_FOTA_START_BYTE,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[0],
        &both_ready,
    );
    push_frame(
        s,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_DUAL_COMMIT,
        &[0],
    );
}

#[test]
fn encodes_and_decodes_split_and_coalesced_race_frames() {
    let f1 = encode_race(RACE_TYPE_RESP, 0x000A, &[0x00, 0x01, 0x64, 0x64]);
    let f2 = encode_race(RACE_TYPE_IND, 0x0CD6, &[0x00, 0x01, 0x5A]);
    let f3 = encode_race_with_channel(RACE_FOTA_START_BYTE, RACE_TYPE_RESP, 0x1C08, &[0x00]);
    let mut buf = vec![0xFF, 0x00]; // noise before sync
    buf.extend_from_slice(&f1[..4]);
    assert!(take_race_frame(&mut buf).is_none());
    buf.extend_from_slice(&f1[4..]);
    buf.extend_from_slice(&f2);
    buf.extend_from_slice(&f3);

    let d1 = take_race_frame(&mut buf).expect("frame 1");
    assert_eq!(d1.pkt_type, RACE_TYPE_RESP);
    assert_eq!(d1.race_id, 0x000A);
    assert_eq!(d1.payload, [0x00, 0x01, 0x64, 0x64]);

    let d2 = take_race_frame(&mut buf).expect("frame 2");
    assert_eq!(d2.pkt_type, RACE_TYPE_IND);
    assert_eq!(d2.race_id, 0x0CD6);
    assert_eq!(d2.payload, [0x00, 0x01, 0x5A]);

    let d3 = take_race_frame_any(&mut buf).expect("frame 3");
    assert_eq!(d3.channel, RACE_FOTA_START_BYTE);
    assert_eq!(d3.frame.pkt_type, RACE_TYPE_RESP);
    assert_eq!(d3.frame.race_id, 0x1C08);
    assert_eq!(d3.frame.payload, [0x00]);
    assert_eq!(buf, Vec::<u8>::new());
}

#[test]
fn airoha_crc8_matches_java_crc8_table_and_bit_reversal() {
    assert_eq!(airoha_crc8(&[0x01]), 0x31u8.reverse_bits());
    assert_eq!(airoha_crc8(&[0x00]), 0x00);
    assert_eq!(airoha_crc8(&[0x01, 0x02]), 0x96u8.reverse_bits());
}

#[test]
fn verifies_synthetic_airoha_fota_image_and_tlvs() {
    let mut img = vec![0xFFu8; 0x1100];
    img[0x100..0x104].copy_from_slice(&[0x13, 0x00, 0x08, 0x00]);
    img[0x104..0x10C].copy_from_slice(b"SW1.040\0");
    let itype = b"earbuds_ref_design";
    img[0x10C..0x110].copy_from_slice(&[0x21, 0x00, 18, 0x00]);
    img[0x110..0x110 + 18].copy_from_slice(itype);
    img[0x122..0x126].copy_from_slice(&[0xFF, 0xFF, 0x00, 0x00]);

    let digest: [u8; 32] = Sha256::digest(&img[HEADER_SIZE..]).into();
    img[0..32].copy_from_slice(&digest);

    let info = verify_airoha_fota_image(&img).expect("valid image");
    assert_eq!(info.file_size, img.len());
    assert_eq!(info.sha256_header, digest);
    assert_eq!(info.sdk_version.as_deref(), Some("SW1.040"));
    assert_eq!(info.image_type.as_deref(), Some("earbuds_ref_design"));

    img[0x1000] ^= 0x01;
    let err = verify_airoha_fota_image(&img).expect_err("corrupted image must fail");
    assert!(matches!(err, AirohaError::Verification(_)));
}

#[test]
fn skips_all_ff_pages_and_parses_msb_first_bitmap() {
    let mut bin = vec![0xFFu8; 512];
    bin[0] = 0xAA;
    let pages = collect_non_blank_pages(&bin, 0x1000, None);
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].0, 0x1000);
    assert_eq!(pages[0].1[0], 0xAA);

    let bm = parse_erased_bitmap(&[0b1010_0000], 4);
    assert_eq!(bm, vec![true, false, true, false]);
}

#[test]
fn tail_timeout_tolerance_matches_dll_window_boundary() {
    assert!(should_tolerate_tail_timeout(100, 96, 100, PRE_POLL_WINDOW));
    assert!(should_tolerate_tail_timeout(100, 99, 100, PRE_POLL_WINDOW));
    assert!(!should_tolerate_tail_timeout(100, 95, 100, PRE_POLL_WINDOW));
    assert!(!should_tolerate_tail_timeout(99, 96, 100, PRE_POLL_WINDOW));
}

#[tokio::test]
async fn single_fota_completes_erase_program_integrity_and_commit() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    image[256..512].fill(0xA5);

    let mut stream = MockByteStream::default();
    queue_single_fota_pre_commit(&mut stream);
    push_frame(
        &mut stream,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_COMMIT,
        &[0],
    );

    let mut link = SppRaceLink::new(stream);
    let clock = MockClock::new();
    let cfg = default_single_cfg();
    let cancel = AtomicBool::new(false);
    let mut phases = Vec::new();
    let mut on_progress = |upd: FotaProgressUpdate| {
        assert_eq!(upd.side, FotaSide::Single);
        phases.push(upd.phase);
    };

    run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
        .await
        .expect("single fota succeeds");

    let sent = decode_written_frames(link.stream().written());
    assert!(
        sent.iter().any(|t| t.channel == RACE_FOTA_START_BYTE
            && t.frame.race_id == RACE_STORAGE_PARTITION_ERASE)
    );
    let page_cmd = sent
        .iter()
        .find(|t| t.frame.race_id == RACE_STORAGE_PAGE_PROGRAM)
        .expect("page program sent");
    assert_eq!(page_cmd.channel, RACE_FOTA_START_BYTE);
    assert_eq!(page_cmd.frame.payload[1], 2);
    assert!(
        sent.iter()
            .any(|t| t.frame.race_id == RACE_FOTA_INTEGRITY_CHECK)
    );
    assert!(sent.iter().any(|t| t.frame.race_id == RACE_FOTA_COMMIT));

    for expected in [
        FotaPhase::Preparing,
        FotaPhase::Erasing,
        FotaPhase::Transferring,
        FotaPhase::VerifyingDevice,
        FotaPhase::Committing,
        FotaPhase::Rebooting,
    ] {
        assert!(phases.contains(&expected));
    }
}

#[tokio::test]
async fn single_fota_cancellation_before_commit_sends_stop_and_skips_commit() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    image[256..512].fill(0xA5);

    let mut stream = MockByteStream::default();
    queue_single_fota_pre_commit(&mut stream);
    push_frame(
        &mut stream,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_STOP,
        &[0],
    );

    let mut link = SppRaceLink::new(stream);
    let clock = MockClock::new();
    let cfg = default_single_cfg();
    let cancel = AtomicBool::new(false);
    let mut on_progress = |upd: FotaProgressUpdate| {
        if upd.phase == FotaPhase::VerifyingDevice {
            cancel.store(true, Ordering::Release);
        }
    };

    let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
        .await
        .expect_err("cancelled before commit");
    assert!(matches!(err, AirohaError::Cancelled(_)));
    assert_eq!(link.channel_byte(), RACE_START_BYTE);

    let sent = decode_written_frames(link.stream().written());
    assert!(!sent.iter().any(|t| t.frame.race_id == RACE_FOTA_COMMIT));
    let stop = sent
        .iter()
        .find(|t| t.frame.race_id == RACE_FOTA_STOP)
        .expect("cancel frame sent");
    assert_eq!(stop.channel, RACE_FOTA_START_BYTE);
    assert_eq!(stop.frame.payload, cfg.cancel_payload);
}

#[tokio::test]
async fn single_fota_commit_failure_returns_protocol_error_and_sends_stop() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    image[256..512].fill(0xA5);

    let mut stream = MockByteStream::default();
    queue_single_fota_pre_commit(&mut stream);
    push_frame(
        &mut stream,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_CMD_EXPECT_RESP,
        RACE_FOTA_COMMIT,
        &[0x05],
    );
    push_frame(
        &mut stream,
        RACE_FOTA_START_BYTE,
        RACE_TYPE_RESP,
        RACE_FOTA_STOP,
        &[0],
    );

    let mut link = SppRaceLink::new(stream);
    let clock = MockClock::new();
    let cfg = default_single_cfg();
    let cancel = AtomicBool::new(false);
    let mut saw_rebooting = false;
    let mut on_progress = |upd: FotaProgressUpdate| {
        if upd.phase == FotaPhase::Rebooting {
            saw_rebooting = true;
        }
    };

    let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
        .await
        .expect_err("commit failure must propagate");
    assert!(matches!(err, AirohaError::Protocol(_)));
    assert!(!saw_rebooting);

    let sent = decode_written_frames(link.stream().written());
    assert!(sent.iter().any(|t| t.frame.race_id == RACE_FOTA_COMMIT));
    assert!(sent.iter().any(|t| t.frame.race_id == RACE_FOTA_STOP));
}

#[tokio::test]
async fn tws_rho_fota_completes_two_passes_rho_and_dual_commit() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    let dpart = dual_partition_payload();

    let mut stream = MockByteStream::default();
    queue_tws_pass1_and_rho(&mut stream, &dpart);
    queue_tws_pass2_and_commit(&mut stream, &dpart, &image);

    let link: Box<dyn RaceLink> = Box::new(SppRaceLink::new(stream));
    let clock = MockClock::new();
    let cfg = TwsRhoFotaConfig {
        min_transfer_battery_pct: 70,
        min_commit_battery_pct: 40,
        pages_per_packet: 2,
    };
    let reconnect: ReconnectLinkFn = Box::new(|| {
        Box::pin(async {
            Err(AirohaError::Transport(
                "unexpected reconnect in non-disconnect test".to_owned(),
            ))
        })
    });
    let cancel = AtomicBool::new(false);
    let mut seen_sides = Vec::new();
    let mut seen_phases = Vec::new();
    let mut on_progress = |upd: FotaProgressUpdate| {
        seen_sides.push(upd.side);
        seen_phases.push(upd.phase);
    };

    run_tws_rho_fota(
        link,
        &clock,
        &image,
        &cfg,
        reconnect,
        &cancel,
        &mut on_progress,
    )
    .await
    .expect("dual tws rho fota succeeds");

    assert!(seen_sides.contains(&FotaSide::Right));
    assert!(seen_sides.contains(&FotaSide::Left));
    assert!(seen_phases.contains(&FotaPhase::RoleSwitching));
    assert!(seen_phases.contains(&FotaPhase::Committing));
    assert!(seen_phases.contains(&FotaPhase::Rebooting));
}

#[tokio::test]
async fn tws_rho_fota_refuses_commit_when_partner_never_reaches_ready() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);

    let mut stream = MockByteStream::default();
    let unready = dual_state_payload(STATE_TWS_READY, STATE_TWS_ERASED);
    for pass in 0u8..3 {
        push_frame(
            &mut stream,
            RACE_START_BYTE,
            RACE_TYPE_RESP,
            RACE_BLUETOOTH_IS_AGENT_RIGHT,
            &[0, 1],
        );
        if pass == 0 {
            push_resp_ind(
                &mut stream,
                RACE_START_BYTE,
                RACE_BLUETOOTH_TWS_GET_BATTERY,
                &[0],
                &[0, 0, 85],
            );
            push_resp_ind(
                &mut stream,
                RACE_START_BYTE,
                RACE_BLUETOOTH_TWS_GET_BATTERY,
                &[0],
                &[0, 1, 85],
            );
        }
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_FOTA_GET_VERSION,
            &[0],
            &[0, 0, 3, b'1', b'.', b'0'],
        );
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_FOTA_GET_VERSION,
            &[0],
            &[0, 1, 3, b'1', b'.', b'0'],
        );
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_FOTA_DUAL_QUERY_STATE,
            &[0],
            &unready,
        );
        push_resp_ind(
            &mut stream,
            RACE_FOTA_START_BYTE,
            RACE_BLUETOOTH_ROLE_SWITCH,
            &[0],
            &[0],
        );
        push_frame(
            &mut stream,
            RACE_START_BYTE,
            RACE_TYPE_IND,
            RACE_HOSTAUDIO_MMI_SET_ENUM,
            &[0x14, 0x00, 0x00],
        );
    }

    let (rec_link, sent_ids) = RecordingRaceLink::new(stream);
    let clock = MockClock::new();
    let cfg = TwsRhoFotaConfig {
        min_transfer_battery_pct: 70,
        min_commit_battery_pct: 40,
        pages_per_packet: 2,
    };
    let reconnect: ReconnectLinkFn = Box::new(|| {
        Box::pin(async { Err(AirohaError::Transport("unexpected reconnect".to_owned())) })
    });
    let cancel = AtomicBool::new(false);
    let mut on_progress = |_upd: FotaProgressUpdate| {};

    let err = run_tws_rho_fota(
        Box::new(rec_link),
        &clock,
        &image,
        &cfg,
        reconnect,
        &cancel,
        &mut on_progress,
    )
    .await
    .expect_err("exhausted 3 passes with unready partner must not commit");
    assert!(matches!(err, AirohaError::Verification(_)));
    let sent = sent_ids.lock().expect("lock sent_ids");
    assert!(!sent.contains(&RACE_FOTA_DUAL_COMMIT));
}

#[tokio::test]
async fn tws_rho_fota_fails_closed_on_battery_timeout_before_commit() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    let dpart = dual_partition_payload();

    let mut stream = MockByteStream::default();
    queue_tws_pass1_and_rho(&mut stream, &dpart);

    // Pass 2 reports both sides ready, then injects a timeout on pre-commit battery check.
    push_frame(
        &mut stream,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[0, 0],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 0, 3, b'1', b'.', b'0'],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 1, 3, b'1', b'.', b'0'],
    );
    let both_ready = dual_state_payload(STATE_TWS_READY, STATE_TWS_READY);
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_FOTA_DUAL_QUERY_STATE,
        &[0],
        &both_ready,
    );
    // Pre-commit battery query times out.
    stream.push_error(TransportError::Timeout("battery read timed out".to_owned()));

    let (rec_link, sent_ids) = RecordingRaceLink::new(stream);
    let clock = MockClock::new();
    let cfg = TwsRhoFotaConfig {
        min_transfer_battery_pct: 70,
        min_commit_battery_pct: 40,
        pages_per_packet: 2,
    };
    let reconnect: ReconnectLinkFn = Box::new(|| {
        Box::pin(async { Err(AirohaError::Transport("unexpected reconnect".to_owned())) })
    });
    let cancel = AtomicBool::new(false);
    let mut on_progress = |_upd: FotaProgressUpdate| {};

    let err = run_tws_rho_fota(
        Box::new(rec_link),
        &clock,
        &image,
        &cfg,
        reconnect,
        &cancel,
        &mut on_progress,
    )
    .await
    .expect_err("battery timeout before commit must fail closed");
    assert!(matches!(err, AirohaError::Timeout(_)));
    let sent = sent_ids.lock().expect("lock sent_ids");
    assert!(!sent.contains(&RACE_FOTA_DUAL_COMMIT));
}

#[tokio::test]
async fn single_fota_battery_check_enforces_70_vs_69_and_fails_closed() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    image[256..512].fill(0xA5);

    let mut cfg = default_single_cfg();
    cfg.min_battery_pct = Some(70);
    let cancel = AtomicBool::new(false);

    // 69% fails precondition.
    {
        let mut stream = MockByteStream::default();
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_BLUETOOTH_TWS_GET_BATTERY,
            &[0],
            &[0, 0, 69],
        );
        let mut link = SppRaceLink::new(stream);
        let clock = MockClock::new();
        let mut on_progress = |_upd: FotaProgressUpdate| {};
        let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
            .await
            .expect_err("69% must fail 70% threshold");
        assert!(matches!(err, AirohaError::Precondition(_)));
    }

    // Truncated indication (< 3 bytes) fails closed.
    {
        let mut stream = MockByteStream::default();
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_BLUETOOTH_TWS_GET_BATTERY,
            &[0],
            &[0, 0],
        );
        let mut link = SppRaceLink::new(stream);
        let clock = MockClock::new();
        let mut on_progress = |_upd: FotaProgressUpdate| {};
        let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
            .await
            .expect_err("truncated battery indication must fail closed");
        assert!(matches!(err, AirohaError::Precondition(_)));
    }

    // Out-of-range percentage (> 100) fails closed.
    {
        let mut stream = MockByteStream::default();
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_BLUETOOTH_TWS_GET_BATTERY,
            &[0],
            &[0, 0, 101],
        );
        let mut link = SppRaceLink::new(stream);
        let clock = MockClock::new();
        let mut on_progress = |_upd: FotaProgressUpdate| {};
        let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
            .await
            .expect_err("battery > 100 must fail closed");
        assert!(matches!(err, AirohaError::Precondition(_)));
    }

    // Timeout propagates instead of being swallowed.
    {
        let mut stream = MockByteStream::default();
        stream.push_error(TransportError::Timeout("battery timeout".to_owned()));
        let mut link = SppRaceLink::new(stream);
        let clock = MockClock::new();
        let mut on_progress = |_upd: FotaProgressUpdate| {};
        let err = run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
            .await
            .expect_err("battery timeout must propagate");
        assert!(matches!(err, AirohaError::Timeout(_)));
    }

    // Exactly 70% meets a 70% minimum and completes FOTA.
    {
        let mut stream = MockByteStream::default();
        push_resp_ind(
            &mut stream,
            RACE_START_BYTE,
            RACE_BLUETOOTH_TWS_GET_BATTERY,
            &[0],
            &[0, 0, 70],
        );
        queue_single_fota_pre_commit(&mut stream);
        push_frame(
            &mut stream,
            RACE_FOTA_START_BYTE,
            RACE_TYPE_CMD_EXPECT_RESP,
            RACE_FOTA_COMMIT,
            &[0],
        );
        let mut link = SppRaceLink::new(stream);
        let clock = MockClock::new();
        let mut on_progress = |_upd: FotaProgressUpdate| {};
        run_single_fota(&mut link, &clock, &image, &cfg, &cancel, &mut on_progress)
            .await
            .expect("70% must satisfy 70% minimum threshold");
    }
}

#[tokio::test]
async fn tws_rho_fota_battery_check_rejects_69() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    let cfg = TwsRhoFotaConfig {
        min_transfer_battery_pct: 70,
        min_commit_battery_pct: 40,
        pages_per_packet: 2,
    };
    let cancel = AtomicBool::new(false);

    let mut stream = MockByteStream::default();
    push_frame(
        &mut stream,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[0, 1],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 0, 70],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 1, 69],
    );
    let reconnect: ReconnectLinkFn = Box::new(|| {
        Box::pin(async { Err(AirohaError::Transport("unexpected reconnect".to_owned())) })
    });
    let mut on_progress = |_upd: FotaProgressUpdate| {};
    let err = run_tws_rho_fota(
        Box::new(SppRaceLink::new(stream)),
        &MockClock::new(),
        &image,
        &cfg,
        reconnect,
        &cancel,
        &mut on_progress,
    )
    .await
    .expect_err("69% partner must fail 70% threshold");
    assert!(matches!(err, AirohaError::Precondition(_)));
}

#[tokio::test]
async fn tws_rho_fota_battery_check_accepts_70() {
    let mut image = vec![0xFFu8; 4096];
    image[0..32].fill(0x5A);
    let cfg = TwsRhoFotaConfig {
        min_transfer_battery_pct: 70,
        min_commit_battery_pct: 40,
        pages_per_packet: 2,
    };
    let cancel = AtomicBool::new(false);

    let mut stream = MockByteStream::default();
    push_frame(
        &mut stream,
        RACE_START_BYTE,
        RACE_TYPE_RESP,
        RACE_BLUETOOTH_IS_AGENT_RIGHT,
        &[0, 1],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 0, 70],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_BLUETOOTH_TWS_GET_BATTERY,
        &[0],
        &[0, 1, 70],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 0, 3, b'1', b'.', b'0'],
    );
    push_resp_ind(
        &mut stream,
        RACE_START_BYTE,
        RACE_FOTA_GET_VERSION,
        &[0],
        &[0, 1, 3, b'1', b'.', b'0'],
    );
    let (rec_link, sent_ids) = RecordingRaceLink::new(stream);
    let reconnect: ReconnectLinkFn = Box::new(|| {
        Box::pin(async { Err(AirohaError::Transport("unexpected reconnect".to_owned())) })
    });
    let mut on_progress = |_upd: FotaProgressUpdate| {};
    let err = run_tws_rho_fota(
        Box::new(rec_link),
        &MockClock::new(),
        &image,
        &cfg,
        reconnect,
        &cancel,
        &mut on_progress,
    )
    .await
    .expect_err("stream ends at dual state query");
    assert!(!matches!(err, AirohaError::Precondition(_)));
    let sent = sent_ids.lock().expect("lock sent_ids");
    assert!(sent.contains(&RACE_FOTA_DUAL_QUERY_STATE));
}
