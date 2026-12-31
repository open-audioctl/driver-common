//! Neutral RACE frame link abstraction and RFCOMM/SPP stream implementation.

use std::time::{Duration, Instant};

use open_audioctl_transport::{BoxFuture, ByteStream, Clock, TransportError};

use crate::error::AirohaError;
use crate::image::RACE_FOTA_STOP;
use crate::race::{
    RACE_FOTA_START_BYTE, RACE_TYPE_CMD_EXPECT_RESP, RACE_TYPE_IND, RACE_TYPE_RESP,
    RaceChannelMode, TaggedRaceFrame, encode_race_with_channel, take_race_frame_any,
};

/// Neutral bidirectional Airoha RACE link.
///
/// Stream-oriented RFCOMM/SPP transports use [`SppRaceLink`]; vendor-specific transports
/// (such as USB HID RACE relays) implement this trait inside their own driver crate.
pub trait RaceLink: Send {
    /// Switch active FOTA channel framing (`Normal` -> `0x05`, `Fota` -> `0x15`).
    fn set_channel_mode(&mut self, mode: RaceChannelMode);

    /// Return the active channel start byte (`0x05` or `0x15`).
    fn channel_byte(&self) -> u8;

    /// Whether pipelined page programming may tolerate up to one window of missing tail ACKs
    /// and rely on the final `0x1C01` integrity check.
    ///
    /// Defaults to `false`; USB HID relays override this to `true`.
    fn prefers_tail_timeout_tolerance(&self) -> bool {
        false
    }

    /// Encode and send a raw RACE frame on `channel`.
    fn send_raw<'a>(
        &'a mut self,
        channel: u8,
        pkt_type: u8,
        race_id: u16,
        payload: &'a [u8],
    ) -> BoxFuture<'a, Result<(), AirohaError>>;

    /// Receive the next decoded RACE frame before `deadline`.
    fn read_next<'a>(
        &'a mut self,
        clock: &'a dyn Clock,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<TaggedRaceFrame, AirohaError>>;

    /// Discard any buffered unread inbound bytes or frames.
    fn drain_rx(&mut self);
}

impl<L: RaceLink + ?Sized> RaceLink for Box<L> {
    fn set_channel_mode(&mut self, mode: RaceChannelMode) {
        (**self).set_channel_mode(mode);
    }

    fn channel_byte(&self) -> u8 {
        (**self).channel_byte()
    }

    fn prefers_tail_timeout_tolerance(&self) -> bool {
        (**self).prefers_tail_timeout_tolerance()
    }

    fn send_raw<'a>(
        &'a mut self,
        channel: u8,
        pkt_type: u8,
        race_id: u16,
        payload: &'a [u8],
    ) -> BoxFuture<'a, Result<(), AirohaError>> {
        (**self).send_raw(channel, pkt_type, race_id, payload)
    }

    fn read_next<'a>(
        &'a mut self,
        clock: &'a dyn Clock,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<TaggedRaceFrame, AirohaError>> {
        (**self).read_next(clock, deadline)
    }

    fn drain_rx(&mut self) {
        (**self).drain_rx();
    }
}

/// Concrete [`ByteStream`] wrapper around a boxed [`ByteStream`] trait object.
///
/// Enables constructing [`SppRaceLink`] directly from streams returned by
/// [`open_audioctl_transport::RfcommConnector::connect`].
pub struct BoxedByteStream(pub Box<dyn ByteStream>);

impl From<Box<dyn ByteStream>> for BoxedByteStream {
    fn from(stream: Box<dyn ByteStream>) -> Self {
        Self(stream)
    }
}

impl ByteStream for BoxedByteStream {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        self.0.read(buf)
    }

    fn read_timeout<'a>(
        &'a mut self,
        buf: &'a mut [u8],
        timeout: Duration,
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        self.0.read_timeout(buf, timeout)
    }

    fn write_all<'a>(&'a mut self, data: &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>> {
        self.0.write_all(data)
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.0.flush()
    }
}

/// Streaming [`RaceLink`] layered over any [`ByteStream`] (e.g. Bluetooth Classic RFCOMM SPP).
pub struct SppRaceLink<S> {
    stream: S,
    rx_buf: Vec<u8>,
    mode: RaceChannelMode,
}

impl<S> SppRaceLink<S> {
    /// Wrap `stream` in an [`SppRaceLink`] starting in [`RaceChannelMode::Normal`].
    #[must_use]
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            rx_buf: Vec::with_capacity(2048),
            mode: RaceChannelMode::Normal,
        }
    }

    /// Borrow the underlying byte stream.
    #[must_use]
    pub const fn stream(&self) -> &S {
        &self.stream
    }

    /// Mutably borrow the underlying byte stream.
    #[must_use]
    pub const fn stream_mut(&mut self) -> &mut S {
        &mut self.stream
    }

    /// Consume this link and return the underlying byte stream.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.stream
    }
}

impl SppRaceLink<BoxedByteStream> {
    /// Construct an [`SppRaceLink`] from a boxed [`ByteStream`] trait object.
    #[must_use]
    pub fn from_boxed(stream: Box<dyn ByteStream>) -> Self {
        Self::new(BoxedByteStream(stream))
    }
}

impl<S: ByteStream> RaceLink for SppRaceLink<S> {
    fn set_channel_mode(&mut self, mode: RaceChannelMode) {
        self.mode = mode;
    }

    fn channel_byte(&self) -> u8 {
        self.mode.channel_byte()
    }

    fn send_raw<'a>(
        &'a mut self,
        channel: u8,
        pkt_type: u8,
        race_id: u16,
        payload: &'a [u8],
    ) -> BoxFuture<'a, Result<(), AirohaError>> {
        let bytes = encode_race_with_channel(channel, pkt_type, race_id, payload);
        Box::pin(async move {
            self.stream.write_all(&bytes).await?;
            self.stream.flush().await?;
            Ok(())
        })
    }

    fn read_next<'a>(
        &'a mut self,
        clock: &'a dyn Clock,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<TaggedRaceFrame, AirohaError>> {
        Box::pin(async move {
            let mut tmp = [0u8; 2048];
            loop {
                if let Some(tagged) = take_race_frame_any(&mut self.rx_buf) {
                    return Ok(tagged);
                }
                let now = clock.now();
                let Some(remaining) = deadline.checked_duration_since(now) else {
                    return Err(AirohaError::Timeout("race response timed out".to_owned()));
                };
                if remaining.is_zero() {
                    return Err(AirohaError::Timeout("race response timed out".to_owned()));
                }
                let n = self.stream.read_timeout(&mut tmp, remaining).await?;
                if n == 0 {
                    return Err(AirohaError::Transport("stream closed by device".to_owned()));
                }
                self.rx_buf.extend_from_slice(&tmp[..n]);
            }
        })
    }

    fn drain_rx(&mut self) {
        self.rx_buf.clear();
    }
}

/// Send a RACE command (`0x5A`) on `link`'s currently active channel byte (`0x05` or `0x15`).
///
/// # Errors
///
/// Returns [`AirohaError`] if transmitting the encoded frame fails.
pub async fn send_cmd<L: RaceLink + ?Sized>(
    link: &mut L,
    race_id: u16,
    payload: &[u8],
) -> Result<(), AirohaError> {
    let channel = link.channel_byte();
    link.send_raw(channel, RACE_TYPE_CMD_EXPECT_RESP, race_id, payload)
        .await
}

/// Wait for a frame matching `expected_type` and `expected_id`, automatically acknowledging
/// device-initiated `0x1C03` (`RACE_FOTA_STOP`) cancel commands.
///
/// # Errors
///
/// Returns [`AirohaError::Timeout`] if `timeout` elapses, [`AirohaError::Transport`] on link
/// closure or I/O failure, or [`AirohaError::Protocol`] if the device initiates a FOTA abort.
pub async fn wait_frame<L: RaceLink + ?Sized>(
    link: &mut L,
    clock: &dyn Clock,
    expected_type: u8,
    expected_id: u16,
    timeout: Duration,
) -> Result<Vec<u8>, AirohaError> {
    let deadline = clock.now() + timeout;
    loop {
        let tagged = link.read_next(clock, deadline).await?;
        // Device-initiated FOTA cancel (0x5A 0x1C03): ACK and abort immediately.
        if tagged.frame.pkt_type == RACE_TYPE_CMD_EXPECT_RESP
            && tagged.frame.race_id == RACE_FOTA_STOP
        {
            let ch = tagged.channel;
            // Best-effort ACK/IND back to the device before surfacing the abort.
            let _ = link
                .send_raw(ch, RACE_TYPE_RESP, RACE_FOTA_STOP, &[0x00])
                .await;
            let _ = link
                .send_raw(ch, RACE_TYPE_IND, RACE_FOTA_STOP, &tagged.frame.payload)
                .await;
            let reason = tagged.frame.payload.get(2).copied().unwrap_or(0xFF);
            return Err(AirohaError::Protocol(format!(
                "device aborted fota (reason 0x{reason:02x})"
            )));
        }
        if tagged.frame.pkt_type == expected_type && tagged.frame.race_id == expected_id {
            return Ok(tagged.frame.payload);
        }
    }
}

/// Send a RACE command on `channel` and await its `0x5B` response payload with status validation.
///
/// # Errors
///
/// Returns [`AirohaError`] on write/read failure, timeout, device abort, or non-zero status.
pub async fn exchange_resp<L: RaceLink + ?Sized>(
    link: &mut L,
    clock: &dyn Clock,
    channel: u8,
    race_id: u16,
    payload: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, AirohaError> {
    link.send_raw(channel, RACE_TYPE_CMD_EXPECT_RESP, race_id, payload)
        .await?;
    let resp = wait_frame(link, clock, RACE_TYPE_RESP, race_id, timeout).await?;
    check_race_status(&resp, race_id)?;
    Ok(resp)
}

/// Send a RACE command on `channel` expecting a `0x5B` ACK followed by a `0x5D` indication.
///
/// # Errors
///
/// Returns [`AirohaError`] on write/read failure, timeout, device abort, or non-zero status in
/// either the ACK or the indication.
pub async fn exchange_ind<L: RaceLink + ?Sized>(
    link: &mut L,
    clock: &dyn Clock,
    channel: u8,
    race_id: u16,
    payload: &[u8],
    resp_timeout: Duration,
    ind_timeout: Duration,
) -> Result<Vec<u8>, AirohaError> {
    link.send_raw(channel, RACE_TYPE_CMD_EXPECT_RESP, race_id, payload)
        .await?;
    let ack = wait_frame(link, clock, RACE_TYPE_RESP, race_id, resp_timeout).await?;
    check_race_status(&ack, race_id)?;
    let ind = wait_frame(link, clock, RACE_TYPE_IND, race_id, ind_timeout).await?;
    check_race_status(&ind, race_id)?;
    Ok(ind)
}

/// Send a best-effort `RACE_FOTA_STOP` (`0x1C03`) cancel command and reset channel mode to normal.
pub async fn send_fota_cancel<L: RaceLink + ?Sized>(
    link: &mut L,
    clock: &dyn Clock,
    payload: &[u8],
) {
    // Best-effort cancel: ignore transport or timeout errors during cleanup.
    let _ = link
        .send_raw(
            RACE_FOTA_START_BYTE,
            RACE_TYPE_CMD_EXPECT_RESP,
            RACE_FOTA_STOP,
            payload,
        )
        .await;
    let _ = wait_frame(
        link,
        clock,
        RACE_TYPE_RESP,
        RACE_FOTA_STOP,
        Duration::from_secs(2),
    )
    .await;
    link.set_channel_mode(RaceChannelMode::Normal);
}

/// Validate the leading status byte of a RACE response or indication (`status & 0x7F == 0`).
///
/// # Errors
///
/// Returns [`AirohaError::Protocol`] if `payload` is empty or the status bits are non-zero.
pub fn check_race_status(payload: &[u8], race_id: u16) -> Result<(), AirohaError> {
    let Some(&status) = payload.first() else {
        return Err(AirohaError::Protocol(format!(
            "race 0x{race_id:04x} returned empty response"
        )));
    };
    if (status & 0x7F) != 0 {
        return Err(AirohaError::Protocol(format!(
            "race 0x{race_id:04x} returned status 0x{status:02x}"
        )));
    }
    Ok(())
}
