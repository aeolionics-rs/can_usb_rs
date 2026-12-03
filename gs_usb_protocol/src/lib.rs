// SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The `gs_usb` protocol: Geschwister Schneider's USB to CAN protocol, spoken
//! by candleLight firmware and by Linux's in-kernel `gs_usb` driver.
//!
//! A device has one vendor-specific interface with a bulk IN and a bulk OUT
//! endpoint, which carry [`HostFrame`]s, and answers vendor [`Request`]s to
//! that interface on the control endpoint, `wValue` naming the channel. All
//! values are little-endian (the byte order request of the original
//! firmware is accepted and ignored, as candleLight does).
//!
//! This crate is the wire format only, for both sides: it encodes and decodes
//! the structures, both ways, and has no dependencies.

#![no_std]

#[cfg(test)]
extern crate std;

/// candleLight's USB vendor ID, which Linux's `gs_usb` binds to.
pub const VENDOR_ID: u16 = 0x1D50;
/// candleLight's USB product ID.
pub const PRODUCT_ID: u16 = 0x606F;

/// The vendor requests, in a SETUP packet's `bRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u8)]
pub enum Request {
    /// OUT, a `u32`: the host's byte order (`0x0000_BEEF`), ignored.
    HostFormat,
    /// OUT, a [`DeviceBittiming`]: the nominal bit timing.
    Bittiming,
    /// OUT, a [`DeviceMode`]: start or reset a channel.
    Mode,
    /// Bus error reporting; unused.
    Berr,
    /// IN, a [`BtConst`]: the features and timing limits.
    BtConst,
    /// IN, a [`DeviceConfig`]: the channel count and versions.
    DeviceConfig,
    /// IN, a `u32`: the device's microsecond timer.
    Timestamp,
    /// OUT, a `u32`: blink to be identified, or stop.
    Identify,
    /// IN, a `u32`: a user-set identifier.
    GetUserId,
    /// OUT, a `u32`: set the user identifier.
    SetUserId,
    /// OUT, a [`DeviceBittiming`]: the CAN FD data bit timing.
    DataBittiming,
    /// IN, a [`BtConstExt`]: the features and timing limits including CAN
    /// FD's data phase.
    BtConstExt,
    /// OUT, a `u32`: switch the termination resistor.
    SetTermination,
    /// IN, a `u32`: whether the termination resistor is on.
    GetTermination,
    /// IN, a [`DeviceState`]: the bus state and error counters.
    GetState,
    /// OUT, an [`AbortRequest`]: a frame to withdraw if its transmission
    /// hasn't started, by its `echo_id` and how many frames the host sent
    /// with that `echo_id` before it. An extension of ferrocan's, part of
    /// [`feature::TX_CONFIRMATION`]: a device offering that accepts it, and
    /// the frame's echo then says what happened (sent, or
    /// [`frame_flag::TX_FAILED`] with [`tx_failed::ABORTED`]); one that
    /// can't withdraw frames lets it run its course. The frame may not have
    /// reached the device yet: USB holds back what the host sends while the
    /// device is busy. The count tells that frame from the last one the
    /// device read with the same `echo_id`, which may have been echoed
    /// already, the request crossing the echo; the host must not give the
    /// `echo_id` to another frame until the request has completed, even if
    /// the frame's echo comes first. Its number, 160, keeps clear of
    /// candleLight's and others' requests (0 to 32 so far) and of the top
    /// of the range.
    Abort = 160,
}

impl Request {
    /// Its `bRequest`.
    #[must_use]
    pub const fn code(self) -> u8 {
        self as u8
    }

    /// The request with this `bRequest`, if known.
    #[must_use]
    pub const fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            0 => Self::HostFormat,
            1 => Self::Bittiming,
            2 => Self::Mode,
            3 => Self::Berr,
            4 => Self::BtConst,
            5 => Self::DeviceConfig,
            6 => Self::Timestamp,
            7 => Self::Identify,
            8 => Self::GetUserId,
            9 => Self::SetUserId,
            10 => Self::DataBittiming,
            11 => Self::BtConstExt,
            12 => Self::SetTermination,
            13 => Self::GetTermination,
            14 => Self::GetState,
            160 => Self::Abort,
            _ => return None,
        })
    }
}

/// [`Request::HostFormat`]'s value: little-endian.
pub const HOST_FORMAT: u32 = 0x0000_BEEF;

/// Feature bits, in [`BtConst::feature`]; the same bits ask for them in
/// [`DeviceMode::flags`].
pub mod feature {
    /// Listen only: never transmit or acknowledge.
    pub const LISTEN_ONLY: u32 = 1 << 0;
    /// Loopback: receive the frames sent.
    pub const LOOP_BACK: u32 = 1 << 1;
    /// Three samples per bit.
    pub const TRIPLE_SAMPLE: u32 = 1 << 2;
    /// One attempt per frame, no retransmission.
    pub const ONE_SHOT: u32 = 1 << 3;
    /// A microsecond timestamp after each frame's data.
    pub const HW_TIMESTAMP: u32 = 1 << 4;
    /// The identify request.
    pub const IDENTIFY: u32 = 1 << 5;
    /// The user ID requests.
    pub const USER_ID: u32 = 1 << 6;
    /// Pad IN transfers to the endpoint's maximum packet size.
    pub const PAD_PKTS_TO_MAX_PKT_SIZE: u32 = 1 << 7;
    /// CAN FD.
    pub const FD: u32 = 1 << 8;
    /// The host adds a byte to each OUT transfer (an `LPC546xx` erratum).
    pub const REQ_USB_QUIRK_LPC546XX: u32 = 1 << 9;
    /// The extended timing limits request.
    pub const BT_CONST_EXT: u32 = 1 << 10;
    /// The termination requests.
    pub const TERMINATION: u32 = 1 << 11;
    /// Bus error frames.
    pub const BERR_REPORTING: u32 = 1 << 12;
    /// The state request.
    pub const GET_STATE: u32 = 1 << 13;
    /// Transmit confirmation, an extension of ferrocan's (Linux and
    /// candleLight have no such bit): as a feature, each echo comes when the
    /// frame's transmission has ended, so an echo means acknowledged on the
    /// bus unless it says otherwise (candleLight echoes a frame as it queues
    /// it); as a mode, an echo of a frame not sent says so, with
    /// [`frame_flag::TX_FAILED`](crate::frame_flag::TX_FAILED) and the reason in its first data byte
    /// ([`tx_failed`](crate::tx_failed)). Bit 28 keeps clear of both ends of the range, where
    /// others' extensions may grow.
    pub const TX_CONFIRMATION: u32 = 1 << 28;
}

/// Flags in [`HostFrame::flags`].
pub mod frame_flag {
    /// The device's receive queue overflowed before this frame.
    pub const OVERFLOW: u8 = 1 << 0;
    /// A CAN FD frame.
    pub const FD: u8 = 1 << 1;
    /// Bit rate switch (CAN FD).
    pub const BRS: u8 = 1 << 2;
    /// Error state indicator (CAN FD).
    pub const ESI: u8 = 1 << 3;
    /// On an echo, with [`feature::TX_CONFIRMATION`](crate::feature::TX_CONFIRMATION) on: the frame was not
    /// sent, for the reason in `data[0]` ([`tx_failed`](crate::tx_failed)). An extension of
    /// ferrocan's.
    pub const TX_FAILED: u8 = 1 << 7;
}

/// Why a frame was not sent, in `data[0]` of an echo flagged
/// [`frame_flag::TX_FAILED`].
pub mod tx_failed {
    /// Given up after a single-shot attempt failed, the controller not saying
    /// why ([`LOST_ARBITRATION`] and [`TX_ERROR`] when it does).
    pub const GAVE_UP: u8 = 1;
    /// Dropped on going bus-off.
    pub const BUS_OFF: u8 = 2;
    /// Aborted ([`Request::Abort`](crate::Request::Abort)), before its transmission started.
    pub const ABORTED: u8 = 3;
    /// The controller's report of the transmission was lost: it may have
    /// been sent.
    pub const UNCONFIRMED: u8 = 4;
    /// Given up after a single-shot attempt lost arbitration.
    pub const LOST_ARBITRATION: u8 = 5;
    /// Given up after a single-shot attempt failed on an error (no
    /// acknowledgement, say).
    pub const TX_ERROR: u8 = 6;
    /// Aborted, but it may have been sent first: the device can't tell.
    pub const ABORTED_UNCONFIRMED: u8 = 7;
}

/// Flags in [`HostFrame::can_id`], as in Linux's `struct can_frame`.
pub mod can_id {
    /// An extended (29-bit) identifier.
    pub const EFF: u32 = 1 << 31;
    /// A remote frame.
    pub const RTR: u32 = 1 << 30;
    /// An error frame: the identifier's bits say which errors, as in Linux's
    /// `linux/can/error.h`.
    pub const ERR: u32 = 1 << 29;
    /// A standard identifier's bits.
    pub const SFF_MASK: u32 = 0x7FF;
    /// An extended identifier's bits.
    pub const EFF_MASK: u32 = 0x1FFF_FFFF;
}

/// An error frame's contents: [`can_id::ERR`] with these bits in the
/// identifier, and these values in the data, as in Linux's
/// `linux/can/error.h`, which `gs_usb` passes on unchanged.
pub mod can_err {
    /// An error frame's DLC.
    pub const DLC: u8 = 8;

    /// Identifier: lost arbitration, the bit in `data[0]`.
    pub const LOSTARB: u32 = 0x0000_0002;
    /// Identifier: controller problems, in `data[1]` ([`crtl`]).
    pub const CRTL: u32 = 0x0000_0004;
    /// Identifier: no acknowledge on transmission.
    pub const ACK: u32 = 0x0000_0020;
    /// Identifier: bus-off.
    pub const BUSOFF: u32 = 0x0000_0040;
    /// Identifier: the controller restarted, back to error active.
    pub const RESTARTED: u32 = 0x0000_0100;
    /// Identifier: the error counters are in `data[6]` (transmit) and
    /// `data[7]` (receive).
    pub const CNT: u32 = 0x0000_0200;
    /// Identifier: a protocol violation, the kind in `data[2]` and where in
    /// `data[3]` ([`prot`]).
    pub const PROT: u32 = 0x0000_0008;
    /// Identifier: a bus error (with [`BERR_REPORTING`](crate::feature::BERR_REPORTING)).
    pub const BUSERROR: u32 = 0x0000_0080;

    /// `data[2]` and `data[3]` of a [`PROT`] error frame.
    pub mod prot {
        /// `data[2]`: a bit error, not saying which way.
        pub const BIT: u8 = 0x01;
        /// `data[2]`: a form error.
        pub const FORM: u8 = 0x02;
        /// `data[2]`: a stuff error.
        pub const STUFF: u8 = 0x04;
        /// `data[2]`: unable to send a dominant bit.
        pub const BIT0: u8 = 0x08;
        /// `data[2]`: unable to send a recessive bit.
        pub const BIT1: u8 = 0x10;
        /// `data[3]`: in the CRC sequence.
        pub const LOC_CRC_SEQ: u8 = 0x08;
    }

    /// `data[1]` of a [`CRTL`] error frame.
    pub mod crtl {
        /// The receive buffer overflowed.
        pub const RX_OVERFLOW: u8 = 0x01;
        /// The receive error counter reached the warning level (96).
        pub const RX_WARNING: u8 = 0x04;
        /// The transmit error counter reached the warning level.
        pub const TX_WARNING: u8 = 0x08;
        /// The receive error counter reached error passive (128).
        pub const RX_PASSIVE: u8 = 0x10;
        /// The transmit error counter reached error passive.
        pub const TX_PASSIVE: u8 = 0x20;
        /// Back to error active.
        pub const ACTIVE: u8 = 0x40;
    }
}

/// Why a structure could not be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    /// Too few bytes.
    Short,
    /// A DLC over 15.
    Dlc,
}

fn u32_at(bytes: &[u8], index: usize) -> Result<u32, DecodeError> {
    let word = bytes.get(4 * index..4 * index + 4).ok_or(DecodeError::Short)?;
    Ok(u32::from_le_bytes([word[0], word[1], word[2], word[3]]))
}

fn u32s<const N: usize>(bytes: &[u8]) -> Result<[u32; N], DecodeError> {
    let mut words = [0; N];
    for (index, word) in words.iter_mut().enumerate() {
        *word = u32_at(bytes, index)?;
    }
    Ok(words)
}

fn put_u32s<const N: usize>(words: [u32; N], out: &mut [u8]) -> &[u8] {
    for (chunk, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(words) {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
    &out[..4 * N]
}

/// [`Request::Mode`]'s `mode`.
pub mod mode {
    /// Stop the channel.
    pub const RESET: u32 = 0;
    /// Start the channel.
    pub const START: u32 = 1;
}

/// [`Request::Mode`]: start or reset a channel, with [`feature`] flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceMode {
    /// [`mode::RESET`] or [`mode::START`].
    pub mode: u32,
    /// The [`feature`]s asked for.
    pub flags: u32,
}

impl DeviceMode {
    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 8 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        Ok(Self {
            mode: u32_at(bytes, 0)?,
            flags: u32_at(bytes, 1)?,
        })
    }

    /// Its 8 bytes, written into `out` (at least 8 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        put_u32s([self.mode, self.flags], out)
    }
}

/// [`Request::Abort`]: which frame to withdraw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbortRequest {
    /// The frame's `echo_id`.
    pub echo_id: u32,
    /// How many frames the host sent with this `echo_id` since it started
    /// the channel, before this one (wrapping): those the device has read,
    /// if it has read this one too, are one more. `None` when the request
    /// has only the `echo_id`, as it had before the count: the device
    /// then withdraws the frame only if it is pending.
    pub count: Option<u32>,
}

impl AbortRequest {
    /// From the request's data: 8 bytes, or 4 without the count.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 4 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        Ok(Self {
            echo_id: u32_at(bytes, 0)?,
            count: u32_at(bytes, 1).ok(),
        })
    }

    /// Its 8 bytes, or 4 without the count, written into `out` (at least
    /// that long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        match self.count {
            Some(count) => put_u32s([self.echo_id, count], out),
            None => put_u32s([self.echo_id], out),
        }
    }
}

/// [`Request::Bittiming`]: a bit's timing in quanta, as Linux computes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceBittiming {
    /// Propagation segment.
    pub prop_seg: u32,
    /// Phase segment 1; with `prop_seg`, the quanta before the sample point.
    pub phase_seg1: u32,
    /// Phase segment 2: the quanta after it.
    pub phase_seg2: u32,
    /// Synchronisation jump width.
    pub sjw: u32,
    /// Bit rate prescaler.
    pub brp: u32,
}

impl DeviceBittiming {
    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 20 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        Ok(Self {
            prop_seg: u32_at(bytes, 0)?,
            phase_seg1: u32_at(bytes, 1)?,
            phase_seg2: u32_at(bytes, 2)?,
            sjw: u32_at(bytes, 3)?,
            brp: u32_at(bytes, 4)?,
        })
    }

    /// Its 20 bytes, written into `out` (at least 20 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        put_u32s([self.prop_seg, self.phase_seg1, self.phase_seg2, self.sjw, self.brp], out)
    }
}

/// [`Request::DeviceConfig`]: how many channels, and versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceConfig {
    /// The number of channels less one.
    pub icount: u8,
    /// The firmware's version.
    pub sw_version: u32,
    /// The hardware's version.
    pub hw_version: u32,
}

impl DeviceConfig {
    /// Its 12 bytes, written into `out` (at least 12 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        out[..4].copy_from_slice(&[0, 0, 0, self.icount]);
        out[4..8].copy_from_slice(&self.sw_version.to_le_bytes());
        out[8..12].copy_from_slice(&self.hw_version.to_le_bytes());
        &out[..12]
    }

    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 12 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let [first, sw_version, hw_version] = u32s(bytes)?;
        Ok(Self {
            icount: first.to_le_bytes()[3],
            sw_version,
            hw_version,
        })
    }
}

/// [`Request::BtConst`]: the features, the controller's clock and the ranges
/// of the bit timing's fields (`tseg1` being propagation and phase 1
/// together).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs, reason = "named as in Linux's struct gs_device_bt_const")]
pub struct BtConst {
    pub feature: u32,
    pub fclk_can: u32,
    pub tseg1_min: u32,
    pub tseg1_max: u32,
    pub tseg2_min: u32,
    pub tseg2_max: u32,
    pub sjw_max: u32,
    pub brp_min: u32,
    pub brp_max: u32,
    pub brp_inc: u32,
}

impl BtConst {
    /// Its 40 bytes, written into `out` (at least 40 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        put_u32s(
            [self.feature, self.fclk_can, self.tseg1_min, self.tseg1_max, self.tseg2_min, self.tseg2_max, self.sjw_max, self.brp_min, self.brp_max, self.brp_inc],
            out,
        )
    }

    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 40 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let [feature, fclk_can, tseg1_min, tseg1_max, tseg2_min, tseg2_max, sjw_max, brp_min, brp_max, brp_inc] = u32s(bytes)?;
        Ok(Self {
            feature,
            fclk_can,
            tseg1_min,
            tseg1_max,
            tseg2_min,
            tseg2_max,
            sjw_max,
            brp_min,
            brp_max,
            brp_inc,
        })
    }
}

/// [`Request::BtConstExt`]: [`BtConst`] followed by the ranges of the data
/// phase's bit timing fields, for a device with [`feature::FD`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs, reason = "named as in Linux's struct gs_device_bt_const_extended")]
pub struct BtConstExt {
    pub nominal: BtConst,
    pub dtseg1_min: u32,
    pub dtseg1_max: u32,
    pub dtseg2_min: u32,
    pub dtseg2_max: u32,
    pub dsjw_max: u32,
    pub dbrp_min: u32,
    pub dbrp_max: u32,
    pub dbrp_inc: u32,
}

impl BtConstExt {
    /// Its 72 bytes, written into `out` (at least 72 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        self.nominal.encode(out);
        put_u32s([self.dtseg1_min, self.dtseg1_max, self.dtseg2_min, self.dtseg2_max, self.dsjw_max, self.dbrp_min, self.dbrp_max, self.dbrp_inc], &mut out[40..]);
        &out[..72]
    }

    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 72 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let nominal = BtConst::decode(bytes)?;
        let [dtseg1_min, dtseg1_max, dtseg2_min, dtseg2_max, dsjw_max, dbrp_min, dbrp_max, dbrp_inc] = u32s(bytes.get(40..).ok_or(DecodeError::Short)?)?;
        Ok(Self {
            nominal,
            dtseg1_min,
            dtseg1_max,
            dtseg2_min,
            dtseg2_max,
            dsjw_max,
            dbrp_min,
            dbrp_max,
            dbrp_inc,
        })
    }
}

/// [`Request::Identify`]'s mode.
pub mod identify {
    /// Stop identifying.
    pub const OFF: u32 = 0;
    /// Blink, or otherwise show which device this is.
    pub const ON: u32 = 1;
}

/// A request's single `u32`, as [`Request::Identify`] and
/// [`Request::HostFormat`] carry.
///
/// # Errors
///
/// [`DecodeError::Short`] for fewer than 4 bytes.
pub fn decode_u32(bytes: &[u8]) -> Result<u32, DecodeError> {
    u32_at(bytes, 0)
}

/// A request's single `u32`, written into `out` (at least 4 long).
pub fn encode_u32(value: u32, out: &mut [u8]) -> &[u8] {
    put_u32s([value], out)
}

/// [`DeviceState::state`]'s values.
pub mod state {
    /// Error active.
    pub const ERROR_ACTIVE: u32 = 0;
    /// Error warning.
    pub const ERROR_WARNING: u32 = 1;
    /// Error passive.
    pub const ERROR_PASSIVE: u32 = 2;
    /// Bus-off.
    pub const BUS_OFF: u32 = 3;
    /// Stopped.
    pub const STOPPED: u32 = 4;
    /// Sleeping.
    pub const SLEEPING: u32 = 5;
}

/// [`Request::GetState`]: the bus state and error counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceState {
    /// One of [`state`].
    pub state: u32,
    /// The receive error counter.
    pub rxerr: u32,
    /// The transmit error counter.
    pub txerr: u32,
}

impl DeviceState {
    /// Its 12 bytes, written into `out` (at least 12 long).
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        put_u32s([self.state, self.rxerr, self.txerr], out)
    }

    /// From the request's data.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for fewer than 12 bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let [state, rxerr, txerr] = u32s(bytes)?;
        Ok(Self { state, rxerr, txerr })
    }
}

/// [`HostFrame::echo_id`] of a frame received from the bus, as opposed to the
/// echo of one the host sent.
pub const ECHO_ID_RX: u32 = 0xFFFF_FFFF;

/// The header's length: echo ID, CAN ID, DLC, channel, flags, reserved.
pub const HEADER_LEN: usize = 12;
/// A classic frame's length on the wire, without a timestamp.
pub const CLASSIC_LEN: usize = HEADER_LEN + 8;
/// A classic frame's length with a timestamp.
pub const CLASSIC_TS_LEN: usize = CLASSIC_LEN + 4;
/// A CAN FD frame's length on the wire, without a timestamp: the 64 data
/// bytes are always present. Linux sends every frame at this length, classic
/// ones too, once a channel is started in FD mode.
pub const FD_LEN: usize = HEADER_LEN + 64;
/// A CAN FD frame's length with a timestamp.
pub const FD_TS_LEN: usize = FD_LEN + 4;

/// The data length an FD DLC stands for.
#[must_use]
pub const fn fd_len(dlc: u8) -> usize {
    match dlc {
        0..=8 => dlc as usize,
        9 => 12,
        10 => 16,
        11 => 20,
        12 => 24,
        13 => 32,
        14 => 48,
        _ => 64,
    }
}

/// A CAN frame between host and device: one the host sends (OUT), one
/// received from the bus (IN, [`ECHO_ID_RX`]), or the echo of one the host
/// sent (IN, its `echo_id`). A classic frame ([`frame_flag::FD`] clear)
/// carries eight data bytes on the wire, an FD frame 64, whatever its DLC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostFrame {
    /// [`ECHO_ID_RX`], or the host's identifier for a frame it sent.
    pub echo_id: u32,
    /// The identifier, with [`can_id`] flags.
    pub can_id: u32,
    /// The DLC, 0 to 15.
    pub can_dlc: u8,
    /// The channel.
    pub channel: u8,
    /// [`frame_flag`]s.
    pub flags: u8,
    /// The data. A classic frame uses the first eight. From
    /// [`decode`](Self::decode), bytes past the DLC's length are zero; from
    /// [`decode_in`](Self::decode_in), they are as the device sent them, as
    /// an echo flagged [`frame_flag::TX_FAILED`] carries its reason in the
    /// first, whatever its DLC.
    pub data: [u8; 64],
    /// Microseconds on the device's timer, when [`feature::HW_TIMESTAMP`]
    /// was asked for (IN only).
    pub timestamp_us: Option<u32>,
}

impl HostFrame {
    /// Whether this is a CAN FD frame.
    #[must_use]
    pub const fn is_fd(&self) -> bool {
        self.flags & frame_flag::FD != 0
    }

    /// Decodes a frame the host sent (no timestamp). A classic frame needs
    /// [`CLASSIC_LEN`] bytes; an FD frame its header and the data its DLC
    /// calls for, though Linux sends all 64. Any bytes beyond are ignored, as
    /// a classic frame in FD mode has [`FD_LEN`].
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for too few bytes and [`DecodeError::Dlc`] for a
    /// DLC over 15.
    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let header = bytes.get(..HEADER_LEN).ok_or(DecodeError::Short)?;
        let (can_dlc, flags) = (header[8], header[10]);
        if can_dlc > 15 {
            return Err(DecodeError::Dlc);
        }
        let len = if flags & frame_flag::FD != 0 { fd_len(can_dlc) } else { 8 };
        let mut data = [0; 64];
        data[..len].copy_from_slice(bytes.get(HEADER_LEN..HEADER_LEN + len).ok_or(DecodeError::Short)?);
        Ok(Self {
            echo_id: u32_at(header, 0)?,
            can_id: u32_at(header, 1)?,
            can_dlc,
            channel: header[9],
            flags,
            data,
            timestamp_us: None,
        })
    }

    /// Decodes a frame from the device (IN): received from the bus or the
    /// echo of one the host sent. A classic frame needs [`CLASSIC_LEN`] bytes
    /// and an FD frame [`FD_LEN`], four more each when `timestamped` (the
    /// channel was started with [`feature::HW_TIMESTAMP`]); the timestamp
    /// follows all eight or 64 data bytes, whatever the DLC, and all of them
    /// are kept. Any bytes beyond are ignored, as padding to the packet size
    /// ([`feature::PAD_PKTS_TO_MAX_PKT_SIZE`]) adds.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Short`] for too few bytes and [`DecodeError::Dlc`] for a
    /// DLC over 15.
    pub fn decode_in(bytes: &[u8], timestamped: bool) -> Result<Self, DecodeError> {
        let mut frame = Self::decode(bytes)?;
        let data_len = if frame.is_fd() { 64 } else { 8 };
        let end = HEADER_LEN + data_len;
        frame.data[..data_len].copy_from_slice(bytes.get(HEADER_LEN..end).ok_or(DecodeError::Short)?);
        if timestamped {
            frame.timestamp_us = Some(u32_at(bytes.get(end..).ok_or(DecodeError::Short)?, 0)?);
        }
        Ok(frame)
    }

    /// Encodes the frame into `out` (at least [`FD_TS_LEN`] long, or
    /// [`CLASSIC_TS_LEN`] for a classic frame), returning the bytes to send:
    /// [`CLASSIC_LEN`] or [`FD_LEN`], and four more with a timestamp.
    pub fn encode<'a>(&self, out: &'a mut [u8]) -> &'a [u8] {
        let data_len = if self.is_fd() { 64 } else { 8 };
        let end = HEADER_LEN + data_len;
        out[..4].copy_from_slice(&self.echo_id.to_le_bytes());
        out[4..8].copy_from_slice(&self.can_id.to_le_bytes());
        out[8..HEADER_LEN].copy_from_slice(&[self.can_dlc, self.channel, self.flags, 0]);
        out[HEADER_LEN..end].copy_from_slice(&self.data[..data_len]);
        match self.timestamp_us {
            Some(timestamp) => {
                out[end..end + 4].copy_from_slice(&timestamp.to_le_bytes());
                &out[..end + 4]
            }
            None => &out[..end],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_by_number() {
        assert_eq!(Request::from_u8(0), Some(Request::HostFormat));
        assert_eq!(Request::from_u8(4), Some(Request::BtConst));
        assert_eq!(Request::from_u8(14), Some(Request::GetState));
        assert_eq!(Request::from_u8(15), None);
        assert_eq!(Request::from_u8(160), Some(Request::Abort));
        assert_eq!(Request::Abort.code(), 160);
    }

    #[test]
    fn in_frames_keep_every_data_byte() {
        // A zero-length FD echo flagged TX_FAILED, its reason in data[0].
        let mut echo = HostFrame {
            echo_id: 2,
            can_id: 0x123,
            can_dlc: 0,
            channel: 0,
            flags: frame_flag::FD | frame_flag::TX_FAILED,
            data: [0; 64],
            timestamp_us: Some(7),
        };
        echo.data[0] = tx_failed::GAVE_UP;
        let mut out = [0; FD_TS_LEN];
        let decoded = HostFrame::decode_in(echo.encode(&mut out), true).unwrap();
        assert_eq!(decoded, echo);
        // What the host sent loses the bytes past its DLC.
        assert_eq!(HostFrame::decode(echo.encode(&mut out)).unwrap().data[0], 0);
    }

    #[test]
    fn host_frame_round_trip() {
        let frame = HostFrame {
            echo_id: 3,
            can_id: 0x1234_5678 | can_id::EFF,
            can_dlc: 12,
            channel: 0,
            flags: 0,
            data: data(&[1, 2, 3, 4, 5, 6, 7, 8]),
            timestamp_us: None,
        };
        let mut buf = [0; CLASSIC_TS_LEN];
        let bytes = frame.encode(&mut buf);
        assert_eq!(bytes.len(), CLASSIC_LEN);
        assert_eq!(&bytes[..12], &[3, 0, 0, 0, 0x78, 0x56, 0x34, 0x92, 12, 0, 0, 0]);
        assert_eq!(HostFrame::decode(bytes), Ok(frame));
    }

    #[test]
    fn host_frame_with_timestamp() {
        let frame = HostFrame {
            echo_id: ECHO_ID_RX,
            can_id: 0x123,
            can_dlc: 1,
            channel: 0,
            flags: 0,
            data: data(&[0xAA]),
            timestamp_us: Some(0x0102_0304),
        };
        let mut buf = [0; CLASSIC_TS_LEN];
        let bytes = frame.encode(&mut buf);
        assert_eq!(bytes.len(), CLASSIC_TS_LEN);
        assert_eq!(&bytes[20..], &[4, 3, 2, 1]);
    }

    fn data(bytes: &[u8]) -> [u8; 64] {
        let mut data = [0; 64];
        data[..bytes.len()].copy_from_slice(bytes);
        data
    }

    #[test]
    fn fd_frames() {
        let payload: std::vec::Vec<u8> = (1..=64).collect();
        let frame = HostFrame {
            echo_id: 7,
            can_id: 0x123,
            can_dlc: 15,
            channel: 0,
            flags: frame_flag::FD | frame_flag::BRS,
            data: data(&payload),
            timestamp_us: None,
        };
        let mut buf = [0; FD_TS_LEN];
        let bytes = frame.encode(&mut buf);
        assert_eq!(bytes.len(), FD_LEN);
        assert_eq!(HostFrame::decode(bytes), Ok(frame));
        let stamped = HostFrame { timestamp_us: Some(9), ..frame }.encode(&mut buf).to_vec();
        assert_eq!(stamped.len(), FD_TS_LEN);
        assert_eq!(&stamped[76..], &[9, 0, 0, 0]);
        // A host may send only the data its DLC calls for: DLC 9, 12 bytes.
        let mut short = [0; HEADER_LEN + 12];
        short[8] = 9;
        short[10] = frame_flag::FD;
        short[HEADER_LEN..].copy_from_slice(&[5; 12]);
        assert_eq!(HostFrame::decode(&short).unwrap().data, data(&[5; 12]));
        assert_eq!(HostFrame::decode(&short[..HEADER_LEN + 11]), Err(DecodeError::Short));
        // Linux in FD mode sends a classic frame at FD length.
        let mut classic = [0; FD_LEN];
        classic[8] = 2;
        classic[HEADER_LEN..HEADER_LEN + 2].copy_from_slice(&[1, 2]);
        let decoded = HostFrame::decode(&classic).unwrap();
        assert!(!decoded.is_fd());
        assert_eq!(decoded.encode(&mut buf).len(), CLASSIC_LEN);
        assert_eq!(fd_len(13), 32);
    }

    #[test]
    fn frames_from_the_device() {
        let mut buf = [0; FD_TS_LEN];
        let classic = HostFrame {
            echo_id: ECHO_ID_RX,
            can_id: 0x123,
            can_dlc: 2,
            channel: 0,
            flags: 0,
            data: data(&[1, 2]),
            timestamp_us: Some(0x0102_0304),
        };
        let bytes = classic.encode(&mut buf).to_vec();
        assert_eq!(HostFrame::decode_in(&bytes, true), Ok(classic));
        assert_eq!(HostFrame::decode_in(&bytes[..CLASSIC_LEN], false), Ok(HostFrame { timestamp_us: None, ..classic }));
        assert_eq!(HostFrame::decode_in(&bytes[..CLASSIC_LEN], true), Err(DecodeError::Short));
        // Padded to a 64-byte packet.
        let mut padded = [0; 64];
        padded[..CLASSIC_TS_LEN].copy_from_slice(&bytes);
        assert_eq!(HostFrame::decode_in(&padded, true), Ok(classic));
        // An FD frame's timestamp follows all 64 data bytes, even at DLC 9.
        let fd = HostFrame {
            echo_id: 4,
            can_dlc: 9,
            flags: frame_flag::FD,
            data: data(&[7; 12]),
            ..classic
        };
        let bytes = fd.encode(&mut buf).to_vec();
        assert_eq!(bytes.len(), FD_TS_LEN);
        assert_eq!(HostFrame::decode_in(&bytes, true), Ok(fd));
        assert_eq!(HostFrame::decode_in(&bytes[..HEADER_LEN + 12], false), Err(DecodeError::Short));
    }

    #[test]
    fn host_side_round_trips() {
        let mut buf = [0; 72];
        let abort = AbortRequest { echo_id: 7, count: Some(3) };
        assert_eq!(AbortRequest::decode(abort.encode(&mut buf)), Ok(abort));
        let first = AbortRequest { echo_id: 7, count: None };
        assert_eq!(first.encode(&mut buf).len(), 4);
        assert_eq!(AbortRequest::decode(first.encode(&mut buf)), Ok(first));
        assert_eq!(AbortRequest::decode(&[7, 0]), Err(DecodeError::Short));
        let mode = DeviceMode {
            mode: mode::START,
            flags: feature::FD | feature::HW_TIMESTAMP,
        };
        assert_eq!(DeviceMode::decode(mode.encode(&mut buf)), Ok(mode));
        let timing = DeviceBittiming {
            prop_seg: 1,
            phase_seg1: 12,
            phase_seg2: 2,
            sjw: 1,
            brp: 6,
        };
        assert_eq!(DeviceBittiming::decode(timing.encode(&mut buf)), Ok(timing));
        let config = DeviceConfig { icount: 1, sw_version: 2, hw_version: 3 };
        assert_eq!(DeviceConfig::decode(config.encode(&mut buf)), Ok(config));
        assert_eq!(DeviceConfig::decode(&[0; 11]), Err(DecodeError::Short));
        let state = DeviceState {
            state: state::ERROR_PASSIVE,
            rxerr: 130,
            txerr: 8,
        };
        assert_eq!(DeviceState::decode(state.encode(&mut buf)), Ok(state));
        let nominal = BtConst {
            feature: feature::FD | feature::BT_CONST_EXT,
            fclk_can: 80_000_000,
            tseg1_min: 1,
            tseg1_max: 256,
            tseg2_min: 1,
            tseg2_max: 128,
            sjw_max: 128,
            brp_min: 1,
            brp_max: 512,
            brp_inc: 1,
        };
        assert_eq!(BtConst::decode(nominal.encode(&mut buf)), Ok(nominal));
        assert_eq!(BtConst::decode(&[0; 39]), Err(DecodeError::Short));
        let ext = BtConstExt {
            nominal,
            dtseg1_min: 1,
            dtseg1_max: 32,
            dtseg2_min: 1,
            dtseg2_max: 16,
            dsjw_max: 16,
            dbrp_min: 1,
            dbrp_max: 32,
            dbrp_inc: 1,
        };
        assert_eq!(BtConstExt::decode(ext.encode(&mut buf)), Ok(ext));
        assert_eq!(BtConstExt::decode(&buf[..71]), Err(DecodeError::Short));
        assert_eq!(encode_u32(HOST_FORMAT, &mut buf), &[0xEF, 0xBE, 0, 0]);
        assert_eq!(Request::GetState.code(), 14);
        assert_eq!(Request::from_u8(Request::BtConstExt.code()), Some(Request::BtConstExt));
    }

    #[test]
    fn refuses_short_and_bad_dlc() {
        assert_eq!(HostFrame::decode(&[0; 19]), Err(DecodeError::Short));
        let mut dlc = [0; CLASSIC_LEN];
        dlc[8] = 16;
        assert_eq!(HostFrame::decode(&dlc), Err(DecodeError::Dlc));
    }

    #[test]
    fn control_structures() {
        let bt = DeviceBittiming::decode(&[1, 0, 0, 0, 12, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 6, 0, 0, 0]).unwrap();
        assert_eq!((bt.prop_seg, bt.phase_seg1, bt.phase_seg2, bt.sjw, bt.brp), (1, 12, 2, 1, 6));
        assert_eq!(DeviceBittiming::decode(&[0; 19]), Err(DecodeError::Short));
        let dm = DeviceMode::decode(&[1, 0, 0, 0, 0x10, 0, 0, 0]).unwrap();
        assert_eq!(
            dm,
            DeviceMode {
                mode: mode::START,
                flags: feature::HW_TIMESTAMP
            }
        );
        let mut buf = [0; 40];
        assert_eq!(DeviceConfig { icount: 0, sw_version: 2, hw_version: 1 }.encode(&mut buf), &[0, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0]);
        let bt_const = BtConst {
            feature: 0x13,
            fclk_can: 48_000_000,
            tseg1_min: 1,
            tseg1_max: 16,
            tseg2_min: 1,
            tseg2_max: 8,
            sjw_max: 4,
            brp_min: 1,
            brp_max: 1024,
            brp_inc: 1,
        };
        let bytes = bt_const.encode(&mut buf);
        assert_eq!(bytes.len(), 40);
        assert_eq!(&bytes[4..8], &48_000_000u32.to_le_bytes());
        assert_eq!(DeviceState { state: state::BUS_OFF, rxerr: 0, txerr: 255 }.encode(&mut buf), &[3, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0, 0]);
        let mut ext_buf = [0; 72];
        let ext = BtConstExt {
            nominal: bt_const,
            dtseg1_min: 1,
            dtseg1_max: 32,
            dtseg2_min: 1,
            dtseg2_max: 16,
            dsjw_max: 16,
            dbrp_min: 1,
            dbrp_max: 32,
            dbrp_inc: 1,
        };
        let bytes = ext.encode(&mut ext_buf);
        assert_eq!(bytes.len(), 72);
        assert_eq!(&bytes[40..48], &[1, 0, 0, 0, 32, 0, 0, 0]);
        assert_eq!(&bytes[68..], &[1, 0, 0, 0]);
    }
}
