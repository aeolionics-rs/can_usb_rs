//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! Messages sent to/from Kvaser devices over USB.
//!

use deku::{DekuRead, DekuWrite};
use std::fmt::{Display, Formatter};
use std::time::{Duration, SystemTime};

/// Flags reported with received CAN messages.
pub mod flags {
    pub const ERROR_FRAME: u8 = 0x01;
    pub const OVERRUN: u8 = 0x02;
    pub const NERR: u8 = 0x04;
    pub const WAKEUP: u8 = 0x08;
    pub const REMOTE_FRAME: u8 = 0x10;
    pub const TX_ACK: u8 = 0x40;
    pub const TX_REQUEST: u8 = 0x80;
}

/// Bus status reported in chip state and CAN error events.
pub mod bus_status {
    pub const BUS_RESET: u8 = 0x01;
    pub const BUS_ERROR: u8 = 0x10;
    pub const BUS_PASSIVE: u8 = 0x20;
    pub const BUS_OFF: u8 = 0x40;
}

/// An EAN that identifies a specific product.
pub struct Ean(pub u64);

impl Display for Ean {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:02x}-{:05x}-{:05x}-{:01x}", self.0 >> 44 & 0xff, self.0 >> 24 & 0xfffff, self.0 >> 4 & 0xfffff, self.0 & 0xf)
    }
}

/// Information on the device.
#[derive(Debug, DekuRead, DekuWrite)]
pub struct CardInfo {
    transaction: u8,
    channel_count: u8,
    #[deku(endian = "little")]
    serial_number: u32,
    #[deku(pad_bytes_before = "4", endian = "little")]
    clock_resolution: u32,
    #[deku(endian = "little")]
    manufacture_date: u32,
    #[deku(endian = "little")]
    ean: u64,
    hardware_revision: u8,
    usb_hs_mode: u8,
    hardware_type: u8,
    can_time_sample_reference: u8,
}

impl CardInfo {
    /// Returns the EAN that identifies the product.
    #[must_use]
    pub fn ean(&self) -> Ean {
        Ean(self.ean)
    }

    /// Returns the serial number of the individual device (as printed on the enclosure).
    #[must_use]
    pub fn serial_number(&self) -> u32 {
        self.serial_number
    }

    /// Date/time the adapter was manufactured.
    #[must_use]
    pub fn manufacture_date(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(u64::from(self.manufacture_date))
    }
}

/// Representation used to encode a CAN message to be sent by the adapter.
#[derive(Debug, DekuRead, DekuWrite)]
pub struct TransmitMessage {
    channel: u8,
    transaction: u8,
    raw_data: [u8; 14],
    #[deku(pad_bytes_before = "1")]
    flags: u8,
}

impl TransmitMessage {
    /// A standard (11-bit) frame with `data` for `channel`, acknowledged with `transaction`.
    ///
    /// # Panics
    ///
    /// If `data` is longer than 8 bytes.
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "each part of the id is masked to its field, and the length is at most 8")]
    pub fn standard(channel: u8, transaction: u8, id: u16, data: &[u8], flags: u8) -> Self {
        let len = data.len();
        assert!(len <= 8);

        let mut raw_data = [0u8; 14];
        raw_data[0] = (id >> 6 & 0x1f) as u8;
        raw_data[1] = (id & 0x3f) as u8;
        raw_data[5] = len as u8;
        raw_data[6..6 + len].copy_from_slice(&data[0..len]);
        TransmitMessage { channel, transaction, raw_data, flags }
    }

    /// An extended (29-bit) frame with `data` for `channel`, acknowledged with `transaction`.
    ///
    /// # Panics
    ///
    /// If `data` is longer than 8 bytes.
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "each part of the id is masked to its field, and the length is at most 8")]
    pub fn extended(channel: u8, transaction: u8, id: u32, data: &[u8], flags: u8) -> Self {
        let len = data.len();
        assert!(len <= 8);

        let mut raw_data = [0u8; 14];
        raw_data[0] = (id >> 24 & 0x1f) as u8;
        raw_data[1] = (id >> 18 & 0x3f) as u8;
        raw_data[2] = (id >> 14 & 0x0f) as u8;
        raw_data[3] = (id >> 6 & 0xff) as u8;
        raw_data[4] = (id & 0x3f) as u8;
        raw_data[5] = len as u8;
        raw_data[6..6 + len].copy_from_slice(&data[0..len]);
        TransmitMessage { channel, transaction, raw_data, flags }
    }

    /// Sets the DLC sent, which is the data's length otherwise: for a remote frame
    /// ([`flags::REMOTE_FRAME`]), the length it asks for, or 9 to 15 for 8 bytes of data.
    ///
    /// # Panics
    ///
    /// If `dlc` is over 15.
    #[must_use]
    pub fn with_dlc(mut self, dlc: u8) -> Self {
        assert!(dlc <= 15);
        self.raw_data[5] = dlc;
        self
    }

    /// Returns the transaction id, which is returned in the [`KvaserMessage::TransmitAcknowledge`].
    #[must_use]
    pub fn transaction(&self) -> u8 {
        self.transaction
    }
}

/// Representation of a CAN message received by the adapter.
#[derive(Debug, DekuRead, DekuWrite)]
pub struct ReceiveMessage {
    channel: u8,
    flags: u8,
    #[deku(bytes = "6", endian = "little")]
    timestamp: u64,
    raw_data: [u8; 14],
}

impl ReceiveMessage {
    /// Returns the channel the message was received on.
    #[must_use]
    pub fn channel(&self) -> u8 {
        self.channel
    }

    /// Returns the message [`flags`].
    #[must_use]
    pub fn flags(&self) -> u8 {
        self.flags
    }

    /// Returns the receive timestamp in adapter clock ticks.
    #[must_use]
    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }

    /// Returns the identifier of a standard (11-bit) message.
    #[must_use]
    pub fn standard_id(&self) -> u16 {
        (u16::from(self.raw_data[0]) & 0x1f) << 6 | (u16::from(self.raw_data[1]) & 0x3f)
    }

    /// Returns the identifier of an extended (29-bit) message.
    #[must_use]
    pub fn extended_id(&self) -> u32 {
        (u32::from(self.raw_data[0]) & 0x1f) << 24 | (u32::from(self.raw_data[1]) & 0x3f) << 18 | (u32::from(self.raw_data[2]) & 0x0f) << 14 | u32::from(self.raw_data[3]) << 6 | (u32::from(self.raw_data[4]) & 0x3f)
    }

    /// Returns the DLC as received (0 to 15): 9 to 15 mean 8 bytes of data, and a remote
    /// frame's is the length it asks for.
    #[must_use]
    pub fn dlc(&self) -> u8 {
        self.raw_data[5] & 0x0f
    }

    /// Returns the message data.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        let len = (self.raw_data[5] & 0x0f).min(8) as usize;
        &self.raw_data[6..6 + len]
    }
}

/// A Kvaser USB message.
///
/// Definition of the messages in the vendor-specific interface definition.
/// All USB devices use the same messages, although not all devices support all messages.
#[derive(Debug, DekuRead, DekuWrite)]
#[deku(id_type = "u8")]
pub enum KvaserMessage {
    #[deku(id = "0x0C")]
    ReceiveStandard(ReceiveMessage),
    #[deku(id = "0x0D")]
    TransmitStandard(TransmitMessage),
    #[deku(id = "0x0E")]
    ReceiveExtended(ReceiveMessage),
    #[deku(id = "0x0F")]
    TransmitExtended(TransmitMessage),
    #[deku(id = "0x10")]
    SetBusParams {
        transaction: u8,
        channel: u8,
        #[deku(endian = "little")]
        bit_rate: u32,
        tseg1: u8,
        tseg2: u8,
        sjw: u8,
        no_samp: u8,
    },
    #[deku(id = "0x11")]
    GetBusParams { transaction: u8, channel: u8 },
    #[deku(id = "0x12")]
    BusParams {
        transaction: u8,
        channel: u8,
        #[deku(endian = "little")]
        bit_rate: u32,
        tseq1: u8,
        tseq2: u8,
        sjw: u8,
        no_samp: u8,
    },
    #[deku(id = "0x13")]
    GetChipState { transaction: u8, channel: u8 },
    #[deku(id = "0x14")]
    ChipState {
        transaction: u8,
        channel: u8,
        #[deku(bytes = "6", endian = "little")]
        timestamp: u64,
        tx_errors: u8,
        rx_errors: u8,
        #[deku(pad_bytes_after = "3")]
        bus_status: u8,
    },
    #[deku(id = "0x15")]
    SetDriverMode {
        transaction: u8,
        channel: u8,
        #[deku(pad_bytes_after = "3")]
        mode: u8,
    },
    #[deku(id = "0x16")]
    GetDriverMode { transaction: u8, channel: u8 },
    #[deku(id = "0x17")]
    DriverMode {
        transaction: u8,
        channel: u8,
        #[deku(pad_bytes_after = "3")]
        mode: u8,
    },
    #[deku(id = "0x18")]
    ResetChip { transaction: u8, channel: u8 },
    #[deku(id = "0x19")]
    ResetCard {
        #[deku(pad_bytes_after = "1")]
        transaction: u8,
    },
    #[deku(id = "0x1A")]
    StartChip { transaction: u8, channel: u8 },
    #[deku(id = "0x1B")]
    ChipStarted { transaction: u8, channel: u8 },
    #[deku(id = "0x1C")]
    StopChip { transaction: u8, channel: u8 },
    #[deku(id = "0x1D")]
    ChipStopped { transaction: u8, channel: u8 },
    #[deku(id = "0x1E")]
    ReadClock { transaction: u8, flags: u8 },
    #[deku(id = "0x1F")]
    Clock {
        transaction: u8,
        #[deku(bytes = "6", endian = "little", pad_bytes_before = "1", pad_bytes_after = "2")]
        timestamp: u64,
    },
    #[deku(id = "0x20")]
    CardInfo2 {
        transaction: u8,
        #[deku(pad_bytes_before = "1")]
        pcb_id: [u8; 24],
        #[deku(endian = "little")]
        oem_unlock_code: u32,
    },
    #[deku(id = "0x22")]
    GetCardInfo { transaction: u8, level: u8 },
    #[deku(id = "0x23")]
    CardInfo(CardInfo),
    #[deku(id = "0x24")]
    GetInterfaceInfo { transaction: u8, channel: u8 },
    #[deku(id = "0x25")]
    InterfaceInfo {
        transaction: u8,
        channel: u8,
        #[deku(endian = "little")]
        capabilities: u32,
        chip_type: u8,
        #[deku(pad_bytes_after = "2")]
        chip_sub_type: u8,
    },
    #[deku(id = "0x26")]
    GetSoftwareInfo { transaction: u8, channel: u8 },
    #[deku(id = "0x27")]
    SoftwareInfo {
        transaction: u8,
        #[deku(pad_bytes_before = "1", endian = "little")]
        options: u32,
        #[deku(endian = "little")]
        version: u32,
        #[deku(endian = "little")]
        max_outstanding_tx: u16,
        /// Trailing reserved bytes, the length of which varies between firmware.
        #[deku(read_all)]
        reserved: Vec<u8>,
    },
    #[deku(id = "0x28")]
    GetBusLoad { transaction: u8, channel: u8 },
    #[deku(id = "0x29")]
    BusLoad {
        transaction: u8,
        channel: u8,
        #[deku(bytes = "6", endian = "little")]
        timestamp: u64,
        #[deku(endian = "little")]
        sample_interval: u16,
        #[deku(endian = "little")]
        active_samples: u16,
        #[deku(endian = "little")]
        delta_t: u16,
    },
    #[deku(id = "0x2A")]
    ResetStatistics { transaction: u8, channel: u8 },
    #[deku(id = "0x2B")]
    CheckLicense {
        #[deku(pad_bytes_after = "1")]
        transaction: u8,
    },
    #[deku(id = "0x2C")]
    License {
        #[deku(pad_bytes_after = "1")]
        transaction: u8,
        #[deku(endian = "little")]
        license_mask: u32,
        #[deku(endian = "little")]
        kvaser_mask: u32,
    },
    #[deku(id = "0x2D")]
    ErrorEvent {
        transaction: u8,
        error: u8,
        #[deku(bytes = "6", endian = "little", pad_bytes_after = "2")]
        timestamp: u64,
        #[deku(endian = "little")]
        add_info1: u16,
        #[deku(endian = "little")]
        add_info2: u16,
    },
    #[deku(id = "0x30")]
    FlushQueue {
        transaction: u8,
        channel: u8,
        #[deku(pad_bytes_after = "3")]
        flags: u8,
    },
    #[deku(id = "0x31")]
    ResetErrorCounter { transaction: u8, channel: u8 },
    #[deku(id = "0x32")]
    TransmitAcknowledge {
        channel: u8,
        transaction: u8,
        #[deku(read_all)]
        data: Vec<u8>,
    },
    /// The device's answer to a [`FlushQueue`](Self::FlushQueue). On a Leaf Light v2 it comes
    /// after the acknowledgements of the frames that went on the bus before the flush, and after
    /// the answers to requests sent after the flush, so it marks when the flush took effect.
    #[deku(id = "0x44")]
    FlushQueueReply {
        #[deku(read_all)]
        data: Vec<u8>,
    },
    #[deku(id = "0x33")]
    CanErrorEvent {
        transaction: u8,
        flags: u8,
        #[deku(bytes = "6", endian = "little")]
        timestamp: u64,
        #[deku(pad_bytes_after = "1")]
        channel: u8,
        tx_errors: u8,
        rx_errors: u8,
        bus_status: u8,
        error_factor: u8,
    },
    #[deku(id = "0x4D")]
    UsbThrottle(#[deku(endian = "little")] u16),

    #[deku(id = "0x6A")]
    LogMessage {
        channel: u8,
        flags: u8,
        #[deku(bytes = "6", endian = "little")]
        timestamp: u64,
        dlc: u8,
        time_offset: u8,
        #[deku(bits = "29", bit_order = "lsb", pad_bits_after = "2")]
        id: u32,
        #[deku(bits = "1")]
        extended: bool,
        #[deku(read_all)]
        data: Vec<u8>,
    },
    #[deku(id_pat = "_")]
    Unknown {
        command: u8,
        #[deku(read_all)]
        data: Vec<u8>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_receive_standard() {
        let bytes = [0x0C, 0x00, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x04, 0x23, 0x00, 0x00, 0x00, 0x03, 0x01, 0x02, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00];
        let Ok(KvaserMessage::ReceiveStandard(msg)) = KvaserMessage::try_from(&bytes[..]) else {
            panic!("expected ReceiveStandard")
        };
        assert_eq!(msg.standard_id(), 0x123);
        assert_eq!(msg.data(), &[1, 2, 3]);
        assert_eq!(msg.timestamp(), 0x0605_0403_0201);
    }

    #[test]
    fn test_receive_extended() {
        let remote = flags::REMOTE_FRAME;
        let bytes = [0x0E, 0x00, remote, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x8D, 0x05, 0x08, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
        let Ok(KvaserMessage::ReceiveExtended(msg)) = KvaserMessage::try_from(&bytes[..]) else {
            panic!("expected ReceiveExtended")
        };
        assert_eq!(msg.extended_id(), 0x12345);
        assert_eq!(msg.flags(), flags::REMOTE_FRAME);
        assert_eq!(msg.dlc(), 8);
        assert_eq!(msg.data(), &[1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn test_transmit_with_dlc() {
        let msg = TransmitMessage::standard(0, 7, 0x123, &[], flags::REMOTE_FRAME).with_dlc(4);
        assert_eq!(msg.raw_data[5], 4);
        assert_eq!(msg.flags, flags::REMOTE_FRAME);
        let msg = TransmitMessage::extended(0, 7, 0x12345, &[1; 8], 0).with_dlc(12);
        assert_eq!(msg.raw_data[5], 12);
        assert_eq!(&msg.raw_data[6..], &[1; 8]);
    }
}
