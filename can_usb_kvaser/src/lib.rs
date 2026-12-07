//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! A driver for Kvaser CAN interfaces that connect using USB (for example, the Leaf range).
//! Written in pure Rust with no dependency on Kvaser's CANLIB driver library.
//!
//! The implementation targets `async` operation in a `std` environment, supporting both the
//! [`Sink`] and [`Stream`] traits and
//! the [`AsyncTransmit`] and [`AsyncReceive`] traits from [`can_hal::async_channel`], with [`BusStatus`]
//! on both channels.
//!
//! # Futures
//! The [`Sink`] and [`Stream`] implementations exchange raw [`KvaserMessage`]s and do not flow control
//! transmission. Callers should keep no more than [`KvaserLeaf::max_outstanding_tx`] transmit messages
//! awaiting a [`KvaserMessage::TransmitAcknowledge`].
//!
//! ```no_run
//! # use can_usb_kvaser::KvaserLeaf;
//! # use can_usb_kvaser::message::{KvaserMessage, TransmitMessage};
//! # use futures::{SinkExt, StreamExt};
//! # async fn example() -> Result<(), can_usb_kvaser::Error> {
//! # let info = can_usb_kvaser::list_devices().await.unwrap().next().unwrap();
//! let device = KvaserLeaf::from_info(info).await?;
//! let (mut writer, mut reader) = device.split();
//! let msg = KvaserMessage::TransmitExtended(TransmitMessage::extended(0, 0, 0x12345, b"data", 0));
//! writer.send(msg).await?;
//! while let Some(result) = reader.next().await {
//!     println!("{:?}", result?);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # CAN HAL Async Channel
//! ```no_run
//! # use can_hal::{AsyncReceive, AsyncTransmit, CanFrame, CanId};
//! # use can_usb_kvaser::KvaserLeaf;
//! # async fn example() -> Result<(), can_usb_kvaser::Error> {
//! # let info = can_usb_kvaser::list_devices().await.unwrap().next().unwrap();
//! let device = KvaserLeaf::from_info(info).await?;
//! let (mut tx, mut rx) = device.channels();
//! let frame = CanFrame::new(CanId::Extended(0x12345), b"data").unwrap();
//! tx.transmit(&frame).await?;
//! while let Ok(msg) = rx.receive().await {
//!     println!("{:?}", msg.frame());
//! }
//! # Ok(())
//! # }
//! ```

pub mod codec;
mod confirmed;
mod enumeration;
pub mod message;

pub use confirmed::ConfirmedChannel;
pub use enumeration::{DeviceInfo, list_devices};
use message::{CardInfo, KvaserMessage, TransmitMessage, bus_status, flags};

use can_hal::async_channel::{AsyncReceive, AsyncTransmit};
use can_hal::{BusState, BusStatus, CanFrame, CanId, ErrorCounters, Timestamped};
use codec::KvaserCodec;
use core::time::Duration;
use futures::{Sink, SinkExt, Stream, StreamExt};
use nusb::io::{EndpointRead, EndpointWrite};
use nusb::transfer::{Bulk, In, Out};
use std::collections::HashSet;
use std::fmt::{Debug, Display, Formatter};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Semaphore, mpsc};
use tokio_util::codec::{FramedRead, FramedWrite};
use tracing::{debug, warn};

/// Time to wait for the device to respond to a request.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(1);

/// How often the device is asked for its chip state while it reports errors, or its last report was anything
/// but error active with both counters at 0: it doesn't report a change of state on its own.
pub(crate) const STATE_POLL: Duration = Duration::from_millis(250);

/// Maximum number of received frames queued for the [`AsyncReceive`] channel.
const RECEIVE_QUEUE_LEN: usize = 1024;

/// CAN Errors, including wrapper for I/O and USB errors from dependencies.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The device did not respond to a request in time.
    Timeout,
    /// The device has been closed or disconnected.
    DeviceClosed,
    /// An I/O error communicating with the device.
    IoError(std::io::Error),
    /// A USB error opening or configuring the device.
    UsbError(nusb::Error),
    /// The device doesn't report what was asked for.
    Unsupported,
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Timeout => write!(f, "timed out waiting for the device to respond"),
            Error::DeviceClosed => write!(f, "device closed"),
            Error::IoError(e) => write!(f, "I/O error: {e}"),
            Error::UsbError(e) => write!(f, "USB error: {e}"),
            Error::Unsupported => write!(f, "the device doesn't report this"),
        }
    }
}

impl From<nusb::Error> for Error {
    fn from(value: nusb::Error) -> Self {
        Error::UsbError(value)
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Error::IoError(value)
    }
}

impl core::error::Error for Error {}

/// Interface to a Kvaser Leaf device.
pub struct KvaserLeaf {
    sink: FramedWrite<EndpointWrite<Bulk>, KvaserCodec>,
    stream: FramedRead<EndpointRead<Bulk>, KvaserCodec>,
    max_outstanding_tx: u16,
}

impl KvaserLeaf {
    /// Open a Kvaser Leaf device from its USB information.
    ///
    /// # Errors
    ///
    /// [`Error::UsbError`] if the device or its interface can't be opened, and as
    /// [`card_info`](Self::card_info) if it doesn't answer a request for its software information.
    pub async fn from_info(info: DeviceInfo) -> Result<Self, Error> {
        let device = info.into_inner().open().await?;

        // Check the configuration is active.
        if device.active_configuration().is_err() {
            device.set_configuration(1).await?;
        }

        // Claim the device and the interface.
        let interface = device.claim_interface(0).await?;

        let rx = interface.endpoint::<Bulk, In>(0x82)?.reader(512).with_num_transfers(4);
        let stream = FramedRead::new(rx, KvaserCodec {});

        let tx = interface.endpoint::<Bulk, Out>(0x02)?.writer(512).with_num_transfers(4);
        let sink = FramedWrite::new(tx, KvaserCodec {});

        let mut leaf = Self { sink, stream, max_outstanding_tx: 0 };
        let request = KvaserMessage::GetSoftwareInfo { transaction: 0x26, channel: 0 };
        leaf.max_outstanding_tx = leaf
            .request(request, |msg| match msg {
                KvaserMessage::SoftwareInfo { max_outstanding_tx, .. } => Some(max_outstanding_tx),
                _ => None,
            })
            .await?;
        Ok(leaf)
    }

    /// Return information on the adapter, such as its model and serial number.
    ///
    /// # Errors
    ///
    /// [`Error::Timeout`] if the device does not respond within one second, [`Error::IoError`] if
    /// the request can't be sent, and [`Error::DeviceClosed`] if the device goes.
    pub async fn card_info(&mut self) -> Result<CardInfo, Error> {
        let request = KvaserMessage::GetCardInfo { transaction: 0x22, level: 0 };
        self.request(request, |msg| match msg {
            KvaserMessage::CardInfo(info) => Some(info),
            _ => None,
        })
        .await
    }

    /// The maximum number of transmit messages the device can have awaiting acknowledgement.
    #[must_use]
    pub fn max_outstanding_tx(&self) -> u16 {
        self.max_outstanding_tx
    }

    /// Send a request and wait for the first message accepted by `response`, skipping any others.
    async fn request<T>(&mut self, request: KvaserMessage, mut response: impl FnMut(KvaserMessage) -> Option<T>) -> Result<T, Error> {
        self.sink.send(request).await?;
        let wait = async {
            while let Some(msg) = self.stream.next().await {
                if let Some(value) = response(msg?) {
                    return Ok(value);
                }
            }
            Err(Error::DeviceClosed)
        };
        tokio::time::timeout(RESPONSE_TIMEOUT, wait).await.map_err(|_| Error::Timeout)?
    }

    /// Set the CAN bus parameters.
    ///
    /// # Errors
    ///
    /// [`Error::IoError`] if the request can't be sent.
    pub async fn set_bus_params(&mut self, bit_rate: u32, tseg1: u8, tseg2: u8, sjw: u8, no_samp: u8) -> Result<(), Error> {
        let request = KvaserMessage::SetBusParams {
            transaction: 0x10,
            channel: 0,
            bit_rate,
            tseg1,
            tseg2,
            sjw,
            no_samp,
        };
        self.sink.send(request).await.map_err(Into::into)
    }

    /// Start the device and go on-bus.
    ///
    /// # Errors
    ///
    /// [`Error::IoError`] if the requests can't be sent.
    pub async fn start(&mut self) -> Result<(), Error> {
        self.sink.feed(KvaserMessage::SetDriverMode { transaction: 0x15, channel: 0, mode: 1 }).await?;
        self.sink.feed(KvaserMessage::StartChip { transaction: 0x22, channel: 0 }).await?;
        self.sink.flush().await?;
        Ok(())
    }

    /// Returns CAN HAL async channels for transmitting and receiving [`CanFrame`] messages.
    ///
    /// The receive timestamp is provided by the adapter hardware
    /// and is expressed in adapter clock ticks (e.g. 1/24MHz for a Leaf Light V2).
    /// It is **not tied** to Rust's monotonic system clock ([`std::time::Instant`]) and may drift.
    ///
    /// Transmission is flow controlled: [`AsyncTransmit::transmit`] waits while
    /// [`max_outstanding_tx`](Self::max_outstanding_tx) messages are awaiting acknowledgement by the device.
    /// A background task processes received messages so acknowledgements are handled even if the
    /// receive channel is not polled. Up to 1024 received frames are queued, after which new frames are dropped.
    ///
    /// Both channels implement [`BusStatus`]: the bus state as the device last reported it, in its chip state
    /// and CAN error event messages, and error active until it reports. Their error counters are
    /// [`Error::Unsupported`]: a Leaf Light v2 reports both as 0 even when error passive.
    /// The device sends error frames but not its state when errors happen, nor when the state improves, so
    /// while it reports error frames, or its last report was anything but error active with both counters at 0,
    /// it is asked for its state every 250 ms.
    ///
    /// # Panics
    /// Panics if called outside a Tokio runtime.
    #[must_use]
    pub fn channels(self) -> (impl AsyncTransmit<Error = Error> + BusStatus<Error = Error>, impl AsyncReceive<Error = Error, Timestamp = u64> + BusStatus<Error = Error>) {
        let (transmit, receive, task) = flow_controlled(self.sink, self.stream, self.max_outstanding_tx);
        tokio::spawn(task);
        (transmit, receive)
    }

    /// Returns a channel with can-hal's confirmed transmission: see [`ConfirmedChannel`].
    ///
    /// # Panics
    /// Panics if called outside a Tokio runtime.
    #[must_use]
    pub fn confirmed(self) -> ConfirmedChannel {
        ConfirmedChannel::spawn(self.sink, self.stream, self.max_outstanding_tx)
    }

    /// Return write and read USB endpoints for interacting with the device at a low level.
    ///
    /// Any data buffered by the codec (unsent writes or partially decoded reads) is discarded.
    #[must_use]
    pub fn endpoints(self) -> (EndpointWrite<Bulk>, EndpointRead<Bulk>) {
        (self.sink.into_inner(), self.stream.into_inner())
    }
}

type ReceiveResult = Result<Timestamped<CanFrame, u64>, Error>;

/// Create flow-controlled transmit and receive channels, and the task that processes received messages.
fn flow_controlled<Si, St>(sink: Si, stream: St, max_outstanding_tx: u16) -> (TransmitChannel<Si>, ReceiveChannel, impl Future<Output = ()> + Send + 'static)
where
    Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin + Send + 'static,
    St: Stream<Item = Result<KvaserMessage, std::io::Error>> + Unpin + Send + 'static,
{
    // Transaction ids are a u8 so at most 256 messages can be distinguished.
    let max_outstanding_tx = (max_outstanding_tx as usize).clamp(1, 256);
    let transmitter = Arc::new(Transmitter {
        sink: tokio::sync::Mutex::new(sink),
        permits: Semaphore::new(max_outstanding_tx),
        outstanding: std::sync::Mutex::new(Outstanding::default()),
    });
    let (frames, received) = mpsc::channel(RECEIVE_QUEUE_LEN);
    let (transmit_open, transmit_closed) = mpsc::channel(1);
    let bus = Arc::new(Bus::default());
    let task = process_received(stream, transmitter.clone(), bus.clone(), frames, transmit_closed);
    (
        TransmitChannel {
            transmitter,
            bus: bus.clone(),
            _open: transmit_open,
        },
        ReceiveChannel { received, bus },
        task,
    )
}

/// Process received messages, handling acknowledgements and queuing frames for the [`ReceiveChannel`].
///
/// Frames are dropped when the queue is full so that acknowledgements are still processed if the application is not receiving.
/// Returns when the stream ends, or both channels have been dropped (`transmit_closed` completes when the [`TransmitChannel`] is dropped).
async fn process_received<Si, St>(mut stream: St, transmitter: Arc<Transmitter<Si>>, bus: Arc<Bus>, frames: mpsc::Sender<ReceiveResult>, mut transmit_closed: mpsc::Receiver<()>)
where
    Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin + Send,
    St: Stream<Item = Result<KvaserMessage, std::io::Error>> + Unpin,
{
    let mut poll = tokio::time::interval(STATE_POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut errors_seen = false;
    loop {
        let result = tokio::select! {
            result = stream.next() => match result {
                Some(result) => result,
                None => break,
            },
            _ = poll.tick() => {
                if errors_seen || bus.get() != (BusState::ErrorActive, ErrorCounters { transmit: 0, receive: 0 }) {
                    errors_seen = false;
                    if let Err(e) = transmitter.request_chip_state().await {
                        warn!("Failed to ask for the chip state: {}", e);
                    }
                }
                continue;
            }
            _ = async {
                frames.closed().await;
                transmit_closed.recv().await
            } => break,
        };
        match result {
            Ok(KvaserMessage::TransmitAcknowledge { transaction, .. }) => transmitter.acknowledge(transaction),
            Ok(KvaserMessage::ChipState { tx_errors, rx_errors, bus_status: status, .. } | KvaserMessage::CanErrorEvent { tx_errors, rx_errors, bus_status: status, .. }) => {
                debug!("Bus status {:02X}, error counters {}/{}", status, tx_errors, rx_errors);
                bus.update(status, ErrorCounters { transmit: tx_errors, receive: rx_errors });
                if status & (bus_status::BUS_OFF | bus_status::BUS_RESET) != 0 {
                    // Messages waiting to be sent will not be acknowledged, so discard them.
                    warn!("Bus off (status {:02X})", status);
                    if let Err(e) = transmitter.discard_outstanding().await {
                        warn!("Failed to flush transmit queue: {}", e);
                    }
                }
            }
            Ok(KvaserMessage::ChipStopped { .. }) => {
                if let Err(e) = transmitter.discard_outstanding().await {
                    warn!("Failed to flush transmit queue: {}", e);
                }
            }
            Ok(msg) => {
                errors_seen |= is_error_frame(&msg);
                if let Some(frame) = received_frame(&msg)
                    && let Err(TrySendError::Full(_)) = frames.try_send(Ok(frame))
                {
                    warn!("Receive queue full, dropping frame");
                }
            }
            Err(e) => {
                _ = frames.try_send(Err(e.into()));
                break;
            }
        }
    }
    // No more acknowledgements will arrive, so fail any waiting transmits.
    transmitter.permits.close();
}

/// The bus state and error counters as the device last reported them. The counters aren't given out (see
/// [`KvaserLeaf::channels`]); a device that does report them is asked for its state until they are back at 0.
pub(crate) struct Bus(Mutex<(BusState, ErrorCounters)>);

impl Default for Bus {
    fn default() -> Self {
        Bus(Mutex::new((BusState::ErrorActive, ErrorCounters { transmit: 0, receive: 0 })))
    }
}

impl Bus {
    /// Keep the state a chip state or CAN error event reports. The device reports no error counters
    /// (0 even when error passive, on a Leaf Light v2 with firmware 4.23 and 4.33), so its state is
    /// what its status bits say, as Linux's driver and Kvaser's `CANlib` take them: never
    /// [`BusState::ErrorWarning`].
    pub(crate) fn update(&self, status: u8, counters: ErrorCounters) {
        let state = if status & (bus_status::BUS_OFF | bus_status::BUS_RESET) != 0 {
            BusState::BusOff
        } else if status & bus_status::BUS_PASSIVE != 0 {
            BusState::ErrorPassive
        } else {
            BusState::ErrorActive
        };
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = (state, counters);
    }

    pub(crate) fn get(&self) -> (BusState, ErrorCounters) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Transaction ids of messages awaiting acknowledgement.
#[derive(Default)]
struct Outstanding {
    transactions: HashSet<u8>,
    next: u8,
}

impl Outstanding {
    /// Allocate an unused transaction id.
    fn allocate(&mut self) -> u8 {
        while self.transactions.contains(&self.next) {
            self.next = self.next.wrapping_add(1);
        }
        let transaction = self.next;
        self.transactions.insert(transaction);
        self.next = self.next.wrapping_add(1);
        transaction
    }
}

/// Transmit state shared between the [`TransmitChannel`] and the task processing received messages.
struct Transmitter<Si> {
    /// The sink, locked while sending so that flushing the device queue is ordered with transmits.
    sink: tokio::sync::Mutex<Si>,
    /// Limits the messages awaiting acknowledgement to the maximum the device supports.
    permits: Semaphore,
    outstanding: std::sync::Mutex<Outstanding>,
}

impl<Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin + Send> Transmitter<Si> {
    async fn transmit(&self, frame: &CanFrame) -> Result<(), Error> {
        // Wait until the device can accept another message. The permit is returned when it is acknowledged.
        self.permits.acquire().await.map_err(|_| Error::DeviceClosed)?.forget();
        let mut sink = self.sink.lock().await;
        let transaction = self.outstanding.lock().unwrap().allocate();
        sink.send(transmit_message(frame, transaction)).await.inspect_err(|_| self.acknowledge(transaction)).map_err(Into::into)
    }

    /// Ask the device for its chip state, which it answers with a [`KvaserMessage::ChipState`].
    async fn request_chip_state(&self) -> Result<(), Error> {
        let mut sink = self.sink.lock().await;
        sink.send(KvaserMessage::GetChipState { transaction: 0, channel: 0 }).await.map_err(Into::into)
    }

    /// Release the permit for an acknowledged message. Acknowledgements for unknown transactions are ignored.
    fn acknowledge(&self, transaction: u8) {
        if self.outstanding.lock().unwrap().transactions.remove(&transaction) {
            self.permits.add_permits(1);
        }
    }

    /// Flush messages awaiting acknowledgement from the device and release their permits.
    async fn discard_outstanding(&self) -> Result<(), Error> {
        if self.outstanding.lock().unwrap().transactions.is_empty() {
            return Ok(());
        }
        // Hold the sink so no transmit is sent between the flush and clearing the outstanding transactions.
        let mut sink = self.sink.lock().await;
        let result = sink.send(KvaserMessage::FlushQueue { transaction: 0, channel: 0, flags: 0 }).await;
        let discarded = {
            let mut outstanding = self.outstanding.lock().unwrap();
            let discarded = outstanding.transactions.len();
            outstanding.transactions.clear();
            discarded
        };
        warn!("Discarded {} frames awaiting acknowledgement", discarded);
        self.permits.add_permits(discarded);
        result.map_err(Into::into)
    }
}

struct TransmitChannel<Si> {
    transmitter: Arc<Transmitter<Si>>,
    bus: Arc<Bus>,
    /// Closed when the channel is dropped, so the task processing received messages can stop.
    _open: mpsc::Sender<()>,
}

impl<Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin + Send> AsyncTransmit for TransmitChannel<Si> {
    type Error = Error;

    fn transmit(&mut self, frame: &CanFrame) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.transmitter.transmit(frame)
    }
}

impl<Si> BusStatus for TransmitChannel<Si> {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.bus.get().0)
    }

    /// [`Error::Unsupported`]: see [`KvaserLeaf::channels`].
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Err(Error::Unsupported)
    }
}

struct ReceiveChannel {
    received: mpsc::Receiver<ReceiveResult>,
    bus: Arc<Bus>,
}

impl ReceiveChannel {
    async fn receive(&mut self) -> ReceiveResult {
        self.received.recv().await.unwrap_or(Err(Error::DeviceClosed))
    }
}

impl BusStatus for ReceiveChannel {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.bus.get().0)
    }

    /// [`Error::Unsupported`]: see [`KvaserLeaf::channels`].
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Err(Error::Unsupported)
    }
}

/// The message that sends `frame`, to be acknowledged with `transaction`.
pub(crate) fn transmit_message(frame: &CanFrame, transaction: u8) -> KvaserMessage {
    let msg_flags = if frame.is_remote_frame() { flags::REMOTE_FRAME } else { 0 };
    let dlc = u8::try_from(frame.dlc()).expect("a classic DLC is at most 15");
    match frame.id() {
        CanId::Standard(id) => KvaserMessage::TransmitStandard(TransmitMessage::standard(0, transaction, id, frame.data(), msg_flags).with_dlc(dlc)),
        CanId::Extended(id) => KvaserMessage::TransmitExtended(TransmitMessage::extended(0, transaction, id, frame.data(), msg_flags).with_dlc(dlc)),
    }
}

/// Whether a message is an error frame, which the device sends for each error it sees.
pub(crate) fn is_error_frame(msg: &KvaserMessage) -> bool {
    let msg_flags = match msg {
        KvaserMessage::LogMessage { flags, .. } => *flags,
        KvaserMessage::ReceiveStandard(rx) | KvaserMessage::ReceiveExtended(rx) => rx.flags(),
        _ => return false,
    };
    msg_flags & flags::ERROR_FRAME != 0
}

/// Convert a received message to a CAN frame, data or remote, with its DLC as received.
///
/// Returns `None` for other messages, and for error frames.
pub(crate) fn received_frame(msg: &KvaserMessage) -> Option<Timestamped<CanFrame, u64>> {
    let (msg_flags, timestamp, id, dlc, data) = match msg {
        KvaserMessage::LogMessage { flags, timestamp, extended, id, dlc, data, .. } => {
            let id = if *extended { CanId::Extended(*id) } else { CanId::Standard((*id & 0x7ff) as u16) };
            (*flags, *timestamp, id, (*dlc).min(15), data.as_slice())
        }
        KvaserMessage::ReceiveStandard(rx) => (rx.flags(), rx.timestamp(), CanId::Standard(rx.standard_id()), rx.dlc(), rx.data()),
        KvaserMessage::ReceiveExtended(rx) => (rx.flags(), rx.timestamp(), CanId::Extended(rx.extended_id()), rx.dlc(), rx.data()),
        _ => {
            debug!("ReceiveChannel ignoring message: {:?}", msg);
            return None;
        }
    };
    if msg_flags & (flags::ERROR_FRAME | flags::OVERRUN | flags::NERR) != 0 {
        debug!("ReceiveChannel ignoring error frame (flags {:02X})", msg_flags);
        return None;
    }
    let dlc = usize::from(dlc);
    let frame = if msg_flags & flags::REMOTE_FRAME != 0 {
        CanFrame::new_remote(id, dlc)
    } else {
        // 9 to 15 mean 8 bytes.
        data.get(..dlc.min(8)).and_then(|data| CanFrame::new_with_dlc(id, data, dlc))
    };
    frame.map(|frame| Timestamped::new(frame, timestamp))
}

impl AsyncReceive for ReceiveChannel {
    type Error = Error;
    type Timestamp = u64;

    fn receive(&mut self) -> impl Future<Output = Result<Timestamped<CanFrame, Self::Timestamp>, Self::Error>> + Send {
        self.receive()
    }
}

impl Sink<KvaserMessage> for KvaserLeaf {
    type Error = Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().sink.poll_ready_unpin(cx).map_err(Into::into)
    }

    fn start_send(self: Pin<&mut Self>, item: KvaserMessage) -> Result<(), Self::Error> {
        self.get_mut().sink.start_send_unpin(item).map_err(Into::into)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().sink.poll_flush_unpin(cx).map_err(Into::into)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.get_mut().sink.poll_close_unpin(cx).map_err(Into::into)
    }
}

impl Stream for KvaserLeaf {
    type Item = Result<KvaserMessage, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().stream.poll_next_unpin(cx).map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_message(flags: u8, extended: bool, id: u32, dlc: u8) -> KvaserMessage {
        KvaserMessage::LogMessage {
            channel: 0,
            flags,
            timestamp: 42,
            dlc,
            time_offset: 0,
            id,
            extended,
            data: vec![1, 2, 3, 4, 5, 6, 7, 8],
        }
    }

    #[test]
    fn test_received_frame() {
        let frame = received_frame(&log_message(0, false, 0x123, 3)).unwrap();
        assert_eq!(*frame.timestamp(), 42);
        assert_eq!(frame.frame().id(), CanId::Standard(0x123));
        assert_eq!(frame.frame().data(), &[1, 2, 3]);

        let frame = received_frame(&log_message(0, true, 0x12345, 8)).unwrap();
        assert_eq!(frame.frame().id(), CanId::Extended(0x12345));
    }

    #[test]
    fn test_received_frame_dlc_over_8() {
        let frame = received_frame(&log_message(0, false, 0x123, 15)).unwrap();
        assert_eq!(frame.frame().data(), &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(frame.frame().dlc(), 15);
    }

    #[test]
    fn test_received_remote_frame() {
        let frame = received_frame(&log_message(flags::REMOTE_FRAME, true, 0x12345, 3)).unwrap();
        assert_eq!(*frame.frame(), CanFrame::new_remote(CanId::Extended(0x12345), 3).unwrap());
    }

    #[tokio::test]
    async fn test_transmit_remote_and_long_dlc() {
        use deku::DekuContainerWrite;
        let (mut tx, _rx, messages, mut sent) = test_channels(2);
        tx.transmit(&CanFrame::new_remote(CanId::Standard(0x123), 4).unwrap()).await.unwrap();
        tx.transmit(&CanFrame::new_with_dlc(CanId::Extended(0x12345), &[1; 8], 12).unwrap()).await.unwrap();
        messages.unbounded_send(ack(0)).unwrap();
        // The message bytes: the id, channel, transaction, 14 bytes of identifier, DLC and data, a pad byte, and the flags.
        let Some(remote) = sent.next().await else { panic!("a message") };
        let remote = remote.to_bytes().unwrap();
        assert_eq!((remote[8], remote[18]), (4, flags::REMOTE_FRAME));
        let Some(long) = sent.next().await else { panic!("a message") };
        let long = long.to_bytes().unwrap();
        assert_eq!((long[8], long[18], &long[9..17]), (12, 0, &[1u8; 8][..]));
    }

    type Messages = futures::channel::mpsc::UnboundedSender<Result<KvaserMessage, std::io::Error>>;

    /// Create flow-controlled channels over in-memory queues, returning the channels,
    /// a sender to inject received messages and a receiver for transmitted messages.
    fn test_channels(max_outstanding_tx: u16) -> (impl AsyncTransmit<Error = Error> + BusStatus<Error = Error>, ReceiveChannel, Messages, futures::channel::mpsc::UnboundedReceiver<KvaserMessage>) {
        let (sink, sent) = futures::channel::mpsc::unbounded();
        let sink = sink.sink_map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        let (messages, stream) = futures::channel::mpsc::unbounded();
        let (tx, rx, task) = flow_controlled(sink, stream, max_outstanding_tx);
        tokio::spawn(task);
        (tx, rx, messages, sent)
    }

    #[expect(clippy::unnecessary_wraps, reason = "as the stream of messages carries it")]
    fn ack(transaction: u8) -> Result<KvaserMessage, std::io::Error> {
        Ok(KvaserMessage::TransmitAcknowledge { channel: 0, transaction, data: vec![] })
    }

    #[expect(clippy::unnecessary_wraps, reason = "as the stream of messages carries it")]
    fn chip_state(bus_status: u8) -> Result<KvaserMessage, std::io::Error> {
        Ok(KvaserMessage::ChipState {
            transaction: 0,
            channel: 0,
            timestamp: 0,
            tx_errors: 0,
            rx_errors: 0,
            bus_status,
        })
    }

    #[expect(clippy::unnecessary_wraps, reason = "as the stream of messages carries it")]
    fn error_event(tx_errors: u8, rx_errors: u8, bus_status: u8) -> Result<KvaserMessage, std::io::Error> {
        Ok(KvaserMessage::CanErrorEvent {
            transaction: 0,
            flags: 0,
            timestamp: 0,
            channel: 0,
            tx_errors,
            rx_errors,
            bus_status,
            error_factor: 0,
        })
    }

    #[tokio::test]
    async fn test_errors_bring_chip_state_requests() {
        async fn next(sent: &mut futures::channel::mpsc::UnboundedReceiver<KvaserMessage>) -> Result<Option<KvaserMessage>, tokio::time::error::Elapsed> {
            tokio::time::timeout(STATE_POLL * 2, sent.next()).await
        }
        let (_tx, rx, messages, mut sent) = test_channels(1);
        assert!(next(&mut sent).await.is_err(), "nothing asked on a healthy bus");

        messages.unbounded_send(Ok(log_message(flags::ERROR_FRAME, false, 0, 0))).unwrap();
        assert!(matches!(next(&mut sent).await, Ok(Some(KvaserMessage::GetChipState { .. }))), "an error frame brings a request");
        messages.unbounded_send(error_event(128, 0, bus_status::BUS_ERROR | bus_status::BUS_PASSIVE)).unwrap();
        assert!(matches!(next(&mut sent).await, Ok(Some(KvaserMessage::GetChipState { .. }))), "asked again while passive");

        messages.unbounded_send(chip_state(0)).unwrap();
        tokio::time::timeout(WAIT, async {
            while rx.bus_state().unwrap() != BusState::ErrorActive {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // A request may have gone just before the answer was taken; then no more.
        _ = next(&mut sent).await;
        assert!(next(&mut sent).await.is_err(), "no requests once active with counters at 0");
    }

    #[tokio::test]
    async fn test_bus_status_as_reported() {
        let (tx, rx, messages, _sent) = test_channels(1);
        assert_eq!((tx.bus_state().unwrap(), rx.bus_state().unwrap()), (BusState::ErrorActive, BusState::ErrorActive));
        assert!(matches!(tx.error_counters(), Err(Error::Unsupported)));
        assert!(matches!(rx.error_counters(), Err(Error::Unsupported)));
        // Each report replaces the last; the receive task takes them in order, so wait for the last to land.
        // Each state differs from the one before, so that its arrival can be seen.
        let reports = [
            (error_event(100, 3, bus_status::BUS_ERROR | bus_status::BUS_PASSIVE), BusState::ErrorPassive),
            (error_event(255, 0, bus_status::BUS_OFF), BusState::BusOff),
            (error_event(5, 1, bus_status::BUS_ERROR), BusState::ErrorActive),
            (chip_state(bus_status::BUS_RESET), BusState::BusOff),
        ];
        for (report, state) in reports {
            messages.unbounded_send(report).unwrap();
            tokio::time::timeout(WAIT, async {
                while (rx.bus_state().unwrap(), tx.bus_state().unwrap()) != (state, state) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the report should be kept");
        }
    }

    /// Returns the transaction id of a transmitted message.
    fn transaction(msg: Option<KvaserMessage>) -> u8 {
        match msg {
            Some(KvaserMessage::TransmitStandard(msg) | KvaserMessage::TransmitExtended(msg)) => msg.transaction(),
            other => panic!("expected a transmit message, got {other:?}"),
        }
    }

    const WAIT: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn test_transmit_waits_for_acknowledge() {
        let (mut tx, _rx, messages, sent) = test_channels(2);
        let frame = CanFrame::new(CanId::Standard(0x123), b"data").unwrap();
        tx.transmit(&frame).await.unwrap();
        tx.transmit(&frame).await.unwrap();
        assert!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.is_err(), "third transmit should wait");

        messages.unbounded_send(ack(0)).unwrap();
        tokio::time::timeout(WAIT, tx.transmit(&frame)).await.expect("transmit should proceed after acknowledge").unwrap();

        let transactions: Vec<_> = sent.take(3).map(|msg| transaction(Some(msg))).collect().await;
        assert_eq!(transactions, [0, 1, 2]);
    }

    #[tokio::test]
    async fn test_dropping_channels_releases_device() {
        let (tx, rx, _messages, sent) = test_channels(1);
        drop(rx);
        drop(tx);
        // The sink is dropped once the task processing received messages stops.
        let sent: Vec<_> = tokio::time::timeout(WAIT, sent.collect()).await.expect("task should stop when channels are dropped");
        assert!(sent.is_empty());
    }

    #[tokio::test]
    async fn test_unknown_and_duplicate_acknowledge_ignored() {
        let (mut tx, _rx, messages, _sent) = test_channels(1);
        let frame = CanFrame::new(CanId::Standard(0x123), b"data").unwrap();
        tx.transmit(&frame).await.unwrap();
        messages.unbounded_send(ack(5)).unwrap();
        assert!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.is_err(), "unknown acknowledge should not release");

        messages.unbounded_send(ack(0)).unwrap();
        messages.unbounded_send(ack(0)).unwrap();
        tokio::time::timeout(WAIT, tx.transmit(&frame)).await.unwrap().unwrap();
        assert!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.is_err(), "duplicate acknowledge should not release");
    }

    #[tokio::test]
    async fn test_bus_off_discards_outstanding() {
        let (mut tx, _rx, messages, sent) = test_channels(1);
        // The requests for the chip state that the passive state brings aren't this test's.
        let mut sent = sent.filter(|msg| futures::future::ready(!matches!(msg, KvaserMessage::GetChipState { .. })));
        let frame = CanFrame::new(CanId::Standard(0x123), b"data").unwrap();
        tx.transmit(&frame).await.unwrap();
        assert_eq!(transaction(sent.next().await), 0);

        // Error passive does not discard.
        messages.unbounded_send(chip_state(bus_status::BUS_PASSIVE)).unwrap();
        assert!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.is_err());

        // Bus off flushes the device queue, then transmits can continue.
        messages.unbounded_send(chip_state(bus_status::BUS_OFF)).unwrap();
        tokio::time::timeout(WAIT, tx.transmit(&frame)).await.expect("transmit should proceed after bus off").unwrap();
        assert!(matches!(sent.next().await, Some(KvaserMessage::FlushQueue { .. })));
        assert_eq!(transaction(sent.next().await), 1);

        // A late acknowledgement for the discarded message does not release a permit.
        messages.unbounded_send(ack(0)).unwrap();
        assert!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.is_err());
    }

    #[test]
    fn test_allocate_skips_outstanding() {
        let mut outstanding = Outstanding {
            transactions: HashSet::from([1, 2]),
            next: 255,
        };
        assert_eq!(outstanding.allocate(), 255);
        assert_eq!(outstanding.allocate(), 0);
        assert_eq!(outstanding.allocate(), 3);
    }

    #[tokio::test]
    async fn test_full_receive_queue_does_not_block_acknowledge() {
        let (mut tx, mut rx, messages, _sent) = test_channels(1);
        let frame = CanFrame::new(CanId::Standard(0x123), b"data").unwrap();
        tx.transmit(&frame).await.unwrap();
        for _ in 0..RECEIVE_QUEUE_LEN + 10 {
            messages.unbounded_send(Ok(log_message(0, false, 0x123, 3))).unwrap();
        }
        messages.unbounded_send(ack(0)).unwrap();
        tokio::time::timeout(WAIT, tx.transmit(&frame)).await.expect("transmit should proceed after acknowledge").unwrap();

        // The queue holds the frames received before it filled.
        drop(messages);
        let mut received = 0;
        while rx.receive().await.is_ok() {
            received += 1;
        }
        assert_eq!(received, RECEIVE_QUEUE_LEN);
    }

    #[tokio::test]
    async fn test_stream_end_closes_channels() {
        let (mut tx, mut rx, messages, _sent) = test_channels(1);
        let frame = CanFrame::new(CanId::Standard(0x123), b"data").unwrap();
        tx.transmit(&frame).await.unwrap();
        messages.unbounded_send(Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))).unwrap();

        assert!(matches!(tokio::time::timeout(WAIT, tx.transmit(&frame)).await.unwrap(), Err(Error::DeviceClosed)));
        assert!(matches!(rx.receive().await, Err(Error::IoError(_))));
        assert!(matches!(rx.receive().await, Err(Error::DeviceClosed)));
    }

    #[test]
    fn test_received_frame_skips_errors() {
        assert!(received_frame(&log_message(flags::ERROR_FRAME, false, 0x123, 3)).is_none());
        assert!(received_frame(&log_message(flags::OVERRUN, false, 0x123, 3)).is_none());
        assert!(received_frame(&KvaserMessage::ResetCard { transaction: 0 }).is_none());
    }
}
