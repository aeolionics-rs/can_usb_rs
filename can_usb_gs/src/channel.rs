//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! A started channel: frames out on bulk OUT, and on bulk IN the frames
//! received, the echoes of frames sent and error frames.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use can_hal::async_channel::{AsyncReceive, AsyncReceiveFd, AsyncTransmit, AsyncTransmitFd};
use can_hal::{BusErrorKind, BusState, BusStatus, CanFdFrame, CanFrame, CanId, ErrorCounters, Frame, SamplePoint, Timestamped, TransmitId};
use gs_usb_protocol::{AbortRequest, ECHO_ID_RX, FD_TS_LEN, HostFrame, Request, can_err, can_id, fd_len, feature, frame_flag, tx_failed};
use nusb::transfer::{Buffer, Bulk, In, Out, TransferError};
use nusb::{Endpoint, Interface, MaybeFuture};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::Error;
use crate::confirmed::{KEEP_FOR_REPORTS, KEEP_FOR_STATE};

/// How many frames may be sent and not yet echoed, as Linux's `gs_usb`
/// allows.
pub const ECHO_SLOTS: usize = 10;

/// How many events wait for the [`Receiver`] before more are dropped.
const RECEIVE_QUEUE_LEN: usize = 1024;

/// How many bulk IN transfers are kept submitted.
const IN_TRANSFERS: usize = 8;

/// How long bulk IN must stay quiet, after a reset, for what came to be all
/// the device had queued from before.
const DRAIN_QUIET: Duration = Duration::from_millis(20);

/// How a channel is to be started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools, reason = "independent mode flags, as gs_usb's own")]
pub struct Settings {
    pub(crate) bitrate: u32,
    pub(crate) sample_point: SamplePoint,
    pub(crate) data: Option<(u32, SamplePoint)>,
    pub(crate) listen_only: bool,
    pub(crate) loopback: bool,
    pub(crate) one_shot: bool,
    pub(crate) bus_errors: bool,
}

impl Settings {
    /// Classic CAN at `bitrate`, sampled at can-hal's default (70%).
    #[must_use]
    pub const fn new(bitrate: u32) -> Self {
        Self {
            bitrate,
            sample_point: SamplePoint::NOMINAL_DEFAULT,
            data: None,
            listen_only: false,
            loopback: false,
            one_shot: false,
            bus_errors: false,
        }
    }

    /// The nominal sample point (NMEA 2000 and J1939 use 87.5%).
    #[must_use]
    pub const fn with_sample_point(mut self, sample_point: SamplePoint) -> Self {
        self.sample_point = sample_point;
        self
    }

    /// CAN FD, with this data bit rate, sampled at can-hal's default (80%).
    #[must_use]
    pub const fn with_data(self, bitrate: u32) -> Self {
        self.with_data_sample_point(bitrate, SamplePoint::DATA_DEFAULT)
    }

    /// CAN FD, with this data bit rate and sample point.
    #[must_use]
    pub const fn with_data_sample_point(mut self, bitrate: u32, sample_point: SamplePoint) -> Self {
        self.data = Some((bitrate, sample_point));
        self
    }

    /// Never transmit or acknowledge.
    #[must_use]
    pub const fn listen_only(mut self) -> Self {
        self.listen_only = true;
        self
    }

    /// Receive the frames sent, inside the controller.
    #[must_use]
    pub const fn loopback(mut self) -> Self {
        self.loopback = true;
        self
    }

    /// One attempt per frame, with no retransmission.
    #[must_use]
    pub const fn one_shot(mut self) -> Self {
        self.one_shot = true;
        self
    }

    /// Error frames for each bus error, not only for state changes.
    #[must_use]
    pub const fn bus_errors(mut self) -> Self {
        self.bus_errors = true;
        self
    }
}

/// When a frame was on the bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timestamp {
    device_micros: Option<u64>,
    received: Instant,
}

impl Timestamp {
    /// A timestamp for tests: no device time, received now.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self { device_micros: None, received: Instant::now() }
    }

    /// The device's microsecond timer at the frame, extended past its 32-bit
    /// wrap, if the device stamps frames. Its zero is the device's, and its
    /// rate the device's clock, which may drift from the host's.
    #[must_use]
    pub const fn device_micros(&self) -> Option<u64> {
        self.device_micros
    }

    /// When the host read the frame from USB.
    #[must_use]
    pub const fn received(&self) -> Instant {
        self.received
    }
}

/// An error frame from the device, as Linux's `linux/can/error.h` describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorFrame {
    /// The error classes ([`can_err`]'s identifier bits).
    pub class: u32,
    /// The details, by class.
    pub data: [u8; 8],
    /// When.
    pub timestamp: Timestamp,
}

/// What a [`Receiver`] gets.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Event {
    /// A frame from the bus: data or remote, classic or FD.
    Received(Timestamped<Frame, Timestamp>),
    /// A change of bus state or a bus error.
    Error(ErrorFrame),
}

/// Why a frame was not sent, as a device with transmit confirmation
/// ([`feature::TX_CONFIRMATION`], ferrocan's) says on its echo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TxFailure {
    /// Given up after a single-shot attempt failed, the device not saying
    /// why.
    GaveUp,
    /// Dropped on going bus-off.
    BusOff,
    /// Aborted ([`Transmitter::abort`]) before its transmission started.
    Aborted,
    /// Aborted, but the device can't say whether it was sent first.
    AbortedUnconfirmed,
    /// The controller's report was lost: it may have been sent.
    Unconfirmed,
    /// Given up after a single-shot attempt lost arbitration.
    LostArbitration,
    /// Given up after a single-shot attempt failed on an error (no
    /// acknowledgement, say).
    TxError,
    /// A reason this driver doesn't know.
    Other(u8),
}

impl TxFailure {
    fn from_code(code: u8) -> Self {
        match code {
            tx_failed::GAVE_UP => Self::GaveUp,
            tx_failed::BUS_OFF => Self::BusOff,
            tx_failed::ABORTED => Self::Aborted,
            tx_failed::ABORTED_UNCONFIRMED => Self::AbortedUnconfirmed,
            tx_failed::UNCONFIRMED => Self::Unconfirmed,
            tx_failed::LOST_ARBITRATION => Self::LostArbitration,
            tx_failed::TX_ERROR => Self::TxError,
            other => Self::Other(other),
        }
    }
}

impl std::fmt::Display for TxFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GaveUp => write!(f, "given up after a single-shot attempt"),
            Self::BusOff => write!(f, "dropped on going bus-off"),
            Self::Aborted => write!(f, "aborted"),
            Self::AbortedUnconfirmed => write!(f, "aborted; it may have been sent"),
            Self::Unconfirmed => write!(f, "its report was lost; it may have been sent"),
            Self::LostArbitration => write!(f, "lost arbitration on its single-shot attempt"),
            Self::TxError => write!(f, "an error on its single-shot attempt"),
            Self::Other(code) => write!(f, "reason {code}"),
        }
    }
}

/// A frame sent and not yet echoed. Its permit holds the slot; while an
/// abort of it is being asked for, the slot stays held after the echo, so
/// that no other frame takes its `echo_id` before the device has the
/// request.
pub(crate) struct Slot {
    _permit: OwnedSemaphorePermit,
    /// Which frame: one sent after it may take the slot once it is free.
    pub(crate) seq: u64,
    /// How many frames went to the device with this slot's `echo_id`
    /// before it, for its abort ([`AbortRequest::count`]).
    pub(crate) count: u32,
    /// Taken by its echo.
    pub(crate) done: Option<Done>,
    pub(crate) aborting: bool,
}

/// Who learns how a frame's transmission ended.
pub(crate) enum Done {
    /// A [`Confirmation`].
    Future(oneshot::Sender<Result<Timestamp, TxFailure>>),
    /// A [`ConfirmedChannel`](crate::ConfirmedChannel)'s events, by the id
    /// it gave the frame.
    Confirmed(TransmitId),
}

impl Slot {
    pub(crate) fn new(permit: OwnedSemaphorePermit, seq: u64, done: Done) -> Self {
        Self {
            _permit: permit,
            seq,
            count: 0,
            done: Some(done),
            aborting: false,
        }
    }
}

/// A slot held while an abort of its frame is asked for; dropped, it lets
/// the slot go if the frame was echoed meanwhile, or else stops holding it.
struct Aborting<'a> {
    shared: &'a Shared,
    index: usize,
    seq: u64,
}

impl Drop for Aborting<'_> {
    fn drop(&mut self) {
        let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = slots.get_mut(self.index)
            && let Some(slot) = entry.as_mut()
            && slot.seq == self.seq
        {
            if slot.done.is_none() {
                *entry = None;
            } else {
                slot.aborting = false;
            }
        }
    }
}

/// What the reader, [`Transmitter`] and [`Receiver`] share.
pub(crate) struct Shared {
    bus: Mutex<(BusState, ErrorCounters)>,
    /// One permit per free slot; closed once the reader has stopped.
    pub(crate) permits: Arc<Semaphore>,
    pub(crate) slots: Mutex<Vec<Option<Slot>>>,
    pub(crate) dropped: AtomicU64,
    overflows: AtomicU64,
    /// The frames sent so far, to tell one slot's frames apart.
    pub(crate) sent: AtomicU64,
    /// Per slot, the frames that went to the device with its `echo_id`,
    /// changed with `slots` locked.
    pub(crate) sent_by_slot: [AtomicU32; ECHO_SLOTS],
    /// Whether the channel was started with transmit confirmation, so that
    /// echoes say when a frame wasn't sent.
    pub(crate) tx_confirmation: bool,
    /// Whether an error counter is at the warning level (96) or above, as
    /// the device's error frames last said.
    warning: AtomicBool,
    /// A confirmed channel's transmissions whose reports the reader couldn't
    /// queue: the channel reports them [`Failure::Unconfirmed`](can_hal::Failure::Unconfirmed).
    pub(crate) lost: Mutex<Vec<TransmitId>>,
    /// The events a confirmed channel's reader has queued and the channel
    /// hasn't taken: never fewer than wait in the queue.
    pub(crate) queued: AtomicUsize,
    /// Signalled once something more is ready for a confirmed channel (an
    /// event queued, a report lost), and once the reader has stopped.
    pub(crate) arrived: Notify,
    /// A confirmed channel's running counts, kept by the reader.
    pub(crate) counts: Counts,
}

/// The counts behind a confirmed channel's
/// [`Statistics`](can_hal::Statistics).
#[derive(Default)]
pub(crate) struct Counts {
    /// Frames received.
    pub(crate) rx_frames: AtomicU64,
    /// Frames received and dropped, as the queue was full.
    pub(crate) rx_dropped: AtomicU64,
    /// Frames the device echoed as sent.
    pub(crate) tx_frames: AtomicU64,
    /// Frames given up: echoed as not sent (aborts aside), or not taken by
    /// the device.
    pub(crate) tx_failed: AtomicU64,
    /// Bus errors the device reported.
    pub(crate) bus_errors: AtomicU64,
}

impl Shared {
    pub(crate) fn new(tx_confirmation: bool) -> Self {
        Self {
            bus: Mutex::new((BusState::ErrorActive, ErrorCounters { transmit: 0, receive: 0 })),
            permits: Arc::new(Semaphore::new(ECHO_SLOTS)),
            slots: Mutex::new((0..ECHO_SLOTS).map(|_| None).collect()),
            dropped: AtomicU64::new(0),
            overflows: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            sent_by_slot: std::array::from_fn(|_| AtomicU32::new(0)),
            tx_confirmation,
            warning: AtomicBool::new(false),
            lost: Mutex::new(Vec::new()),
            queued: AtomicUsize::new(0),
            arrived: Notify::new(),
            counts: Counts::default(),
        }
    }

    /// The times the device flagged a frame as coming after frames it lost.
    pub(crate) fn overflows(&self) -> u64 {
        self.overflows.load(Ordering::Relaxed)
    }

    pub(crate) fn bus(&self) -> (BusState, ErrorCounters) {
        *self.bus.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// No more echoes will come: senders waiting for a slot, and frames
    /// waiting for their echo, get [`Error::Stopped`]. Closing before
    /// clearing means a slot taken after the clear sees the close. A
    /// confirmed channel waiting for an event is woken, to find the queue
    /// closed.
    fn stop(&self) {
        self.permits.close();
        self.slots.lock().unwrap_or_else(PoisonError::into_inner).iter_mut().for_each(|slot| *slot = None);
        self.arrived.notify_one();
    }
}

/// Stops the channel when both halves are gone.
pub(crate) struct Guard {
    pub(crate) interface: Interface,
    pub(crate) index: u16,
    pub(crate) channel: u8,
    pub(crate) reader: JoinHandle<()>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.reader.abort();
        let mut buf = [0; 8];
        let reset = gs_usb_protocol::DeviceMode { mode: gs_usb_protocol::mode::RESET, flags: 0 };
        let request = crate::control_out_request(gs_usb_protocol::Request::Mode, self.channel.into(), self.index, reset.encode(&mut buf));
        if let Err(e) = self.interface.control_out(request, crate::CONTROL_TIMEOUT).wait() {
            debug!("gs_usb: reset on stop failed: {e}");
        }
    }
}

/// Sends frames on a started channel.
pub struct Transmitter {
    out: Endpoint<Bulk, Out>,
    channel: u8,
    fd: bool,
    listen_only: bool,
    shared: Arc<Shared>,
    /// Keeps the channel started; and the interface, for aborts.
    guard: Arc<Guard>,
    /// The slots of the OUT transfers not yet completed, in submission
    /// order: a [`send`](Self::send) dropped while it waited leaves its own
    /// to the next.
    submitted: VecDeque<(usize, u64)>,
}

/// A frame's echo, which resolves with the echo's [`Timestamp`].
///
/// What the echo means is the firmware's choice. A device with transmit
/// confirmation ([`feature::TX_CONFIRMATION`], ferrocan's; see
/// [`Transmitter::confirms_transmission`]) echoes a frame once the controller
/// reports it done: the timestamp is its time on the bus, and a frame not
/// sent resolves to [`Error::TxFailed`] with the reason. candleLight echoes
/// as soon as the frame is queued in the controller, so the timestamp is the
/// time it was queued, and a frame lost after that (on bus-off, say) is
/// still confirmed.
///
/// Until it is echoed the frame holds one of the [`ECHO_SLOTS`]. A frame that
/// can't get onto the bus (no other node acknowledges it, or it keeps losing
/// arbitration) is retried by the controller and not echoed, so this can wait
/// indefinitely: time it out if that matters, and withdraw it with
/// [`Transmitter::abort`] on a device with transmit confirmation. The
/// `gs_usb` protocol itself has no request to take back one frame; only a
/// mode reset (stopping the channel) drops them, all at once.
#[must_use = "a confirmation does nothing unless awaited"]
pub struct Confirmation {
    receiver: oneshot::Receiver<Result<Timestamp, TxFailure>>,
    echo_id: u32,
    seq: u64,
}

impl Future for Confirmation {
    type Output = Result<Timestamp, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.receiver).poll(cx).map(|result| match result {
            Ok(Ok(timestamp)) => Ok(timestamp),
            Ok(Err(failure)) => Err(Error::TxFailed(failure)),
            Err(_) => Err(Error::Stopped),
        })
    }
}

impl Transmitter {
    /// Whether the device confirms transmissions
    /// ([`feature::TX_CONFIRMATION`]): a [`Confirmation`] then means the
    /// frame was acknowledged on the bus, and a frame not sent fails with
    /// [`Error::TxFailed`]. Otherwise it may only mean the frame was queued.
    #[must_use]
    pub fn confirms_transmission(&self) -> bool {
        self.shared.tx_confirmation
    }

    /// Sends `frame`, waiting while [`ECHO_SLOTS`] frames are unconfirmed
    /// and then for the device to take it. Await the [`Confirmation`] for
    /// its echo, or drop it.
    ///
    /// It can be dropped, under a timeout say, while it waits (the device
    /// stops taking frames while its own queue is full, as on a bus where
    /// nothing acknowledges them). Dropped before the device took the
    /// frame, the frame may still be sent, with no confirmation to report
    /// it; the next send collects what is left of it.
    ///
    /// # Errors
    ///
    /// [`Error::NotFd`] for an FD frame on a classic channel,
    /// [`Error::ListenOnly`] on a listen-only one, [`Error::Stopped`] if the
    /// channel stopped or the device went away (also while waiting for a
    /// slot), and [`Error::Transfer`] if the device didn't take it.
    pub async fn send(&mut self, frame: &Frame) -> Result<Confirmation, Error> {
        if self.listen_only {
            return Err(Error::ListenOnly);
        }
        if matches!(frame, Frame::Fd(_)) && !self.fd {
            return Err(Error::NotFd);
        }
        let permit = self.shared.permits.clone().acquire_owned().await.map_err(|_| Error::Stopped)?;
        let (done, receiver) = oneshot::channel();
        let seq = self.shared.sent.fetch_add(1, Ordering::Relaxed);
        let echo_id = {
            let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
            if self.shared.permits.is_closed() {
                return Err(Error::Stopped);
            }
            let index = slots.iter().position(Option::is_none).ok_or(Error::Stopped)?;
            let mut slot = Slot::new(permit, seq, Done::Future(done));
            slot.count = self.shared.sent_by_slot[index].fetch_add(1, Ordering::Relaxed);
            slots[index] = Some(slot);
            index
        };
        let mut buf = [0; FD_TS_LEN];
        #[expect(clippy::cast_possible_truncation, reason = "fewer than ECHO_SLOTS (10)")]
        let bytes = to_host(frame, echo_id as u32, self.channel).encode(&mut buf);
        self.out.submit(Buffer::from(bytes));
        self.submitted.push_back((echo_id, seq));
        // Transfers complete in order: first any a dropped send left.
        loop {
            let completion = self.out.next_complete().await;
            let Some((index, sent)) = self.submitted.pop_front() else { continue };
            let ours = (index, sent) == (echo_id, seq);
            if let Err(e) = completion.status {
                // Never reached the device: its slot can go.
                let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
                if slots[index].as_ref().is_some_and(|slot| slot.seq == sent) {
                    slots[index] = None;
                    self.shared.sent_by_slot[index].fetch_sub(1, Ordering::Relaxed);
                }
                if ours {
                    return Err(Error::Transfer(e));
                }
                warn!("gs_usb: an earlier frame (slot {index}) didn't reach the device: {e}");
            }
            if ours {
                break;
            }
        }
        #[expect(clippy::cast_possible_truncation, reason = "fewer than ECHO_SLOTS (10)")]
        Ok(Confirmation { receiver, echo_id: echo_id as u32, seq })
    }

    /// Asks the device to withdraw the frame `confirmation` is for, if its
    /// transmission hasn't started ([`Request::Abort`], part of
    /// [`feature::TX_CONFIRMATION`]). The confirmation then says which
    /// happened: [`Error::TxFailed`] with [`TxFailure::Aborted`], or the
    /// frame was sent; a device that can't withdraw frames lets it run its
    /// course. A frame already confirmed is left alone. The frame's slot
    /// stays taken until the device has the request, so that its `echo_id`
    /// can't go to another frame first. It can be dropped while it waits:
    /// the slot is let go all the same.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] when the channel wasn't started with transmit
    /// confirmation, [`Error::Transfer`] if the request fails.
    pub async fn abort(&self, confirmation: &Confirmation) -> Result<(), Error> {
        if !self.shared.tx_confirmation {
            return Err(Error::Unsupported(feature::TX_CONFIRMATION));
        }
        let index = confirmation.echo_id as usize;
        let count = {
            let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
            match slots.get_mut(index) {
                Some(Some(slot)) if slot.seq == confirmation.seq && slot.done.is_some() => {
                    slot.aborting = true;
                    slot.count
                }
                _ => return Ok(()),
            }
        };
        // Lets the slot go however this ends, dropped while waiting included.
        let _release = Aborting {
            shared: &self.shared,
            index,
            seq: confirmation.seq,
        };
        let mut buf = [0; 8];
        let guard = &self.guard;
        let abort = AbortRequest {
            echo_id: confirmation.echo_id,
            count: Some(count),
        };
        let request = crate::control_out_request(Request::Abort, self.channel.into(), guard.index, abort.encode(&mut buf));
        Ok(guard.interface.control_out(request, crate::CONTROL_TIMEOUT).await?)
    }
}

/// Receives on a started channel.
pub struct Receiver {
    events: mpsc::Receiver<Event>,
    shared: Arc<Shared>,
    _guard: Arc<Guard>,
}

impl Receiver {
    /// The next frame or error frame.
    ///
    /// # Errors
    ///
    /// [`Error::Stopped`] once the device has gone.
    pub async fn next_event(&mut self) -> Result<Event, Error> {
        self.events.recv().await.ok_or(Error::Stopped)
    }

    /// Events dropped because this receiver fell more than 1,024 behind.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Frames the device reported losing (its receive queue overflowed).
    #[must_use]
    pub fn overflows(&self) -> u64 {
        self.shared.overflows()
    }
}

/// Opens the endpoints, starts the reader and returns the two halves; the
/// caller then starts the channel.
pub(crate) fn halves(interface: &Interface, index: u16, channel: u8, endpoints: (u8, u8), settings: &Settings, flags: u32) -> Result<(Transmitter, Receiver), Error> {
    let timestamped = flags & feature::HW_TIMESTAMP != 0;
    let bulk_in = interface.endpoint::<Bulk, In>(endpoints.0)?;
    let out = interface.endpoint::<Bulk, Out>(endpoints.1)?;
    let shared = Arc::new(Shared::new(flags & feature::TX_CONFIRMATION != 0));
    let (events, receiver) = mpsc::channel(RECEIVE_QUEUE_LEN);
    let reader = tokio::spawn(read(bulk_in, Sink::Async(events), shared.clone(), channel, timestamped));
    let guard = Arc::new(Guard {
        interface: interface.clone(),
        index,
        channel,
        reader,
    });
    Ok((
        Transmitter {
            out,
            channel,
            fd: settings.data.is_some(),
            listen_only: settings.listen_only,
            shared: shared.clone(),
            guard: guard.clone(),
            submitted: VecDeque::new(),
        },
        Receiver { events: receiver, shared, _guard: guard },
    ))
}

/// Reads and drops what the device had queued for the host before a reset:
/// echoes and error frames from an earlier session that ended without
/// reading them (its process killed, say), which would otherwise come first
/// in the next, an old echo settling a new frame's slot. Done once bulk IN
/// stays quiet for [`DRAIN_QUIET`]. If the endpoint can't be claimed (a
/// started channel holds it) nothing is dropped.
pub(crate) async fn drain_in(interface: &Interface, endpoint: u8) {
    let Ok(mut bulk_in) = interface.endpoint::<Bulk, In>(endpoint) else { return };
    let packet = bulk_in.max_packet_size();
    let len = FD_TS_LEN.div_ceil(packet) * packet;
    bulk_in.submit(Buffer::new(len));
    loop {
        match tokio::time::timeout(DRAIN_QUIET, bulk_in.next_complete()).await {
            Ok(completion) if completion.status.is_ok() => {
                debug!("gs_usb: dropped {} bytes queued before the reset", completion.buffer.len());
                let mut buffer = completion.buffer;
                buffer.clear();
                buffer.set_requested_len(len);
                bulk_in.submit(buffer);
            }
            Ok(_) => return,
            Err(_) => {
                bulk_in.cancel_all();
                while bulk_in.pending() > 0 {
                    let _ = bulk_in.next_complete().await;
                }
                return;
            }
        }
    }
}

/// Extends the device's 32-bit microsecond timer.
#[derive(Default)]
struct Clock {
    high: u64,
    last: Option<u32>,
}

impl Clock {
    fn extend(&mut self, micros: u32) -> u64 {
        if self.last.is_some_and(|last| micros < last) {
            self.high += 1 << 32;
        }
        self.last = Some(micros);
        self.high | u64::from(micros)
    }
}

/// Reads bulk IN until the device goes or the channel stops, then fails
/// what waits for an echo. Dropping `events` on return ends the
/// [`Receiver`] too.
pub(crate) async fn read(bulk_in: Endpoint<Bulk, In>, sink: Sink, shared: Arc<Shared>, channel: u8, timestamped: bool) {
    read_frames(bulk_in, &sink, &shared, channel, timestamped).await;
    // Closed before the wake, so that a woken channel finds it closed.
    drop(sink);
    shared.stop();
}

/// Where the reader puts what it reads.
pub(crate) enum Sink {
    /// A [`Receiver`]'s events; echoes settle [`Confirmation`]s.
    Async(mpsc::Sender<Event>),
    /// A [`ConfirmedChannel`](crate::ConfirmedChannel)'s can-hal events,
    /// echoes among them, in the order they come.
    Confirmed(std::sync::mpsc::SyncSender<can_hal::Event<Frame, Timestamp>>),
}

impl Sink {
    /// Passes on what [`handle`] made of a frame, and for a confirmed
    /// channel a change of bus state from `before`.
    fn deliver(&self, output: Option<Output>, before: BusState, shared: &Shared) {
        let sent = match self {
            Self::Async(events) => match output {
                Some(Output::Event(event)) => events.try_send(event).is_ok(),
                Some(Output::Transmitted { .. }) | None => true,
            },
            Self::Confirmed(events) => {
                let mut bus_error = None;
                let mut warning = None;
                let event = match output {
                    Some(Output::Event(Event::Received(received))) => Some(can_hal::Event::Received(received)),
                    Some(Output::Transmitted { id, outcome }) => {
                        let outcome = crate::confirmed::outcome(outcome);
                        // Aborts are counted as neither.
                        if matches!(outcome, can_hal::Outcome::Sent(_)) {
                            shared.counts.tx_frames.fetch_add(1, Ordering::Relaxed);
                        } else if matches!(outcome, can_hal::Outcome::Failed(_)) {
                            shared.counts.tx_failed.fetch_add(1, Ordering::Relaxed);
                        }
                        let event = can_hal::Event::Transmitted { id, outcome };
                        // A report must not go missing: room is kept for it,
                        // and if there were none the channel would make it
                        // unconfirmed instead.
                        if !crate::confirmed::enqueue(events, shared, event, 0) {
                            shared.lost.lock().unwrap_or_else(PoisonError::into_inner).push(id);
                            shared.dropped.fetch_add(1, Ordering::Relaxed);
                        }
                        None
                    }
                    Some(Output::Event(Event::Error(ErrorFrame { class, data, .. }))) => {
                        bus_error = bus_error_kind(class, data).map(can_hal::Event::BusError);
                        if bus_error.is_some() {
                            shared.counts.bus_errors.fetch_add(1, Ordering::Relaxed);
                        }
                        let was = shared.warning.load(Ordering::Relaxed);
                        let now = at_warning(class, data, was);
                        if now != was {
                            shared.warning.store(now, Ordering::Relaxed);
                            warning = Some(now);
                        }
                        None
                    }
                    None => None,
                };
                let now = shared.bus().0;
                let changed = (now != before).then_some(can_hal::Event::BusStateChanged(now));
                // The warning level is reached on the way up before error
                // passive, and left on the way down after it.
                let (rising, falling) = match warning {
                    Some(true) => (Some(can_hal::Event::ErrorWarning(true)), None),
                    Some(false) => (None, Some(can_hal::Event::ErrorWarning(false))),
                    None => (None, None),
                };
                // Changes of state leave room for the reports, and frames and
                // bus errors for the changes too: a reader that falls behind
                // loses frames first, and never a report.
                let mut sent = true;
                // Only a received frame.
                if let Some(event) = event {
                    shared.counts.rx_frames.fetch_add(1, Ordering::Relaxed);
                    if !crate::confirmed::enqueue(events, shared, event, KEEP_FOR_STATE) {
                        shared.counts.rx_dropped.fetch_add(1, Ordering::Relaxed);
                        sent = false;
                    }
                }
                for (event, keep) in [(bus_error, KEEP_FOR_STATE), (rising, KEEP_FOR_REPORTS), (changed, KEEP_FOR_REPORTS), (falling, KEEP_FOR_REPORTS)] {
                    if let Some(event) = event {
                        sent &= crate::confirmed::enqueue(events, shared, event, keep);
                    }
                }
                shared.arrived.notify_one();
                sent
            }
        };
        if !sent {
            shared.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn read_frames(mut bulk_in: Endpoint<Bulk, In>, sink: &Sink, shared: &Shared, channel: u8, timestamped: bool) {
    let packet = bulk_in.max_packet_size();
    let len = FD_TS_LEN.div_ceil(packet) * packet;
    for _ in 0..IN_TRANSFERS {
        bulk_in.submit(Buffer::new(len));
    }
    let mut clock = Clock::default();
    loop {
        let completion = bulk_in.next_complete().await;
        match completion.status {
            Ok(()) => {}
            Err(TransferError::Cancelled | TransferError::Disconnected) => return,
            Err(e) => {
                warn!("gs_usb: bulk IN failed: {e}");
                return;
            }
        }
        let received = Instant::now();
        match HostFrame::decode_in(&completion.buffer, timestamped) {
            Ok(host) if host.channel == channel => {
                let timestamp = Timestamp {
                    device_micros: host.timestamp_us.map(|us| clock.extend(us)),
                    received,
                };
                let before = shared.bus().0;
                let output = handle(&host, timestamp, shared);
                sink.deliver(output, before, shared);
            }
            Ok(host) => debug!("gs_usb: frame for channel {}", host.channel),
            Err(e) => warn!("gs_usb: undecodable IN transfer ({} bytes): {e:?}", completion.buffer.len()),
        }
        let mut buffer = completion.buffer;
        buffer.clear();
        buffer.set_requested_len(len);
        bulk_in.submit(buffer);
    }
}

/// What a frame from the device comes to.
#[derive(Debug)]
pub(crate) enum Output {
    /// An event for the receiver.
    Event(Event),
    /// How the transmission of a [`ConfirmedChannel`](crate::ConfirmedChannel)'s
    /// frame ended.
    Transmitted { id: TransmitId, outcome: Result<Timestamp, TxFailure> },
}

/// Settles an echo or updates the bus state; returns what the receiver gets.
fn handle(host: &HostFrame, timestamp: Timestamp, shared: &Shared) -> Option<Output> {
    if host.flags & frame_flag::OVERFLOW != 0 {
        shared.overflows.fetch_add(1, Ordering::Relaxed);
    }
    if host.echo_id != ECHO_ID_RX {
        let outcome = if shared.tx_confirmation && host.flags & frame_flag::TX_FAILED != 0 {
            Err(TxFailure::from_code(host.data[0]))
        } else {
            Ok(timestamp)
        };
        let mut slots = shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = usize::try_from(host.echo_id).ok().and_then(|index| slots.get_mut(index));
        if let Some(entry) = entry
            && let Some(slot) = entry.as_mut()
            && let Some(done) = slot.done.take()
        {
            // Held while an abort of it is being asked for.
            if !slot.aborting {
                *entry = None;
            }
            return match done {
                Done::Future(sender) => {
                    // The sender may have dropped its confirmation.
                    let _ = sender.send(outcome);
                    None
                }
                Done::Confirmed(id) => Some(Output::Transmitted { id, outcome }),
            };
        }
        debug!("gs_usb: echo {} with nothing sent", host.echo_id);
        return None;
    }
    if host.can_id & can_id::ERR != 0 {
        let class = host.can_id & !can_id::ERR & can_id::EFF_MASK;
        let mut data = [0; 8];
        data.copy_from_slice(&host.data[..8]);
        update_bus(class, data, shared);
        return Some(Output::Event(Event::Error(ErrorFrame { class, data, timestamp })));
    }
    let id = if host.can_id & can_id::EFF != 0 {
        CanId::new_extended(host.can_id & can_id::EFF_MASK)
    } else {
        CanId::new_standard(u16::try_from(host.can_id & can_id::SFF_MASK).expect("11 bits"))
    }
    .expect("masked to range");
    let frame = if host.is_fd() {
        Frame::Fd(CanFdFrame::new(id, &host.data[..fd_len(host.can_dlc)], host.flags & frame_flag::BRS != 0, host.flags & frame_flag::ESI != 0).expect("an FD length"))
    } else {
        // A classic frame's DLC as it was on the wire: 9 to 15 mean 8 bytes.
        let dlc = usize::from(host.can_dlc.min(15));
        if host.can_id & can_id::RTR != 0 {
            Frame::Can(CanFrame::new_remote(id, dlc).expect("a DLC of at most 15"))
        } else {
            Frame::Can(CanFrame::new_with_dlc(id, &host.data[..dlc.min(8)], dlc).expect("a DLC of at most 15 and its bytes"))
        }
    };
    Some(Output::Event(Event::Received(Timestamped::new(frame, timestamp))))
}

/// The bus state and counters an error frame reports.
fn update_bus(class: u32, data: [u8; 8], shared: &Shared) {
    let mut bus = shared.bus.lock().unwrap_or_else(PoisonError::into_inner);
    if class & can_err::CRTL != 0 {
        // The warning level is error active to can-hal: a frame with only
        // its flags, coming down from error passive, is a return to it.
        let active = can_err::crtl::ACTIVE | can_err::crtl::RX_WARNING | can_err::crtl::TX_WARNING;
        if data[1] & (can_err::crtl::RX_PASSIVE | can_err::crtl::TX_PASSIVE) != 0 {
            bus.0 = BusState::ErrorPassive;
        } else if data[1] & active != 0 {
            bus.0 = BusState::ErrorActive;
        }
    }
    if class & can_err::BUSOFF != 0 {
        bus.0 = BusState::BusOff;
    }
    if class & can_err::RESTARTED != 0 {
        bus.0 = BusState::ErrorActive;
    }
    if class & can_err::CNT != 0 {
        bus.1 = ErrorCounters { transmit: data[6], receive: data[7] };
    }
}

/// Whether an error counter is at the warning level (96) or above after an
/// error frame of `class` with `data`, `was` saying whether it was before:
/// bus-off and the passive and warning flags say it is, a restart and the
/// active flag that it isn't.
fn at_warning(class: u32, data: [u8; 8], was: bool) -> bool {
    if class & can_err::BUSOFF != 0 {
        return true;
    }
    if class & can_err::RESTARTED != 0 {
        return false;
    }
    if class & can_err::CRTL != 0 {
        let raised = can_err::crtl::RX_WARNING | can_err::crtl::TX_WARNING | can_err::crtl::RX_PASSIVE | can_err::crtl::TX_PASSIVE;
        if data[1] & raised != 0 {
            return true;
        }
        if data[1] & can_err::crtl::ACTIVE != 0 {
            return false;
        }
    }
    was
}

/// The bus error an error frame of `class` with `data` reports, if any:
/// only sent with [`Settings::bus_errors`].
fn bus_error_kind(class: u32, data: [u8; 8]) -> Option<BusErrorKind> {
    if class & (can_err::BUSERROR | can_err::PROT | can_err::ACK) == 0 {
        return None;
    }
    if class & can_err::ACK != 0 {
        return Some(BusErrorKind::Acknowledgement);
    }
    let kind = data[2];
    Some(if kind & can_err::prot::STUFF != 0 {
        BusErrorKind::Stuff
    } else if kind & can_err::prot::FORM != 0 {
        BusErrorKind::Form
    } else if kind & can_err::prot::BIT1 != 0 {
        BusErrorKind::BitRecessive
    } else if kind & can_err::prot::BIT0 != 0 {
        BusErrorKind::BitDominant
    } else if kind & can_err::prot::BIT != 0 {
        BusErrorKind::Bit
    } else if data[3] == can_err::prot::LOC_CRC_SEQ {
        BusErrorKind::Crc
    } else {
        BusErrorKind::Other
    })
}

/// A can-hal frame as `gs_usb` sends it.
pub(crate) fn to_host(frame: &Frame, echo_id: u32, channel: u8) -> HostFrame {
    let mut id = match frame.id() {
        CanId::Standard(id) => u32::from(id),
        CanId::Extended(id) => id | can_id::EFF,
    };
    if frame.is_remote_frame() {
        id |= can_id::RTR;
    }
    let mut data = [0; 64];
    data[..frame.len()].copy_from_slice(frame.data());
    let (can_dlc, flags) = match frame {
        Frame::Can(f) => (u8::try_from(f.dlc()).expect("at most 15"), 0),
        Frame::Fd(f) => (fd_dlc(f.len()), frame_flag::FD | if f.brs() { frame_flag::BRS } else { 0 } | if f.esi() { frame_flag::ESI } else { 0 }),
    };
    HostFrame {
        echo_id,
        can_id: id,
        can_dlc,
        channel,
        flags,
        data,
        timestamp_us: None,
    }
}

/// The DLC of an FD data length (which can-hal keeps valid).
fn fd_dlc(len: usize) -> u8 {
    match len {
        0..=8 => u8::try_from(len).expect("at most 8"),
        9..=12 => 9,
        13..=16 => 10,
        17..=20 => 11,
        21..=24 => 12,
        25..=32 => 13,
        33..=48 => 14,
        _ => 15,
    }
}

impl AsyncTransmit for Transmitter {
    type Error = Error;

    async fn transmit(&mut self, frame: &CanFrame) -> Result<(), Error> {
        self.send(&Frame::Can(frame.clone())).await.map(drop)
    }
}

impl AsyncTransmitFd for Transmitter {
    type Error = Error;

    async fn transmit_fd(&mut self, frame: &CanFdFrame) -> Result<(), Error> {
        self.send(&Frame::Fd(frame.clone())).await.map(drop)
    }
}

impl AsyncReceive for Receiver {
    type Error = Error;
    type Timestamp = Timestamp;

    /// The next classic frame, data or remote; FD frames and error frames
    /// are skipped.
    async fn receive(&mut self) -> Result<Timestamped<CanFrame, Timestamp>, Error> {
        loop {
            if let Event::Received(received) = self.next_event().await? {
                let timestamp = *received.timestamp();
                if let Frame::Can(frame) = received.into_frame() {
                    return Ok(Timestamped::new(frame, timestamp));
                }
            }
        }
    }
}

impl AsyncReceiveFd for Receiver {
    type Error = Error;
    type Timestamp = Timestamp;

    /// The next classic or FD frame, remote frames among them; error frames
    /// are skipped.
    async fn receive_fd(&mut self) -> Result<Timestamped<Frame, Timestamp>, Error> {
        loop {
            if let Event::Received(received) = self.next_event().await? {
                return Ok(received);
            }
        }
    }
}

impl BusStatus for Transmitter {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.shared.bus().0)
    }

    /// As of the last error frame that carried them;
    /// [`GsUsb::state`](crate::GsUsb::state) asks the device for them now.
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Ok(self.shared.bus().1)
    }
}

impl BusStatus for Receiver {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.shared.bus().0)
    }

    /// As of the last error frame that carried them;
    /// [`GsUsb::state`](crate::GsUsb::state) asks the device for them now.
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Ok(self.shared.bus().1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_warning_level_from_error_frames() {
        let crtl = |flags: u8| (can_err::CRTL, [0, flags, 0, 0, 0, 0, 0, 0]);
        let (class, data) = crtl(can_err::crtl::TX_WARNING);
        assert!(at_warning(class, data, false));
        let (class, data) = crtl(can_err::crtl::RX_PASSIVE);
        assert!(at_warning(class, data, false));
        let (class, data) = crtl(can_err::crtl::ACTIVE);
        assert!(!at_warning(class, data, true));
        assert!(at_warning(can_err::BUSOFF, [0; 8], false));
        assert!(!at_warning(can_err::RESTARTED, [0; 8], true));
        // A bus error alone says nothing of it.
        assert!(at_warning(can_err::PROT | can_err::BUSERROR, [0; 8], true));
        assert!(!at_warning(can_err::PROT | can_err::BUSERROR, [0; 8], false));
    }

    #[test]
    fn bus_errors_as_ferrocan_sends_them() {
        let prot = |kind: u8, location: u8| bus_error_kind(can_err::PROT | can_err::BUSERROR | can_err::CNT, [0, 0, kind, location, 0, 0, 0, 0]);
        assert_eq!(prot(can_err::prot::STUFF, 0), Some(BusErrorKind::Stuff));
        assert_eq!(prot(can_err::prot::FORM, 0), Some(BusErrorKind::Form));
        assert_eq!(prot(can_err::prot::BIT1, 0), Some(BusErrorKind::BitRecessive));
        assert_eq!(prot(can_err::prot::BIT0, 0), Some(BusErrorKind::BitDominant));
        assert_eq!(prot(can_err::prot::BIT, 0), Some(BusErrorKind::Bit));
        assert_eq!(prot(0, can_err::prot::LOC_CRC_SEQ), Some(BusErrorKind::Crc));
        assert_eq!(prot(0, 0), Some(BusErrorKind::Other));
        assert_eq!(bus_error_kind(can_err::PROT | can_err::BUSERROR | can_err::ACK, [0; 8]), Some(BusErrorKind::Acknowledgement));
        // Changes of state and lost arbitration aren't bus errors.
        assert_eq!(bus_error_kind(can_err::CRTL | can_err::CNT, [0, can_err::crtl::TX_PASSIVE, 0, 0, 0, 0, 0, 0]), None);
        assert_eq!(bus_error_kind(can_err::LOSTARB, [0; 8]), None);
    }

    fn shared() -> Shared {
        Shared::new(true)
    }

    fn stamp() -> Timestamp {
        Timestamp { device_micros: None, received: Instant::now() }
    }

    #[test]
    fn down_from_passive_to_the_warning_level_is_active() {
        let shared = shared();
        update_bus(can_err::CRTL | can_err::CNT, [0, can_err::crtl::RX_PASSIVE, 0, 0, 0, 0, 0, 128], &shared);
        assert_eq!(shared.bus().0, BusState::ErrorPassive);
        update_bus(can_err::CRTL | can_err::CNT, [0, can_err::crtl::RX_WARNING, 0, 0, 0, 0, 0, 120], &shared);
        assert_eq!(shared.bus().0, BusState::ErrorActive);
        assert!(at_warning(can_err::CRTL, [0, can_err::crtl::RX_WARNING, 0, 0, 0, 0, 0, 0], true));
        // candleLight sets both counters' flags together.
        update_bus(can_err::CRTL, [0, can_err::crtl::RX_PASSIVE | can_err::crtl::TX_PASSIVE, 0, 0, 0, 0, 0, 0], &shared);
        assert_eq!(shared.bus().0, BusState::ErrorPassive);
        update_bus(can_err::CRTL, [0, can_err::crtl::RX_WARNING | can_err::crtl::TX_WARNING, 0, 0, 0, 0, 0, 0], &shared);
        assert_eq!(shared.bus().0, BusState::ErrorActive);
    }

    #[test]
    fn frames_both_ways() {
        let shared = shared();
        let frames = [
            Frame::Can(CanFrame::new(CanId::new_standard(0x123).unwrap(), &[1, 2, 3]).unwrap()),
            Frame::Can(CanFrame::new(CanId::new_extended(0x18EE_FF01).unwrap(), &[0; 8]).unwrap()),
            Frame::Can(CanFrame::new_with_dlc(CanId::new_standard(0x0F0).unwrap(), &[4; 8], 12).unwrap()),
            Frame::Can(CanFrame::new_remote(CanId::new_standard(0x10).unwrap(), 4).unwrap()),
            Frame::Can(CanFrame::new_remote(CanId::new_extended(0x18EA_FF01).unwrap(), 15).unwrap()),
            Frame::Fd(CanFdFrame::new(CanId::new_extended(0x1234).unwrap(), &[7; 12], true, false).unwrap()),
            Frame::Fd(CanFdFrame::new(CanId::new_standard(0x7FF).unwrap(), &[9; 64], false, true).unwrap()),
        ];
        for frame in frames {
            let host = HostFrame { echo_id: ECHO_ID_RX, ..to_host(&frame, 0, 0) };
            match handle(&host, stamp(), &shared) {
                Some(Output::Event(Event::Received(received))) => assert_eq!(received.into_frame(), frame),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(fd_dlc(48), 14);
    }

    #[test]
    fn classic_dlcs_as_on_the_wire() {
        let remote = to_host(&Frame::Can(CanFrame::new_remote(CanId::new_extended(0x1234).unwrap(), 6).unwrap()), 0, 0);
        assert_eq!((remote.can_id, remote.can_dlc), (0x1234 | can_id::EFF | can_id::RTR, 6));
        let long = to_host(&Frame::Can(CanFrame::new_with_dlc(CanId::new_standard(1).unwrap(), &[1; 8], 15).unwrap()), 0, 0);
        assert_eq!((long.can_id, long.can_dlc), (1, 15));
    }

    #[test]
    fn echoes_settle_their_slot() {
        let shared = shared();
        let permits = Arc::new(Semaphore::new(1));
        let (done, mut confirmation) = oneshot::channel();
        shared.slots.lock().unwrap()[3] = Some(Slot::new(permits.clone().try_acquire_owned().unwrap(), 0, Done::Future(done)));
        assert_eq!(permits.available_permits(), 0);
        let frame = Frame::Can(CanFrame::new(CanId::new_standard(1).unwrap(), &[]).unwrap());
        let echo = to_host(&frame, 3, 0);
        assert!(handle(&echo, stamp(), &shared).is_none());
        assert!(confirmation.try_recv().is_ok());
        assert_eq!(permits.available_permits(), 1);
        // An unknown echo is ignored.
        assert!(handle(&echo, stamp(), &shared).is_none());
    }

    #[test]
    fn failed_echoes_say_why_with_tx_confirmation() {
        for (confirming, expected) in [(true, Err(TxFailure::BusOff)), (false, Ok(()))] {
            let shared = Shared::new(confirming);
            let (done, mut confirmation) = oneshot::channel();
            shared.slots.lock().unwrap()[1] = Some(Slot::new(shared.permits.clone().try_acquire_owned().unwrap(), 0, Done::Future(done)));
            let frame = Frame::Can(CanFrame::new(CanId::new_standard(1).unwrap(), &[0x55]).unwrap());
            let mut echo = to_host(&frame, 1, 0);
            echo.flags |= frame_flag::TX_FAILED;
            echo.data[0] = tx_failed::BUS_OFF;
            assert!(handle(&echo, stamp(), &shared).is_none());
            assert_eq!(confirmation.try_recv().unwrap().map(drop), expected, "TX confirmation {confirming}");
        }
        assert_eq!(TxFailure::from_code(9), TxFailure::Other(9));
    }

    #[test]
    fn a_zero_length_fd_echo_keeps_its_reason() {
        let shared = Shared::new(true);
        let (done, mut confirmation) = oneshot::channel();
        shared.slots.lock().unwrap()[0] = Some(Slot::new(shared.permits.clone().try_acquire_owned().unwrap(), 0, Done::Future(done)));
        let frame = Frame::Fd(CanFdFrame::new(CanId::new_standard(1).unwrap(), &[], true, false).unwrap());
        let mut echo = to_host(&frame, 0, 0);
        echo.flags |= frame_flag::TX_FAILED;
        echo.data[0] = tx_failed::GAVE_UP;
        let mut wire = [0; FD_TS_LEN];
        let decoded = HostFrame::decode_in(echo.encode(&mut wire), false).unwrap();
        assert!(handle(&decoded, stamp(), &shared).is_none());
        assert_eq!(confirmation.try_recv().unwrap().map(drop), Err(TxFailure::GaveUp));
    }

    #[test]
    fn a_slot_being_aborted_stays_taken_after_its_echo() {
        let shared = Shared::new(true);
        let (done, mut confirmation) = oneshot::channel();
        let mut slot = Slot::new(shared.permits.clone().try_acquire_owned().unwrap(), 7, Done::Future(done));
        slot.aborting = true;
        shared.slots.lock().unwrap()[2] = Some(slot);
        let frame = Frame::Can(CanFrame::new(CanId::new_standard(1).unwrap(), &[]).unwrap());
        let mut echo = to_host(&frame, 2, 0);
        echo.flags |= frame_flag::TX_FAILED;
        echo.data[0] = tx_failed::ABORTED;
        assert!(handle(&echo, stamp(), &shared).is_none());
        assert_eq!(confirmation.try_recv().unwrap().map(drop), Err(TxFailure::Aborted));
        // Settled, but held: its echo_id can't go to another frame yet.
        let slots = shared.slots.lock().unwrap();
        assert!(slots[2].as_ref().is_some_and(|slot| slot.done.is_none()));
        assert_eq!(shared.permits.available_permits(), ECHO_SLOTS - 1);
    }

    #[test]
    fn an_abort_lets_its_slot_go_however_it_ends() {
        let shared = Shared::new(true);
        for echoed in [true, false] {
            let (done, _confirmation) = oneshot::channel();
            let mut slot = Slot::new(shared.permits.clone().try_acquire_owned().unwrap(), 5, Done::Future(done));
            slot.aborting = true;
            if echoed {
                slot.done = None;
            }
            shared.slots.lock().unwrap()[4] = Some(slot);
            drop(Aborting { shared: &shared, index: 4, seq: 5 });
            let slots = shared.slots.lock().unwrap();
            if echoed {
                assert!(slots[4].is_none(), "echoed meanwhile: free");
            } else {
                assert!(slots[4].as_ref().is_some_and(|slot| !slot.aborting), "not yet echoed: no longer held");
            }
            drop(slots);
            shared.slots.lock().unwrap()[4] = None;
        }
        assert_eq!(shared.permits.available_permits(), ECHO_SLOTS);
    }

    #[test]
    fn stopping_fails_what_waits() {
        let shared = shared();
        let (done, mut confirmation) = oneshot::channel();
        shared.slots.lock().unwrap()[0] = Some(Slot::new(shared.permits.clone().try_acquire_owned().unwrap(), 0, Done::Future(done)));
        shared.stop();
        // The confirmation's sender is gone, and no slot can be taken.
        assert!(matches!(confirmation.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
        assert!(shared.permits.clone().try_acquire_owned().is_err());
        assert!(shared.slots.lock().unwrap().iter().all(Option::is_none));
    }

    #[test]
    fn error_frames_set_the_bus_state() {
        let shared = shared();
        let error = |class: u32, data: [u8; 8]| {
            let mut host = to_host(&Frame::Can(CanFrame::new(CanId::new_standard(0).unwrap(), &data).unwrap()), ECHO_ID_RX, 0);
            host.can_id = can_id::ERR | class;
            host
        };
        let passive = error(can_err::CRTL | can_err::CNT, [0, can_err::crtl::TX_PASSIVE, 0, 0, 0, 0, 136, 0]);
        assert!(matches!(handle(&passive, stamp(), &shared), Some(Output::Event(Event::Error(ErrorFrame { class, .. }))) if class == can_err::CRTL | can_err::CNT));
        assert_eq!(shared.bus(), (BusState::ErrorPassive, ErrorCounters { transmit: 136, receive: 0 }));
        handle(&error(can_err::BUSOFF, [0; 8]), stamp(), &shared);
        assert_eq!(shared.bus().0, BusState::BusOff);
        handle(&error(can_err::RESTARTED | can_err::CNT, [0; 8]), stamp(), &shared);
        assert_eq!(shared.bus(), (BusState::ErrorActive, ErrorCounters { transmit: 0, receive: 0 }));
    }

    #[test]
    fn remote_frames_and_overflow() {
        let shared = shared();
        let mut host = to_host(&Frame::Can(CanFrame::new(CanId::new_standard(0x10).unwrap(), &[]).unwrap()), ECHO_ID_RX, 0);
        host.can_id |= can_id::RTR;
        host.can_dlc = 4;
        host.flags = frame_flag::OVERFLOW;
        match handle(&host, stamp(), &shared) {
            Some(Output::Event(Event::Received(received))) => assert_eq!(received.into_frame(), Frame::Can(CanFrame::new_remote(CanId::new_standard(0x10).unwrap(), 4).unwrap())),
            other => panic!("{other:?}"),
        }
        assert_eq!(shared.overflows.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn clock_extends_past_the_wrap() {
        let mut clock = Clock::default();
        assert_eq!(clock.extend(u32::MAX - 1), u64::from(u32::MAX - 1));
        assert_eq!(clock.extend(5), (1 << 32) + 5);
        assert_eq!(clock.extend(6), (1 << 32) + 6);
    }
}
