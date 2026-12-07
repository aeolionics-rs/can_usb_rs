//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! A channel for can-hal's confirmed transmission: [`ConfirmedTransmit`] and [`ReceiveEvents`]
//! for [`CanFrame`].
//!
//! The device acknowledges each frame it sends with the transaction id the frame went with, and
//! the bus time it went at. The acknowledgements and the frames received come in on one
//! endpoint, and a task of the channel's own puts both in one queue of [`Event`]s.

use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver as EventQueue, RecvTimeoutError, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Instant;

use can_hal::async_channel::AsyncReceiveEvents;
use can_hal::{BusState, BusStatistics, BusStatus, CanFrame, ConfirmedTransmit, ErrorCounters, Event, Failure, Outcome, ReceiveEvents, Recover, Statistics, TransmitId, TryTransmitError};
use futures::{Sink, SinkExt, Stream, StreamExt};
use tokio::sync::{Notify, mpsc};
use tracing::{debug, warn};

use crate::message::{KvaserMessage, bus_status, flags};
use crate::{Bus, Error, STATE_POLL, is_error_frame, received_frame, transmit_message};

/// How many events wait to be read before more are dropped.
const EVENT_QUEUE_LEN: usize = 1024;

/// The transaction id of the barrier asked for while the queue is flushed: unused by frames, as
/// at most 255 are outstanding.
const NO_TRANSACTION: u8 = 0;

/// A started channel with can-hal's confirmed transmission: frames handed over with
/// [`ConfirmedTransmit::try_transmit`] are reported, sent or not, by an [`Event::Transmitted`]
/// among the frames received. Made by [`KvaserLeaf::confirmed`](crate::KvaserLeaf::confirmed);
/// dropping it stops the tasks that serve it.
///
/// Classic frames only, as the driver is. Events can be waited for blocking, with
/// [`ReceiveEvents`], or in a task, with [`AsyncReceiveEvents`]; either way the channel needs a
/// tokio runtime running, as the device is read and written by tasks of their own.
///
/// The device sends frames in the order they were handed over (a Leaf Light v2 does, whatever
/// their identifiers), and acknowledges each with the bus time it was sent at, on the same clock as the frames received ([`Outcome::Sent`]'s
/// timestamp, in the device's ticks).
///
/// On going bus-off, or if the device reports its chip stopped, the device's queue is flushed: the
/// frames acknowledged before the device answers the flush
/// ([`FlushQueueReply`](KvaserMessage::FlushQueueReply)) were sent, and the rest are reported
/// [`Failure::BusOff`] (or [`Failure::GaveUp`] when stopped). A frame that can't be sent to the
/// device is reported [`Failure::GaveUp`]. The device can only flush its whole queue, so a single
/// frame can't be withdrawn: [`abort`](ConfirmedTransmit::abort) is unsupported.
///
/// Bus state changes come as [`Event::BusStateChanged`]. The device sends its state when asked,
/// and with some errors, not when it improves, so the channel asks for it every 250 ms while it
/// reports errors or isn't error active. It reports neither its error counters (0 even when error
/// passive on a Leaf Light v2) nor the kind of a bus error, so its state is never
/// [`BusState::ErrorWarning`], and there are no [`Event::BusError`]s.
///
/// A frame counts against the [`capacity`](ConfirmedTransmit::capacity) until its report is
/// taken, so there is always room in the queue for the reports: a reader that falls behind loses
/// received frames (counted as dropped) and never a report. Were one not queued all the same, it
/// would be made here as [`Failure::Unconfirmed`].
pub struct ConfirmedChannel {
    shared: Arc<Shared>,
    events: EventQueue<Event<CanFrame, u64>>,
    /// Reports made here (lost by the reader) and events taken from the queue while waiting,
    /// ready to be read, each report in its place in the order of handing over.
    local: VecDeque<Event<CanFrame, u64>>,
    /// Puts reports in the order of handing over.
    order: InOrder<u64>,
    capacity: usize,
    next_id: u32,
    /// Closed when the channel is dropped, so that the reader stops.
    _open: mpsc::Sender<()>,
}

/// What the channel and its reader and writer tasks share.
struct Shared {
    bus: Bus,
    pending: Mutex<Pending>,
    /// Messages for the writer, in the order they are to go to the device.
    writer: mpsc::UnboundedSender<Writing>,
    /// Reports the channel makes itself: those that couldn't be queued, as
    /// [`Failure::Unconfirmed`], and frames the writer couldn't send, as [`Failure::GaveUp`].
    lost: Mutex<Vec<(TransmitId, Failure)>>,
    /// The events queued and not yet taken: never fewer than wait in the queue.
    queued: AtomicUsize,
    /// Signalled once something more is ready for the channel, and once the reader has stopped.
    arrived: Notify,
    counts: Counts,
}

/// The counts behind the channel's [`Statistics`].
#[derive(Default)]
struct Counts {
    rx_frames: AtomicU64,
    rx_dropped: AtomicU64,
    rx_overruns: AtomicU64,
    tx_frames: AtomicU64,
    tx_failed: AtomicU64,
    bus_errors: AtomicU64,
}

/// A message for the writer: a frame's carries its transaction id, to report it given up if the
/// device can't be sent it.
struct Writing {
    msg: KvaserMessage,
    transaction: Option<u8>,
}

/// The frames sent to the device and not yet reported, by transaction id.
#[derive(Default)]
struct Pending {
    frames: HashMap<u8, TransmitId>,
    next: u8,
    /// A flush asked for and not yet answered: the frames outstanding when it was asked, and why.
    flushing: Option<(Vec<u8>, Failure)>,
}

impl Pending {
    /// An unused transaction id: frames use 1 to 255.
    fn allocate(&mut self) -> u8 {
        loop {
            self.next = self.next.wrapping_add(1);
            if self.next != NO_TRANSACTION && !self.frames.contains_key(&self.next) {
                return self.next;
            }
        }
    }
}

/// The places in the queue that changes of state leave free: one for each report that can be
/// waiting.
fn keep_for_reports(capacity: usize) -> usize {
    capacity
}

/// The places that received frames leave free: those for the reports, and one for a change of
/// bus state.
fn keep_for_state(capacity: usize) -> usize {
    capacity + 1
}

impl Shared {
    /// Queues `event` for the channel if `keep` places would still be free after it.
    fn enqueue(&self, events: &SyncSender<Event<CanFrame, u64>>, event: Event<CanFrame, u64>, keep: usize) -> bool {
        // Counted before it goes in, so that the count is never less than what waits: the channel
        // may take it at once.
        let queued = self.queued.fetch_add(1, Ordering::AcqRel);
        let sent = queued + keep < EVENT_QUEUE_LEN && events.try_send(event).is_ok();
        if !sent {
            self.queued.fetch_sub(1, Ordering::AcqRel);
        }
        self.arrived.notify_one();
        sent
    }

    /// Queues transmission `id`'s report; if there's no room, the channel makes it unconfirmed.
    fn report(&self, events: &SyncSender<Event<CanFrame, u64>>, id: TransmitId, outcome: Outcome<u64>) {
        match outcome {
            Outcome::Sent(_) => self.counts.tx_frames.fetch_add(1, Ordering::Relaxed),
            _ => self.counts.tx_failed.fetch_add(1, Ordering::Relaxed),
        };
        if !self.enqueue(events, Event::Transmitted { id, outcome }, 0) {
            self.lose(id, Failure::Unconfirmed);
        }
    }

    /// Has the channel report transmission `id` failed for `why`.
    fn lose(&self, id: TransmitId, why: Failure) {
        self.lost.lock().unwrap_or_else(PoisonError::into_inner).push((id, why));
        self.arrived.notify_one();
    }

    /// Flushes the device's queue, unless nothing is outstanding or a flush is under way; what it
    /// holds then is reported failed for `why` once the device answers.
    fn flush(&self, why: Failure) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        if pending.flushing.is_some() || pending.frames.is_empty() {
            return;
        }
        // Under the lock, so that frames handed over after it go to the device after it.
        pending.flushing = Some((pending.frames.keys().copied().collect(), why));
        let flush = KvaserMessage::FlushQueue {
            transaction: NO_TRANSACTION,
            channel: 0,
            flags: 0,
        };
        if self.writer.send(Writing { msg: flush, transaction: None }).is_err() {
            debug!("Writer gone; the queue can't be flushed");
        }
    }

    /// Asks the device for its chip state.
    fn ask_state(&self) {
        let ask = KvaserMessage::GetChipState { transaction: NO_TRANSACTION, channel: 0 };
        let _ = self.writer.send(Writing { msg: ask, transaction: None });
    }
}

impl ConfirmedChannel {
    /// Starts the tasks that read and write the device, and returns the channel. Up to
    /// `max_outstanding_tx` frames may be outstanding (at most 255).
    pub(crate) fn spawn<Si, St>(sink: Si, stream: St, max_outstanding_tx: u16) -> Self
    where
        Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin + Send + 'static,
        St: Stream<Item = Result<KvaserMessage, std::io::Error>> + Unpin + Send + 'static,
    {
        let capacity = usize::from(max_outstanding_tx).clamp(1, 255);
        let (writer, writing) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            bus: Bus::default(),
            pending: Mutex::new(Pending::default()),
            writer,
            lost: Mutex::new(Vec::new()),
            queued: AtomicUsize::new(0),
            arrived: Notify::new(),
            counts: Counts::default(),
        });
        let (sender, events) = std::sync::mpsc::sync_channel(EVENT_QUEUE_LEN);
        let (open, closed) = mpsc::channel(1);
        tokio::spawn(write(sink, writing, Arc::downgrade(&shared)));
        tokio::spawn(read(stream, shared.clone(), sender, closed, capacity));
        Self {
            shared,
            events,
            local: VecDeque::new(),
            order: InOrder::default(),
            capacity,
            next_id: 0,
            _open: open,
        }
    }

    /// Makes the reports the tasks couldn't queue ready.
    fn reap(&mut self) {
        let lost = core::mem::take(&mut *self.shared.lost.lock().unwrap_or_else(PoisonError::into_inner));
        for (id, why) in lost {
            self.order.report(id, Outcome::Failed(why), &mut self.local);
        }
    }

    /// Takes in an event from the reader's queue: a report goes in its place among the reports,
    /// or is held for an earlier one's; anything else is returned.
    fn take_in(&mut self, event: Event<CanFrame, u64>) -> Option<Event<CanFrame, u64>> {
        self.shared.queued.fetch_sub(1, Ordering::AcqRel);
        match event {
            Event::Transmitted { id, outcome } => {
                self.order.report(id, outcome, &mut self.local);
                None
            }
            event => Some(event),
        }
    }

    /// The next event, waiting as `wait` says.
    fn next(&mut self, wait: Wait) -> Result<Option<Event<CanFrame, u64>>, Error> {
        loop {
            self.reap();
            if let Some(event) = self.local.pop_front() {
                return Ok(Some(event));
            }
            let event = match wait {
                Wait::No => match self.events.try_recv() {
                    Ok(event) => event,
                    Err(TryRecvError::Empty) => return Ok(None),
                    Err(TryRecvError::Disconnected) => return Err(Error::DeviceClosed),
                },
                Wait::Until(deadline) => match self.events.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                    Ok(event) => event,
                    Err(RecvTimeoutError::Timeout) => return Ok(None),
                    Err(RecvTimeoutError::Disconnected) => return Err(Error::DeviceClosed),
                },
                Wait::Forever => self.events.recv().map_err(|_| Error::DeviceClosed)?,
            };
            if let Some(event) = self.take_in(event) {
                return Ok(Some(event));
            }
        }
    }

    /// Whether an event is ready to take without waiting: in `local`, or moved there from the
    /// reader's queue.
    fn ready(&mut self) -> Result<bool, Error> {
        self.reap();
        while self.local.is_empty() {
            match self.events.try_recv() {
                Ok(event) => {
                    if let Some(event) = self.take_in(event) {
                        self.local.push_back(event);
                    }
                }
                Err(TryRecvError::Empty) => return Ok(false),
                Err(TryRecvError::Disconnected) => return Err(Error::DeviceClosed),
            }
        }
        Ok(true)
    }

    /// Waits until an event is ready to take. Cancel-safe: what was taken from the queue waits in
    /// `local`.
    async fn wait(&mut self) -> Result<(), Error> {
        let shared = self.shared.clone();
        loop {
            // Enabled before looking, so that an event queued after the look ends the wait.
            let mut arrived = pin!(shared.arrived.notified());
            arrived.as_mut().enable();
            if self.ready()? {
                return Ok(());
            }
            poll_fn(|cx| if arrived.as_mut().poll(cx).is_ready() { Poll::Ready(()) } else { Poll::Pending }).await;
        }
    }
}

/// How long to wait for an event.
#[derive(Clone, Copy)]
enum Wait {
    No,
    Until(Instant),
    Forever,
}

/// Writes messages to the device in the order given; a frame that can't be written is reported
/// given up. Returns once the channel and the reader are gone, which hold what it reads from: its
/// own handle on what they share is weak, so as not to keep it going, and it holds no sender of
/// events, so that the channel finds the queue closed once the reader stops.
async fn write<Si>(mut sink: Si, mut writing: mpsc::UnboundedReceiver<Writing>, shared: Weak<Shared>)
where
    Si: Sink<KvaserMessage, Error = std::io::Error> + Unpin,
{
    while let Some(Writing { msg, transaction }) = writing.recv().await {
        if let Err(e) = sink.send(msg).await {
            warn!("Failed to send to the device: {e}");
            let Some(shared) = shared.upgrade() else { break };
            if let Some(transaction) = transaction {
                let id = shared.pending.lock().unwrap_or_else(PoisonError::into_inner).frames.remove(&transaction);
                if let Some(id) = id {
                    shared.counts.tx_failed.fetch_add(1, Ordering::Relaxed);
                    shared.lose(id, Failure::GaveUp);
                }
            }
        }
    }
}

/// Reads the device until it goes or the channel is dropped: acknowledgements become reports,
/// frames and changes of bus state events.
async fn read<St>(mut stream: St, shared: Arc<Shared>, events: SyncSender<Event<CanFrame, u64>>, mut closed: mpsc::Receiver<()>, capacity: usize)
where
    St: Stream<Item = Result<KvaserMessage, std::io::Error>> + Unpin,
{
    let mut poll = tokio::time::interval(STATE_POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut errors_seen = false;
    loop {
        let msg = tokio::select! {
            msg = stream.next() => match msg {
                Some(Ok(msg)) => msg,
                Some(Err(e)) => {
                    warn!("Failed to read from the device: {e}");
                    break;
                }
                None => break,
            },
            _ = poll.tick() => {
                if errors_seen || shared.bus.get().0 != BusState::ErrorActive {
                    errors_seen = false;
                    shared.ask_state();
                }
                continue;
            }
            _ = closed.recv() => break,
        };
        match msg {
            KvaserMessage::TransmitAcknowledge { transaction, data, .. } => {
                let id = shared.pending.lock().unwrap_or_else(PoisonError::into_inner).frames.remove(&transaction);
                if let Some(id) = id {
                    shared.report(&events, id, Outcome::Sent(ack_time(&data)));
                } else {
                    debug!("Acknowledgement of transaction {transaction} with nothing outstanding");
                }
            }
            KvaserMessage::FlushQueueReply { .. } => {
                let failed: Vec<(TransmitId, Failure)> = {
                    let mut pending = shared.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    match pending.flushing.take() {
                        Some((flushed, why)) => flushed.iter().filter_map(|transaction| pending.frames.remove(transaction)).map(|id| (id, why)).collect(),
                        None => Vec::new(),
                    }
                };
                for (id, why) in failed {
                    shared.report(&events, id, Outcome::Failed(why));
                }
            }
            KvaserMessage::ChipState { tx_errors, rx_errors, bus_status: status, .. } | KvaserMessage::CanErrorEvent { tx_errors, rx_errors, bus_status: status, .. } => {
                let before = shared.bus.get().0;
                shared.bus.update(status, ErrorCounters { transmit: tx_errors, receive: rx_errors });
                let now = shared.bus.get().0;
                if now != before {
                    shared.enqueue(&events, Event::BusStateChanged(now), keep_for_reports(capacity));
                }
                if status & (bus_status::BUS_OFF | bus_status::BUS_RESET) != 0 {
                    shared.flush(Failure::BusOff);
                }
            }
            KvaserMessage::ChipStopped { .. } => shared.flush(Failure::GaveUp),
            msg => {
                let msg_flags = match &msg {
                    KvaserMessage::LogMessage { flags, .. } => *flags,
                    KvaserMessage::ReceiveStandard(rx) | KvaserMessage::ReceiveExtended(rx) => rx.flags(),
                    _ => 0,
                };
                if msg_flags & flags::OVERRUN != 0 {
                    shared.counts.rx_overruns.fetch_add(1, Ordering::Relaxed);
                }
                if is_error_frame(&msg) {
                    errors_seen = true;
                    shared.counts.bus_errors.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(frame) = received_frame(&msg) {
                    shared.counts.rx_frames.fetch_add(1, Ordering::Relaxed);
                    if !shared.enqueue(&events, Event::Received(frame), keep_for_state(capacity)) {
                        shared.counts.rx_dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }
    // Closed before the wake, so that a woken channel finds it closed.
    drop(events);
    shared.arrived.notify_one();
}

/// The bus time in an acknowledgement: its first six bytes, in the device's ticks, as a received
/// frame's.
fn ack_time(data: &[u8]) -> u64 {
    data.get(..6).map_or(0, |bytes| bytes.iter().rev().fold(0, |time, &byte| time << 8 | u64::from(byte)))
}

impl ConfirmedTransmit<CanFrame> for ConfirmedChannel {
    type Error = Error;

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn try_transmit(&mut self, frame: &CanFrame) -> Result<TransmitId, TryTransmitError<Error>> {
        self.reap();
        // Until its report is taken, a frame counts against the capacity.
        if self.order.unreported(&self.local) >= self.capacity {
            return Err(TryTransmitError::Full);
        }
        let id = TransmitId(self.next_id);
        let mut pending = self.shared.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let transaction = pending.allocate();
        // Under the lock, so that it goes to the device after any flush asked for before it.
        let writing = Writing {
            msg: transmit_message(frame, transaction),
            transaction: Some(transaction),
        };
        if self.shared.writer.send(writing).is_err() {
            return Err(TryTransmitError::Backend(Error::DeviceClosed));
        }
        pending.frames.insert(transaction, id);
        drop(pending);
        self.next_id = self.next_id.wrapping_add(1);
        self.order.handed(id);
        Ok(id)
    }
}

impl ReceiveEvents<CanFrame> for ConfirmedChannel {
    type Error = Error;
    type Timestamp = u64;

    fn receive_event(&mut self) -> Result<Event<CanFrame, u64>, Error> {
        self.next(Wait::Forever)?.ok_or(Error::DeviceClosed)
    }

    fn try_receive_event(&mut self) -> Result<Option<Event<CanFrame, u64>>, Error> {
        self.next(Wait::No)
    }

    fn receive_event_timeout(&mut self, timeout: Duration) -> Result<Option<Event<CanFrame, u64>>, Error> {
        self.next(Wait::Until(Instant::now() + timeout))
    }
}

impl AsyncReceiveEvents<CanFrame> for ConfirmedChannel {
    fn wait_event(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        self.wait()
    }
}

impl BusStatus for ConfirmedChannel {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.shared.bus.get().0)
    }

    /// [`Error::Unsupported`]: see [`KvaserLeaf::channels`](crate::KvaserLeaf::channels).
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Err(Error::Unsupported)
    }
}

/// Does nothing: the device recovers from bus-off by itself, and the channel reports the return
/// as the chip state it asks for says it ([`Event::BusStateChanged`]).
impl Recover for ConfirmedChannel {
    type Error = Error;

    fn recover(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// The counts since the channel started. Arbitration lost isn't counted, as the device doesn't
/// report it per attempt. Bus errors are the error frames the device reports. Overruns are the
/// frames the device flagged as coming after frames it lost, which may be more than one each.
impl Statistics for ConfirmedChannel {
    type Error = Error;

    fn statistics(&self) -> Result<BusStatistics, Error> {
        let counts = &self.shared.counts;
        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let overruns = load(&counts.rx_overruns);
        let mut statistics = BusStatistics::default();
        statistics.rx_frames = Some(load(&counts.rx_frames));
        statistics.tx_frames = Some(load(&counts.tx_frames));
        statistics.rx_dropped = Some(load(&counts.rx_dropped) + overruns);
        statistics.rx_overruns = Some(overruns);
        statistics.bus_errors = Some(load(&counts.bus_errors));
        statistics.tx_failed = Some(load(&counts.tx_failed));
        Ok(statistics)
    }
}

/// Transmissions handed over and not yet reported, and reports held until those of the frames
/// handed over before them are made.
struct InOrder<T> {
    /// Handed over and not yet reported, oldest first.
    waiting: VecDeque<TransmitId>,
    held: Vec<(TransmitId, Outcome<T>)>,
}

impl<T> Default for InOrder<T> {
    fn default() -> Self {
        Self { waiting: VecDeque::new(), held: Vec::new() }
    }
}

impl<T> InOrder<T> {
    fn handed(&mut self, id: TransmitId) {
        self.waiting.push_back(id);
    }

    /// How many transmissions handed over haven't had their report taken: those waiting, and
    /// those whose report is `ready` and not yet read.
    fn unreported<F>(&self, ready: &VecDeque<Event<F, T>>) -> usize {
        self.waiting.len() + ready.iter().filter(|event| matches!(event, Event::Transmitted { .. })).count()
    }

    /// Puts transmission `id`'s report in `ready`, and those held for it after it, if it is the
    /// oldest waiting; otherwise holds it.
    fn report<F>(&mut self, id: TransmitId, outcome: Outcome<T>, ready: &mut VecDeque<Event<F, T>>) {
        if !self.waiting.contains(&id) {
            // Not one waiting (it can't happen): passed on as it is.
            ready.push_back(Event::Transmitted { id, outcome });
            return;
        }
        self.held.push((id, outcome));
        while let Some(&oldest) = self.waiting.front() {
            let Some(at) = self.held.iter().position(|(held, _)| *held == oldest) else { break };
            let (id, outcome) = self.held.swap_remove(at);
            self.waiting.pop_front();
            ready.push_back(Event::Transmitted { id, outcome });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use can_hal::CanId;
    use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};

    type Messages = UnboundedSender<Result<KvaserMessage, std::io::Error>>;

    const WAIT: Duration = Duration::from_millis(200);

    /// A channel over in-memory queues, with a sender of what the device sends and a receiver of
    /// what is sent to it.
    fn channel(max_outstanding_tx: u16) -> (ConfirmedChannel, Messages, UnboundedReceiver<KvaserMessage>) {
        let (sink, sent) = unbounded();
        let sink = sink.sink_map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        let (messages, stream) = unbounded();
        (ConfirmedChannel::spawn(sink, stream, max_outstanding_tx), messages, sent)
    }

    fn frame() -> CanFrame {
        CanFrame::new(CanId::Standard(0x123), b"data").unwrap()
    }

    /// An acknowledgement at bus time `time`, as the device sends it: six bytes of time and two
    /// more.
    #[expect(clippy::unnecessary_wraps, reason = "as the stream of messages carries it")]
    fn ack(transaction: u8, time: u64) -> Result<KvaserMessage, std::io::Error> {
        let mut data = time.to_le_bytes()[..6].to_vec();
        data.extend([0, 0]);
        Ok(KvaserMessage::TransmitAcknowledge { channel: 0, transaction, data })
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
    fn log_message(flags: u8, id: u32) -> Result<KvaserMessage, std::io::Error> {
        Ok(KvaserMessage::LogMessage {
            channel: 0,
            flags,
            timestamp: 7,
            dlc: 2,
            time_offset: 0,
            id,
            extended: false,
            data: vec![1, 2, 0, 0, 0, 0, 0, 0],
        })
    }

    /// The next message sent to the device, chip state requests aside.
    async fn sent_message(sent: &mut UnboundedReceiver<KvaserMessage>) -> KvaserMessage {
        loop {
            match tokio::time::timeout(WAIT, sent.next()).await.expect("a message sent").expect("the sink open") {
                KvaserMessage::GetChipState { .. } => {}
                msg => return msg,
            }
        }
    }

    async fn transaction(sent: &mut UnboundedReceiver<KvaserMessage>) -> u8 {
        match sent_message(sent).await {
            KvaserMessage::TransmitStandard(msg) | KvaserMessage::TransmitExtended(msg) => msg.transaction(),
            other => panic!("expected a frame, got {other:?}"),
        }
    }

    async fn event(channel: &mut ConfirmedChannel) -> Event<CanFrame, u64> {
        tokio::time::timeout(WAIT, channel.next_event()).await.expect("an event").expect("the channel open")
    }

    fn report(event: &Event<CanFrame, u64>) -> (u32, Outcome<u64>) {
        match event {
            Event::Transmitted { id, outcome } => (id.0, *outcome),
            other => panic!("expected a report, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn reports_come_in_hand_over_order_with_the_bus_time() {
        let (mut channel, messages, mut sent) = channel(8);
        for _ in 0..3 {
            channel.try_transmit(&frame()).unwrap();
        }
        let transactions = [transaction(&mut sent).await, transaction(&mut sent).await, transaction(&mut sent).await];
        messages.unbounded_send(ack(transactions[1], 20)).unwrap();
        messages.unbounded_send(ack(transactions[0], 10)).unwrap();
        messages.unbounded_send(ack(transactions[2], 0x0102_0304_0506)).unwrap();
        assert_eq!(report(&event(&mut channel).await), (0, Outcome::Sent(10)));
        assert_eq!(report(&event(&mut channel).await), (1, Outcome::Sent(20)));
        assert_eq!(report(&event(&mut channel).await), (2, Outcome::Sent(0x0102_0304_0506)));
    }

    #[tokio::test]
    async fn a_frame_counts_until_its_report_is_taken() {
        let (mut channel, messages, mut sent) = channel(2);
        assert_eq!(ConfirmedTransmit::capacity(&channel), 2);
        channel.try_transmit(&frame()).unwrap();
        channel.try_transmit(&frame()).unwrap();
        assert!(matches!(channel.try_transmit(&frame()), Err(TryTransmitError::Full)));
        let first = transaction(&mut sent).await;
        messages.unbounded_send(ack(first, 1)).unwrap();
        tokio::time::sleep(WAIT / 4).await;
        assert!(matches!(channel.try_transmit(&frame()), Err(TryTransmitError::Full)), "reported, not yet taken");
        assert_eq!(report(&event(&mut channel).await), (0, Outcome::Sent(1)));
        channel.try_transmit(&frame()).unwrap();
    }

    #[tokio::test]
    async fn bus_off_fails_what_the_flush_took() {
        let (mut channel, messages, mut sent) = channel(8);
        for _ in 0..3 {
            channel.try_transmit(&frame()).unwrap();
        }
        let transactions = [transaction(&mut sent).await, transaction(&mut sent).await, transaction(&mut sent).await];
        messages.unbounded_send(chip_state(bus_status::BUS_OFF)).unwrap();
        assert!(matches!(sent_message(&mut sent).await, KvaserMessage::FlushQueue { .. }));
        // Handed over after the flush: not the flush's.
        channel.try_transmit(&frame()).unwrap();
        let after = transaction(&mut sent).await;
        // Sent before the device answered the flush.
        messages.unbounded_send(ack(transactions[0], 5)).unwrap();
        messages.unbounded_send(Ok(KvaserMessage::FlushQueueReply { data: vec![0; 6] })).unwrap();
        assert!(matches!(event(&mut channel).await, Event::BusStateChanged(BusState::BusOff)));
        assert_eq!(report(&event(&mut channel).await), (0, Outcome::Sent(5)));
        assert_eq!(report(&event(&mut channel).await), (1, Outcome::Failed(Failure::BusOff)));
        assert_eq!(report(&event(&mut channel).await), (2, Outcome::Failed(Failure::BusOff)));
        messages.unbounded_send(ack(after, 9)).unwrap();
        assert_eq!(report(&event(&mut channel).await), (3, Outcome::Sent(9)));
        let statistics = channel.statistics().unwrap();
        assert_eq!((statistics.tx_frames, statistics.tx_failed), (Some(2), Some(2)));
    }

    #[tokio::test]
    async fn a_frame_the_device_cannot_take_is_given_up() {
        let (mut channel, _messages, sent) = channel(8);
        drop(sent);
        channel.try_transmit(&frame()).unwrap();
        assert_eq!(report(&event(&mut channel).await), (0, Outcome::Failed(Failure::GaveUp)));
        assert_eq!(channel.statistics().unwrap().tx_failed, Some(1));
    }

    #[tokio::test]
    async fn frames_errors_and_overruns_are_counted() {
        let (mut channel, messages, _sent) = channel(8);
        messages.unbounded_send(log_message(0, 0x100)).unwrap();
        messages.unbounded_send(log_message(flags::ERROR_FRAME, 0)).unwrap();
        messages.unbounded_send(log_message(flags::OVERRUN, 0x101)).unwrap();
        messages.unbounded_send(log_message(0, 0x102)).unwrap();
        for id in [0x100, 0x102] {
            match event(&mut channel).await {
                Event::Received(received) => {
                    assert_eq!(received.frame().id(), CanId::Standard(id));
                    assert_eq!(*received.timestamp(), 7);
                }
                other => panic!("expected a frame, got {other:?}"),
            }
        }
        let statistics = channel.statistics().unwrap();
        assert_eq!(statistics.rx_frames, Some(2));
        assert_eq!(statistics.bus_errors, Some(1));
        assert_eq!(statistics.rx_overruns, Some(1));
        assert_eq!(statistics.rx_dropped, Some(1));
        assert_eq!(statistics.arbitration_lost, None);
    }

    #[tokio::test]
    async fn changes_of_state_are_events() {
        let (mut channel, messages, _sent) = channel(8);
        messages.unbounded_send(chip_state(bus_status::BUS_PASSIVE)).unwrap();
        messages.unbounded_send(chip_state(bus_status::BUS_PASSIVE)).unwrap();
        messages.unbounded_send(chip_state(0)).unwrap();
        assert!(matches!(event(&mut channel).await, Event::BusStateChanged(BusState::ErrorPassive)));
        assert!(matches!(event(&mut channel).await, Event::BusStateChanged(BusState::ErrorActive)));
        assert_eq!(channel.bus_state().unwrap(), BusState::ErrorActive);
        assert!(channel.recover().is_ok());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_device_going_closes_the_channel() {
        let (mut channel, messages, _sent) = channel(8);
        messages.unbounded_send(log_message(0, 0x100)).unwrap();
        drop(messages);
        assert!(matches!(channel.receive_event_timeout(WAIT), Ok(Some(Event::Received(_)))));
        assert!(matches!(channel.receive_event_timeout(WAIT), Err(Error::DeviceClosed)));
        assert!(matches!(tokio::time::timeout(WAIT, channel.next_event()).await, Ok(Err(Error::DeviceClosed))));
    }

    #[tokio::test]
    async fn dropping_the_channel_stops_its_tasks() {
        let (channel, _messages, sent) = channel(8);
        drop(channel);
        // The sink is dropped once the writer stops.
        tokio::time::timeout(WAIT, sent.collect::<Vec<_>>()).await.expect("the writer stops");
    }

    #[test]
    fn transaction_ids_skip_none_and_those_in_use() {
        let mut pending = Pending { next: 254, ..Pending::default() };
        pending.frames.insert(1, TransmitId(0));
        assert_eq!(pending.allocate(), 255);
        assert_eq!(pending.allocate(), 2);
    }
}
