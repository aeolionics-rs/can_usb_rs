//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! A channel for can-hal's confirmed transmission: [`ConfirmedTransmit`]
//! and [`ReceiveEvents`], on a device with transmit confirmation
//! ([`feature::TX_CONFIRMATION`]).
//!
//! The device's echoes and the frames it receives come in on one endpoint,
//! in the order they were on the bus, and the reader puts both in one queue
//! of [`Event`]s, so each [`Event::Transmitted`] comes in its place among
//! the frames received, as can-hal's confirmed channels promise.

use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver as EventQueue, RecvTimeoutError, SyncSender, TryRecvError};
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use can_hal::async_channel::AsyncReceiveEvents;
use can_hal::{Abort, AbortError, BusState, BusStatistics, BusStatus, CanFrame, ConfirmedTransmit, ErrorCounters, Event, Failure, Frame, Outcome, ReceiveEvents, Recover, Statistics, Timestamped, TransmitId, TryTransmitError};
use gs_usb_protocol::{AbortRequest, FD_TS_LEN, Request, feature};
use nusb::transfer::{Buffer, Bulk, Completion, In, Out};
use nusb::{Endpoint, Interface, MaybeFuture};
use tokio::sync::TryAcquireError;
use tracing::warn;

use crate::Error;
use crate::channel::{Done, ECHO_SLOTS, Guard, Settings, Shared, Sink, Slot, Timestamp, TxFailure, read, to_host};

/// How many events wait to be read before more are dropped.
const EVENT_QUEUE_LEN: usize = 1024;

/// The places in the queue that changes of state leave free: one for each
/// report that can be waiting, as a frame counts against the capacity
/// until its report is taken.
pub(crate) const KEEP_FOR_REPORTS: usize = ECHO_SLOTS;

/// The places that received frames and bus errors leave free: those for
/// the reports, and for the changes one error frame can make (of bus state
/// and of the warning level).
pub(crate) const KEEP_FOR_STATE: usize = KEEP_FOR_REPORTS + 2;

/// Queues `event` for the channel if `keep` places would still be free
/// after it.
pub(crate) fn enqueue<E>(events: &SyncSender<E>, shared: &Shared, event: E, keep: usize) -> bool {
    // Counted before it goes in, so that the count is never less than what
    // waits: the channel may take it at once.
    let queued = shared.queued.fetch_add(1, Ordering::AcqRel);
    if queued + keep < EVENT_QUEUE_LEN && events.try_send(event).is_ok() {
        return true;
    }
    shared.queued.fetch_sub(1, Ordering::AcqRel);
    false
}

/// A started channel with can-hal's confirmed transmission: frames handed
/// over with [`ConfirmedTransmit::try_transmit`] are reported, sent or not,
/// by an [`Event::Transmitted`] among the frames received. Made by
/// [`GsUsb::start_confirmed`](crate::GsUsb::start_confirmed); dropping it
/// stops the channel.
///
/// It implements the traits for [`Frame`] and, on a classic channel's
/// terms, for [`CanFrame`] (FD frames received are then skipped). Events
/// can be waited for blocking, with [`ReceiveEvents`], or in a task, with
/// [`AsyncReceiveEvents`]; either way the channel needs a tokio runtime
/// running, as the device is read by a task of its own.
///
/// The device's error frames come as [`Event::BusStateChanged`],
/// [`Event::ErrorWarning`] and, if the channel was started with
/// [`Settings::bus_errors`](crate::Settings::bus_errors),
/// [`Event::BusError`]; what else they say (lost arbitration, overflows)
/// isn't passed on.
///
/// Reports come in the order the frames were handed over, as can-hal
/// requires: the device's echoes do, and a frame that never reached the
/// device is reported after the frames before it.
///
/// A frame counts against the [`capacity`](ConfirmedTransmit::capacity)
/// until its report is taken, as can-hal asks, so there is always room in
/// the queue for the reports: a reader that falls behind loses received
/// frames (counted as dropped) and never a report. Were one not queued
/// all the same, it would be made here as [`Failure::Unconfirmed`].
pub struct ConfirmedChannel {
    out: Endpoint<Bulk, Out>,
    channel: u8,
    fd: bool,
    listen_only: bool,
    /// Whether the device reports bus errors, and so they are counted.
    bus_errors: bool,
    shared: Arc<Shared>,
    guard: Arc<Guard>,
    events: EventQueue<Event<Frame, Timestamp>>,
    /// Events ready to be read: the device's, and reports made here
    /// (frames whose OUT transfer failed, reports the reader lost), each
    /// report in its place in the order of handing over.
    local: VecDeque<Event<Frame, Timestamp>>,
    /// Puts reports in the order of handing over.
    order: InOrder<Timestamp>,
    /// The slots of the OUT transfers not yet reaped, in submission order.
    submitted: VecDeque<(usize, u64)>,
    next_id: u32,
}

/// Opens the endpoints and starts the reader; the caller then starts the
/// channel.
pub(crate) fn open(interface: &Interface, index: u16, channel: u8, endpoints: (u8, u8), settings: &Settings, flags: u32) -> Result<ConfirmedChannel, Error> {
    let timestamped = flags & feature::HW_TIMESTAMP != 0;
    let bulk_in = interface.endpoint::<Bulk, In>(endpoints.0)?;
    let out = interface.endpoint::<Bulk, Out>(endpoints.1)?;
    let shared = Arc::new(Shared::new(true));
    let (sender, events) = std::sync::mpsc::sync_channel(EVENT_QUEUE_LEN);
    let reader = tokio::spawn(read(bulk_in, Sink::Confirmed(sender), shared.clone(), channel, timestamped));
    let guard = Arc::new(Guard {
        interface: interface.clone(),
        index,
        channel,
        reader,
    });
    Ok(ConfirmedChannel {
        out,
        channel,
        fd: settings.data.is_some(),
        listen_only: settings.listen_only,
        bus_errors: settings.bus_errors,
        shared,
        guard,
        events,
        local: VecDeque::new(),
        order: InOrder::default(),
        submitted: VecDeque::new(),
        next_id: 0,
    })
}

/// can-hal's outcome of a transmission, from its echo.
pub(crate) fn outcome(result: Result<Timestamp, TxFailure>) -> Outcome<Timestamp> {
    match result {
        Ok(timestamp) => Outcome::Sent(timestamp),
        Err(TxFailure::Aborted) => Outcome::Aborted(Abort::Confirmed),
        Err(TxFailure::AbortedUnconfirmed) => Outcome::Aborted(Abort::Unconfirmed),
        // It may have been sent: the device lost its report, or gave a reason
        // this driver doesn't know.
        Err(TxFailure::Unconfirmed | TxFailure::Other(_)) => Outcome::Failed(Failure::Unconfirmed),
        // Given up, not sent: dropped on going bus-off, or a single-shot
        // attempt that failed.
        Err(TxFailure::BusOff) => Outcome::Failed(Failure::BusOff),
        Err(TxFailure::LostArbitration) => Outcome::Failed(Failure::ArbitrationLost),
        Err(TxFailure::TxError) => Outcome::Failed(Failure::BusError),
        Err(TxFailure::GaveUp) => Outcome::Failed(Failure::GaveUp),
    }
}

/// Transmissions handed over and not yet reported, and reports held until
/// those of the frames handed over before them are made.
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

    /// How many transmissions handed over haven't had their report taken:
    /// those waiting, and those whose report is `ready` and not yet read.
    fn unreported<F>(&self, ready: &VecDeque<Event<F, T>>) -> usize {
        self.waiting.len() + ready.iter().filter(|event| matches!(event, Event::Transmitted { .. })).count()
    }

    /// Puts transmission `id`'s report in `ready`, and those held for it
    /// after it, if it is the oldest waiting; otherwise holds it.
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

/// How long to wait for an event.
#[derive(Clone, Copy)]
enum Wait {
    No,
    Until(Instant),
    Forever,
}

impl ConfirmedChannel {
    /// Collects the OUT transfers that have finished; a frame whose transfer
    /// failed never reached the device, and is reported given up.
    fn reap(&mut self) {
        while self.out.pending() > 0 {
            let Some(completion) = self.out.wait_next_complete(Duration::ZERO) else { break };
            self.reaped(&completion);
        }
        let lost = core::mem::take(&mut *self.shared.lost.lock().unwrap_or_else(PoisonError::into_inner));
        for id in lost {
            self.report(id, Outcome::Failed(Failure::Unconfirmed));
        }
    }

    /// Settles the oldest OUT transfer, which `completion` ended.
    fn reaped(&mut self, completion: &Completion) {
        let Some((index, seq)) = self.submitted.pop_front() else { return };
        if let Err(e) = completion.status {
            warn!("gs_usb: frame {index} not sent to the device: {e}");
            let failed = {
                let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
                let slot = slots.get_mut(index).and_then(|entry| entry.take_if(|slot| slot.seq == seq));
                if slot.is_some() {
                    // It never reached the device.
                    self.shared.sent_by_slot[index].fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                }
                slot.and_then(|slot| match slot.done {
                    Some(Done::Confirmed(id)) => Some(id),
                    _ => None,
                })
            };
            if let Some(id) = failed {
                self.shared.counts.tx_failed.fetch_add(1, Ordering::Relaxed);
                self.report(id, Outcome::Failed(Failure::GaveUp));
            }
        }
    }

    /// Takes in an event from the reader's queue: a report goes in its
    /// place among the reports, or is held for an earlier one's; anything
    /// else is returned.
    fn take_in(&mut self, event: Event<Frame, Timestamp>) -> Option<Event<Frame, Timestamp>> {
        self.shared.queued.fetch_sub(1, Ordering::AcqRel);
        match event {
            Event::Transmitted { id, outcome } => {
                self.report(id, outcome);
                None
            }
            event => Some(event),
        }
    }

    /// Whether an event is ready to take without waiting: in `local`, or
    /// moved there from the reader's queue.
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
                Err(TryRecvError::Disconnected) => return Err(Error::Stopped),
            }
        }
        Ok(true)
    }

    /// Waits until an event is ready to take, as [`ready`](Self::ready)
    /// says: woken by the reader, or by an OUT transfer ending (one that
    /// failed is reported here). Cancel-safe: what was taken from the
    /// queue waits in `local`, and a completion is settled as soon as it
    /// is polled.
    async fn wait(&mut self) -> Result<(), Error> {
        let shared = self.shared.clone();
        loop {
            // Enabled before looking, so that an event queued after the look
            // ends the wait.
            let mut arrived = pin!(shared.arrived.notified());
            arrived.as_mut().enable();
            if self.ready()? {
                return Ok(());
            }
            poll_fn(|cx| {
                if arrived.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
                if self.out.pending() > 0
                    && let Poll::Ready(completion) = self.out.poll_next_complete(cx)
                {
                    self.reaped(&completion);
                    return Poll::Ready(());
                }
                Poll::Pending
            })
            .await;
        }
    }

    /// Makes transmission `id`'s report ready once those of the frames
    /// handed over before it are, holding it until then.
    fn report(&mut self, id: TransmitId, outcome: Outcome<Timestamp>) {
        self.order.report(id, outcome, &mut self.local);
    }

    /// The next event, waiting as `wait` says.
    fn next(&mut self, wait: Wait) -> Result<Option<Event<Frame, Timestamp>>, Error> {
        loop {
            self.reap();
            if let Some(event) = self.local.pop_front() {
                return Ok(Some(event));
            }
            let event = match wait {
                Wait::No => match self.events.try_recv() {
                    Ok(event) => event,
                    Err(TryRecvError::Empty) => return Ok(None),
                    Err(TryRecvError::Disconnected) => return Err(Error::Stopped),
                },
                Wait::Until(deadline) => match self.events.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                    Ok(event) => event,
                    Err(RecvTimeoutError::Timeout) => return Ok(None),
                    Err(RecvTimeoutError::Disconnected) => return Err(Error::Stopped),
                },
                Wait::Forever => self.events.recv().map_err(|_| Error::Stopped)?,
            };
            if let Some(event) = self.take_in(event) {
                return Ok(Some(event));
            }
        }
    }

    /// The next event on a classic channel's terms, waiting as `wait` says:
    /// FD frames received are skipped.
    fn next_classic(&mut self, wait: Wait) -> Result<Option<Event<CanFrame, Timestamp>>, Error> {
        loop {
            let Some(event) = self.next(wait)? else { return Ok(None) };
            return Ok(Some(match event {
                Event::Received(received) => {
                    let timestamp = *received.timestamp();
                    match received.into_frame() {
                        Frame::Can(frame) => Event::Received(Timestamped::new(frame, timestamp)),
                        Frame::Fd(_) => continue,
                    }
                }
                Event::Transmitted { id, outcome } => Event::Transmitted { id, outcome },
                Event::BusStateChanged(state) => Event::BusStateChanged(state),
                Event::ErrorWarning(warning) => Event::ErrorWarning(warning),
                Event::BusError(kind) => Event::BusError(kind),
                // Kinds can-hal adds later.
                _ => continue,
            }));
        }
    }

    fn transmit(&mut self, frame: &Frame) -> Result<TransmitId, TryTransmitError<Error>> {
        self.reap();
        if self.listen_only {
            return Err(TryTransmitError::Backend(Error::ListenOnly));
        }
        if matches!(frame, Frame::Fd(_)) && !self.fd {
            return Err(TryTransmitError::Backend(Error::NotFd));
        }
        // Until its report is taken, a frame counts against the capacity.
        if self.order.unreported(&self.local) >= ECHO_SLOTS {
            return Err(TryTransmitError::Full);
        }
        let permit = match self.shared.permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Err(TryTransmitError::Full),
            Err(TryAcquireError::Closed) => return Err(TryTransmitError::Backend(Error::Stopped)),
        };
        let id = TransmitId(self.next_id);
        self.next_id = self.next_id.wrapping_add(1);
        let seq = self.shared.sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let index = {
            let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
            if self.shared.permits.is_closed() {
                return Err(TryTransmitError::Backend(Error::Stopped));
            }
            let index = slots.iter().position(Option::is_none).ok_or(TryTransmitError::Backend(Error::Stopped))?;
            let mut slot = Slot::new(permit, seq, Done::Confirmed(id));
            slot.count = self.shared.sent_by_slot[index].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            slots[index] = Some(slot);
            index
        };
        let mut buf = [0; FD_TS_LEN];
        #[expect(clippy::cast_possible_truncation, reason = "fewer than ECHO_SLOTS (10)")]
        let bytes = to_host(frame, index as u32, self.channel).encode(&mut buf);
        self.order.handed(id);
        self.out.submit(Buffer::from(bytes));
        self.submitted.push_back((index, seq));
        Ok(id)
    }

    /// Asks the device to withdraw transmission `id`, as
    /// [`Transmitter::abort`](crate::Transmitter::abort) does, blocking until
    /// it has the request.
    fn request_abort(&mut self, id: TransmitId) -> Result<(), AbortError<Error>> {
        let found = {
            let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.iter_mut().enumerate().find_map(|(index, entry)| {
                let slot = entry.as_mut().filter(|slot| matches!(slot.done, Some(Done::Confirmed(mine)) if mine == id))?;
                slot.aborting = true;
                Some((index, slot.seq, slot.count))
            })
        };
        // Already reported, or unknown.
        let Some((index, seq, count)) = found else { return Ok(()) };
        let mut buf = [0; 8];
        #[expect(clippy::cast_possible_truncation, reason = "fewer than ECHO_SLOTS (10)")]
        let abort = AbortRequest { echo_id: index as u32, count: Some(count) };
        let request = crate::control_out_request(Request::Abort, self.channel.into(), self.guard.index, abort.encode(&mut buf));
        let result = self.guard.interface.control_out(request, crate::CONTROL_TIMEOUT).wait();
        let mut slots = self.shared.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = slots.get_mut(index)
            && let Some(slot) = entry.as_mut()
            && slot.seq == seq
        {
            if slot.done.is_none() {
                // Reported meanwhile: the slot can go now.
                *entry = None;
            } else {
                slot.aborting = false;
            }
        }
        result.map_err(|e| AbortError::Backend(Error::Transfer(e)))
    }
}

impl ConfirmedTransmit<Frame> for ConfirmedChannel {
    type Error = Error;

    fn capacity(&self) -> usize {
        ECHO_SLOTS
    }

    /// Hands `frame` to the device without waiting for USB; it is reported
    /// given up if it doesn't reach the device.
    fn try_transmit(&mut self, frame: &Frame) -> Result<TransmitId, TryTransmitError<Error>> {
        self.transmit(frame)
    }

    fn abort(&mut self, id: TransmitId) -> Result<(), AbortError<Error>> {
        self.request_abort(id)
    }
}

impl ConfirmedTransmit<CanFrame> for ConfirmedChannel {
    type Error = Error;

    fn capacity(&self) -> usize {
        ECHO_SLOTS
    }

    fn try_transmit(&mut self, frame: &CanFrame) -> Result<TransmitId, TryTransmitError<Error>> {
        self.transmit(&Frame::Can(frame.clone()))
    }

    fn abort(&mut self, id: TransmitId) -> Result<(), AbortError<Error>> {
        self.request_abort(id)
    }
}

impl ReceiveEvents<Frame> for ConfirmedChannel {
    type Error = Error;
    type Timestamp = Timestamp;

    fn receive_event(&mut self) -> Result<Event<Frame, Timestamp>, Error> {
        self.next(Wait::Forever)?.ok_or(Error::Stopped)
    }

    fn try_receive_event(&mut self) -> Result<Option<Event<Frame, Timestamp>>, Error> {
        self.next(Wait::No)
    }

    fn receive_event_timeout(&mut self, timeout: Duration) -> Result<Option<Event<Frame, Timestamp>>, Error> {
        self.next(Wait::Until(Instant::now() + timeout))
    }
}

impl ReceiveEvents<CanFrame> for ConfirmedChannel {
    type Error = Error;
    type Timestamp = Timestamp;

    fn receive_event(&mut self) -> Result<Event<CanFrame, Timestamp>, Error> {
        self.next_classic(Wait::Forever)?.ok_or(Error::Stopped)
    }

    fn try_receive_event(&mut self) -> Result<Option<Event<CanFrame, Timestamp>>, Error> {
        self.next_classic(Wait::No)
    }

    fn receive_event_timeout(&mut self, timeout: Duration) -> Result<Option<Event<CanFrame, Timestamp>>, Error> {
        self.next_classic(Wait::Until(Instant::now() + timeout))
    }
}

impl AsyncReceiveEvents<Frame> for ConfirmedChannel {
    fn wait_event(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        self.wait()
    }
}

/// A wait may end with only an FD frame ready, which the classic view
/// skips: [`AsyncReceiveEvents::next_event`] then waits again.
impl AsyncReceiveEvents<CanFrame> for ConfirmedChannel {
    fn wait_event(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        self.wait()
    }
}

impl BusStatus for ConfirmedChannel {
    type Error = Error;

    fn bus_state(&self) -> Result<BusState, Error> {
        Ok(self.shared.bus().0)
    }

    /// As of the last error frame that carried them.
    fn error_counters(&self) -> Result<ErrorCounters, Error> {
        Ok(self.shared.bus().1)
    }
}

/// Does nothing: the device recovers from bus-off by itself, as candleLight
/// and ferrocan do, and the channel reports the return as the device's
/// error frames say it ([`Event::BusStateChanged`]). A device that stays
/// off the bus until the host acts would need the channel reset and
/// started again, and `gs_usb` doesn't say what a device does at a reset
/// with frames still waiting for their echo.
impl Recover for ConfirmedChannel {
    type Error = Error;

    fn recover(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// The counts since the channel started. Arbitration lost isn't counted,
/// as `gs_usb` devices don't report it per attempt; bus errors are counted
/// only if the channel was started with
/// [`Settings::bus_errors`](crate::Settings::bus_errors), as otherwise
/// the device doesn't report them. Overruns are the times the device
/// flagged a frame as coming after frames it lost, which may be more than
/// one each.
impl Statistics for ConfirmedChannel {
    type Error = Error;

    fn statistics(&self) -> Result<BusStatistics, Error> {
        let counts = &self.shared.counts;
        let load = |count: &std::sync::atomic::AtomicU64| count.load(Ordering::Relaxed);
        let overruns = self.shared.overflows();
        let mut statistics = BusStatistics::default();
        statistics.rx_frames = Some(load(&counts.rx_frames));
        statistics.tx_frames = Some(load(&counts.tx_frames));
        statistics.rx_dropped = Some(load(&counts.rx_dropped) + overruns);
        statistics.rx_overruns = Some(overruns);
        statistics.bus_errors = self.bus_errors.then(|| load(&counts.bus_errors));
        statistics.tx_failed = Some(load(&counts.tx_failed));
        Ok(statistics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamp() -> Timestamp {
        Timestamp::for_test()
    }

    fn ids(ready: &VecDeque<Event<Frame, u32>>) -> Vec<u32> {
        ready
            .iter()
            .map(|event| match event {
                Event::Transmitted { id, .. } => id.0,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn reports_in_the_order_handed_over() {
        let mut order = InOrder::<u32>::default();
        let mut ready = VecDeque::new();
        for id in 0..4 {
            order.handed(TransmitId(id));
        }
        // 1 never reached the device, and is held until 0 is reported.
        order.report(TransmitId(1), Outcome::Failed(Failure::GaveUp), &mut ready);
        assert!(ready.is_empty());
        order.report(TransmitId(0), Outcome::Sent(10), &mut ready);
        assert_eq!(ids(&ready), [0, 1]);
        // 3's report comes before 2's lost one is made.
        order.report(TransmitId(3), Outcome::Sent(30), &mut ready);
        assert_eq!(ids(&ready), [0, 1]);
        order.report(TransmitId(2), Outcome::Failed(Failure::Unconfirmed), &mut ready);
        assert_eq!(ids(&ready), [0, 1, 2, 3]);
        assert!(order.waiting.is_empty() && order.held.is_empty());
    }

    #[test]
    fn a_report_not_waited_for_passes() {
        let mut order = InOrder::<u32>::default();
        let mut ready = VecDeque::new();
        order.handed(TransmitId(0));
        order.report(TransmitId(7), Outcome::Sent(1), &mut ready);
        assert_eq!(ids(&ready), [7]);
    }

    #[test]
    fn a_report_counts_until_it_is_read() {
        let mut order = InOrder::<u32>::default();
        let mut ready = VecDeque::<Event<Frame, u32>>::new();
        for id in 0..3 {
            order.handed(TransmitId(id));
        }
        order.report(TransmitId(0), Outcome::Sent(10), &mut ready);
        assert_eq!(order.unreported(&ready), 3);
        ready.pop_front();
        assert_eq!(order.unreported(&ready), 2);
        // Other events don't count.
        ready.push_back(Event::BusStateChanged(BusState::ErrorActive));
        assert_eq!(order.unreported(&ready), 2);
    }

    #[test]
    fn room_is_kept_for_changes_and_reports() {
        let shared = Shared::new(true);
        let (events, queue) = std::sync::mpsc::sync_channel(EVENT_QUEUE_LEN);
        let fill = |keep| (0..=EVENT_QUEUE_LEN).take_while(|_| enqueue(&events, &shared, (), keep)).count();
        assert_eq!(fill(KEEP_FOR_STATE), EVENT_QUEUE_LEN - KEEP_FOR_STATE);
        assert_eq!(fill(KEEP_FOR_REPORTS), KEEP_FOR_STATE - KEEP_FOR_REPORTS);
        assert_eq!(fill(0), KEEP_FOR_REPORTS);
        assert_eq!(shared.queued.load(Ordering::Relaxed), EVENT_QUEUE_LEN);
        // An event taken makes room again.
        queue.recv().unwrap();
        shared.queued.fetch_sub(1, Ordering::AcqRel);
        assert!(!enqueue(&events, &shared, (), KEEP_FOR_STATE));
        assert!(enqueue(&events, &shared, (), 0));
    }

    #[test]
    fn outcomes_from_echoes() {
        assert!(matches!(outcome(Ok(stamp())), Outcome::Sent(_)));
        assert!(matches!(outcome(Err(TxFailure::Aborted)), Outcome::Aborted(Abort::Confirmed)));
        assert!(matches!(outcome(Err(TxFailure::AbortedUnconfirmed)), Outcome::Aborted(Abort::Unconfirmed)));
        assert!(matches!(outcome(Err(TxFailure::Unconfirmed)), Outcome::Failed(Failure::Unconfirmed)));
        assert!(matches!(outcome(Err(TxFailure::Other(9))), Outcome::Failed(Failure::Unconfirmed)));
        assert!(matches!(outcome(Err(TxFailure::GaveUp)), Outcome::Failed(Failure::GaveUp)));
        assert!(matches!(outcome(Err(TxFailure::BusOff)), Outcome::Failed(Failure::BusOff)));
        assert!(matches!(outcome(Err(TxFailure::LostArbitration)), Outcome::Failed(Failure::ArbitrationLost)));
        assert!(matches!(outcome(Err(TxFailure::TxError)), Outcome::Failed(Failure::BusError)));
    }
}
