//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

//! Starts the first Kvaser device for can-hal's confirmed transmission and sends frames through
//! [`ConfirmedTransmit`], printing every [`Event`] in the order it comes: frames received, each
//! transmission's outcome, changes of bus state; and at the end the channel's [`Statistics`].
//! Events are read with the blocking [`ReceiveEvents`], or with `--async` with
//! [`AsyncReceiveEvents`] (each wait given up after 10 ms, which loses nothing as the wait is
//! cancel-safe). A plain `main` with a tokio runtime alongside for the driver's tasks.
//!
//! ```text
//! cargo run --example confirmed -- [--count 5] [--id 7F0] [--listen 1] [--async]
//! ```
//!
//! The bit rate is 250 kbit/s.

use std::time::{Duration, Instant};

use can_hal::async_channel::AsyncReceiveEvents;
use can_hal::{CanFrame, CanId, ConfirmedTransmit, Event, ReceiveEvents, Statistics, TryTransmitError};
use can_usb_kvaser::{ConfirmedChannel, KvaserLeaf};

/// The options, from the command line.
struct Options {
    count: u32,
    id: u16,
    listen: Duration,
    wait_async: bool,
}

impl Options {
    fn parse() -> Self {
        let mut options = Options {
            count: 5,
            id: 0x7F0,
            listen: Duration::from_secs(1),
            wait_async: false,
        };
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            let mut value = || args.next().expect("a value");
            match arg.as_str() {
                "--count" => options.count = value().parse().expect("a count"),
                "--id" => options.id = u16::from_str_radix(&value(), 16).expect("an id in hex"),
                "--listen" => options.listen = Duration::from_secs(value().parse().expect("seconds")),
                "--async" => options.wait_async = true,
                other => panic!("unknown option {other}"),
            }
        }
        options
    }
}

fn main() -> Result<(), can_usb_kvaser::Error> {
    let options = Options::parse();
    let runtime = tokio::runtime::Runtime::new().expect("a tokio runtime");
    let mut channel: ConfirmedChannel = runtime.block_on(async {
        let info = can_usb_kvaser::list_devices().await.expect("devices listed").next().expect("a Kvaser device");
        let mut device = KvaserLeaf::from_info(info).await?;
        device.set_bus_params(250_000, 13, 2, 1, 1).await?;
        device.start().await?;
        // Spawns the channel's tasks, so in the runtime.
        Ok::<_, can_usb_kvaser::Error>(device.confirmed())
    })?;
    println!("started at 250000 bit/s, confirmed, capacity {}", channel.capacity());

    let id = CanId::new_standard(options.id).expect("11 bits");
    let mut sent = 0u32;
    let mut outstanding = 0usize;
    let mut quiet_until: Option<Instant> = None;
    loop {
        while sent < options.count {
            let frame = CanFrame::new(id, &sent.to_be_bytes()).expect("4 bytes");
            match channel.try_transmit(&frame) {
                Ok(tid) => {
                    println!("tx {sent} handed over as {tid:?}");
                    outstanding += 1;
                    sent += 1;
                }
                Err(TryTransmitError::Full) => break,
                Err(TryTransmitError::Backend(e)) => return Err(e),
            }
        }
        if sent == options.count && outstanding == 0 {
            let until = *quiet_until.get_or_insert_with(|| Instant::now() + options.listen);
            if Instant::now() >= until {
                break;
            }
        }
        let event = if options.wait_async {
            runtime.block_on(async { tokio::time::timeout(Duration::from_millis(10), channel.next_event()).await.ok().transpose() })?
        } else {
            channel.receive_event_timeout(Duration::from_millis(10))?
        };
        match event {
            Some(Event::Transmitted { id: tid, outcome }) => {
                outstanding -= 1;
                println!("{tid:?}: {outcome:?}");
            }
            Some(Event::Received(received)) => println!("rx {:?} {:02X?} at {}", received.frame().id(), received.frame().data(), received.timestamp()),
            Some(Event::BusStateChanged(state)) => println!("bus {state:?}"),
            Some(other) => println!("{other:?}"),
            None => {}
        }
    }
    println!("{:?}", channel.statistics()?);
    Ok(())
}
