//  SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
//  SPDX-License-Identifier: Apache-2.0

/// Sends a standard frame (0x124) ten times a second and prints the bus state, as both channels'
/// `BusStatus` give it, each second and on every change, with the frames received. The driver's debug
/// lines show each status the device reports, with the error counters it gives (0 on a Leaf Light v2).
///
/// To see the states change, take the adapter off the bus while it runs: with nobody to acknowledge
/// its frames, it goes error passive. Put it back and it becomes error active again.
use can_hal::{AsyncReceive, AsyncTransmit, BusStatus, CanFrame, CanId};
use can_usb_kvaser::KvaserLeaf;
use core::error::Error;
use core::time::Duration;
use std::time::Instant;
use tracing::Level;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // The driver's own debug lines, which include each status the device reports; not its codec's.
    let targets = Targets::new().with_target("can_usb_kvaser", Level::DEBUG).with_target("can_usb_kvaser::codec", Level::INFO).with_default(Level::INFO);
    tracing_subscriber::registry().with(tracing_subscriber::fmt::layer()).with(targets).init();

    let info = can_usb_kvaser::list_devices().await?.next().expect("No device found");
    let mut device = KvaserLeaf::from_info(info).await?;
    device.set_bus_params(250_000, 13, 2, 1, 1).await?;
    device.start().await?;

    let (mut tx, mut rx) = device.channels();
    let (sent, mut sent_rx) = tokio::sync::watch::channel(0u64);
    let mut transmit_state = None;
    let transmit_status = tokio::spawn(async move {
        let frame = CanFrame::new(CanId::new_standard(0x124).unwrap(), &[0x55; 8]).unwrap();
        let mut count = 0;
        loop {
            // Waits while the device holds frames it couldn't send.
            if tokio::time::timeout(Duration::from_millis(100), tx.transmit(&frame)).await.is_ok_and(|r| r.is_ok()) {
                count += 1;
                sent.send_replace(count);
            }
            // The transmit channel's view, printed when it changes: it should match the receive channel's.
            let state = tx.bus_state().expect("never fails");
            if transmit_state != Some(state) {
                println!("transmit channel: {state:?}");
                transmit_state = Some(state);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });

    let start = Instant::now();
    let mut received = 0u64;
    let mut last = None;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            frame = rx.receive() => match frame {
                Ok(_) => received += 1,
                Err(e) => {
                    println!("receive failed: {e}");
                    break;
                }
            },
            _ = tick.tick() => {
                let state = rx.bus_state()?;
                let changed = last != Some(state);
                println!(
                    "{:6.1} s {:?} | sent {} received {}{}",
                    start.elapsed().as_secs_f32(),
                    state,
                    *sent_rx.borrow_and_update(),
                    received,
                    if changed { "  <- changed" } else { "" }
                );
                last = Some(state);
            }
        }
    }
    transmit_status.abort();
    Ok(())
}
