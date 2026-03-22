mod aggregator;
mod models;
mod risk;

use crossbeam_channel::Sender;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::time::{self, Duration};
use crate::models::VolatilitySurface;
use crate::aggregator::MarketDataAggregator;

pub struct MarketSnapshot {
    pub timestamp: Instant,
    pub index_price: f64,
    pub surface: VolatilitySurface,
}

#[tokio::main]
async fn main() {
    println!("Starting Volatility Surface Calibration Service for 33-Scenario Engine...");

    let (snapshot_tx, snapshot_rx) = crossbeam_channel::unbounded::<MarketSnapshot>();

    // 1. Start highly-optimized Aggregator
    let aggregator = MarketDataAggregator::new();
    aggregator.start();

    // 2. Initialize SVI model parameters (in a real system, these would calibrate dynamically)
    let mut surface = VolatilitySurface::new(0.65, -0.05, 1.2);

    // 3. Main hot-path ticker: 100ms exact
    let atomic_vwap = aggregator.atomic_vwap.clone();
    
    // Using tokio spawn blocking to allow pure busy-wait micro-optimization if desired,
    // or standard tokio interval for basic 100ms. Since crossbeam sends are blocking/sync, 
    // it should be on a blocking thread if it's the primary engine heartbeat.
    let ticker_handle = tokio::task::spawn_blocking(move || {
        // While sleep is fine, for pure nanosecond precision of the 100ms ticks we could spin-wait.
        // We will use standard thread sleep for 100ms as requested, while keeping the pipeline lock-free.
        loop {
            let start = Instant::now();
            
            // Raw reading of bits avoids RwLock overhead in the hot loop
            let current_vwap = f64::from_bits(atomic_vwap.load(Ordering::Acquire));
            
            let snapshot = MarketSnapshot {
                timestamp: Instant::now(),
                index_price: current_vwap,
                surface: surface.clone(),
            };

            // Non-blocking submission to the crossbeam lock-free queue
            if let Err(_) = snapshot_tx.try_send(snapshot) {
                eprintln!("Risk Engine consumer dropped or queue full!");
                break;
            }

            // In production, calibration might happen every tick or asynchronously
            // surface = calibrate_surface(current_vwap);

            let elapsed = start.elapsed();
            if elapsed < Duration::from_millis(100) {
                std::thread::sleep(Duration::from_millis(100) - elapsed);
            }
        }
    });

    // Integrated Risk Engine Consumer pulling from crossbeam-channel
    let consumer_handle = tokio::task::spawn_blocking(move || {
        risk::run_risk_engine(snapshot_rx);
    });

    let _ = tokio::join!(ticker_handle, consumer_handle);
}
