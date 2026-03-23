mod aggregator;
mod models;
mod risk;
mod api;

use crossbeam_channel::Sender;
use std::sync::atomic::Ordering;
use std::time::Instant;
use std::sync::Arc;
use tokio::sync::RwLock;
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

    // 2. Initialize SVI model parameters
    let surface = Arc::new(RwLock::new(VolatilitySurface::new(0.65, -0.05, 1.2)));

    // 2.5 Start the Dynamic SVI Calibration Engine (Background Optimizer)
    let app_start = Instant::now();
    let calibrator_surface = Arc::clone(&surface);
    let calibrator_handle = tokio::task::spawn(async move {
        loop {
            time::sleep(Duration::from_millis(1500)).await;
            
            // 1. Query live Order Books for precise Implied Volatilities (In Production)
            // 2. Run Levenberg-Marquardt Least-Squares Optimizer to minimize SVI Error (In Production)
            
            // SIMULATION: Sine-wave market breathing to mimic extreme parameter calibration
            let elapsed_secs = app_start.elapsed().as_secs_f64();
            
            // ATM Volatility oscillates between 55% and 75% (Market panicking and recovering)
            let new_atm_vol = 0.65 + (elapsed_secs * 0.5).sin() * 0.1;
            // Skew slowly shifts from Call-heavy to Put-heavy
            let new_skew = -0.05 + (elapsed_secs * 0.2).cos() * 0.03;
            // Fat tails puff up and deflate
            let new_kurtosis = 1.2 + (elapsed_secs * 0.8).sin() * 0.15;
            
            // 3. Hot-Swap the Brain: Acquire exclusive write lock and instantly replace
            let new_surface = VolatilitySurface::new(new_atm_vol, new_skew, new_kurtosis);
            let mut write_guard = calibrator_surface.write().await;
            *write_guard = new_surface;
            
            println!("[CALIBRATOR] SVI Optimizer Fit Complete | Volatility: {:.1}% | Skew: {:.3} | Kurtosis: {:.2}", new_atm_vol * 100.0, new_skew, new_kurtosis);
        }
    });

    // 3. Main hot-path ticker: 100ms exact
    let atomic_vwap = aggregator.atomic_vwap.clone();
    
    let ticker_vwap = atomic_vwap.clone();
    let ticker_surface = Arc::clone(&surface);
    let ticker_handle = tokio::task::spawn(async move {
        loop {
            let start = Instant::now();
            let current_vwap = f64::from_bits(ticker_vwap.load(Ordering::Acquire));
            let current_surf_opt = ticker_surface.read().await.clone();
            
            let snapshot = MarketSnapshot {
                timestamp: Instant::now(),
                index_price: current_vwap,
                surface: current_surf_opt,
            };

            if let Err(_) = snapshot_tx.try_send(snapshot) {
                eprintln!("Risk Engine consumer dropped or queue full!");
                break;
            }

            let elapsed = start.elapsed();
            if elapsed < Duration::from_millis(100) {
                time::sleep(Duration::from_millis(100) - elapsed).await;
            }
        }
    });

    // Integrated Risk Engine Consumer pulling from crossbeam-channel
    let consumer_handle = tokio::task::spawn_blocking(move || {
        risk::run_risk_engine(snapshot_rx);
    });

    // 4. Expose Fair Value REST API
    let api_state = (atomic_vwap.clone(), Arc::clone(&surface));
    let app = api::router().with_state(api_state);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3004").await.unwrap();
    println!("Pricing API Server listening on http://0.0.0.0:3004");
    
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let _ = tokio::join!(ticker_handle, consumer_handle, server_handle, calibrator_handle);
}
