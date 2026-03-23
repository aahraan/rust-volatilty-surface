use axum::{extract::{State, Query}, routing::get, Router, Json};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use crate::models::VolatilitySurface;

#[derive(Deserialize)]
pub struct FairValueRequest {
    pub strike: f64,
    pub time_to_expiry_years: f64,
    pub option_type: String, // "call" or "put"
}

#[derive(Serialize)]
pub struct FairValueResponse {
    pub spot_price: f64,
    pub implied_volatility: f64,
    pub fair_value: f64,
}

#[inline(always)]
fn norm_cdf(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let a1 = 0.254829592; let a2 = -0.284496736;
    let a3 = 1.421413741; let a4 = -1.453152027;
    let a5 = 1.061405429; let p = 0.3275911;
    let x_abs = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + p * x_abs);
    let erf = 1.0 - (((((a5 * t + a4) * t) + a3) * t + a2) * t + a1) * t * (-x_abs * x_abs).exp();
    0.5 * (1.0 + sign * erf)
}

#[inline(always)]
fn bs_call(s: f64, k: f64, t: f64, r: f64, v: f64) -> f64 {
    if t <= 0.0 { return (s - k).max(0.0); }
    let d1 = ((s/k).ln() + (r + 0.5 * v * v)*t) / (v * t.sqrt());
    let d2 = d1 - v * t.sqrt();
    s * norm_cdf(d1) - k * (-r*t).exp() * norm_cdf(d2)
}

#[inline(always)]
fn bs_put(s: f64, k: f64, t: f64, r: f64, v: f64) -> f64 {
    if t <= 0.0 { return (k - s).max(0.0); }
    let d1 = ((s/k).ln() + (r + 0.5 * v * v)*t) / (v * t.sqrt());
    let d2 = d1 - v * t.sqrt();
    k * (-r*t).exp() * norm_cdf(-d2) - s * norm_cdf(-d1)
}

pub type ApiState = (Arc<AtomicU64>, Arc<RwLock<VolatilitySurface>>);

pub fn router() -> Router<ApiState> {
    Router::new().route("/fair_value", get(get_fair_value))
}

async fn get_fair_value(
    State(state): State<ApiState>,
    Query(params): Query<FairValueRequest>
) -> Json<FairValueResponse> {
    let (atomic_vwap, surface_lock) = state;
    let spot_price = f64::from_bits(atomic_vwap.load(Ordering::Acquire));
    let surface = surface_lock.read().await;

    let iv = surface.interpolate(params.strike, spot_price, params.time_to_expiry_years);
    let iv_used = iv.max(0.0001);

    let fair_value = if params.option_type.to_lowercase() == "call" {
        bs_call(spot_price, params.strike, params.time_to_expiry_years, 0.0, iv_used)
    } else {
        bs_put(spot_price, params.strike, params.time_to_expiry_years, 0.0, iv_used)
    };

    Json(FairValueResponse {
        spot_price,
        implied_volatility: iv_used,
        fair_value,
    })
}
