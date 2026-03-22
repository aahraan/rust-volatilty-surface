use rayon::prelude::*;
use crossbeam_channel::Receiver;
use crate::MarketSnapshot;
use crate::models::VolatilitySurface;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskError {
    InsufficientMargin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiquidationSignal {
    Safe,
    Warning,
    TriggerLiquidation,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct ScenarioNode {
    pub spot_price: f64,
    pub implied_vol_shift: f64,
    pub node_pnl: f64,
    pub margin_req: f64,
}

#[derive(Debug, Clone)]
pub struct RiskMatrix {
    pub nodes: [ScenarioNode; 33],
    pub worst_case_index: usize,
    pub worst_case_loss: f64,
}

pub trait Position: Sync + Send {
    fn calculate_pnl(&self, modeled_spot: f64, vol_shift: f64, surface: &VolatilitySurface) -> f64;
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

#[derive(Debug, Clone, Copy)]
pub enum OptionType { Call, Put }

#[derive(Debug, Clone, Copy)]
pub struct OptionContract {
    pub option_type: OptionType,
    pub strike: f64,
    pub time_to_expiry: f64,
    pub quantity: f64,
    pub entry_price: f64,
}

impl Position for OptionContract {
    fn calculate_pnl(&self, modeled_spot: f64, vol_shift: f64, surface: &VolatilitySurface) -> f64 {
        // Interpolate precise baseline IV from our calibrated SVI Volatility Surface, then apply shift!
        let base_v = surface.interpolate(self.strike, modeled_spot, self.time_to_expiry);
        let v = (base_v + vol_shift).max(0.0001);
        let current_value = match self.option_type {
            OptionType::Call => bs_call(modeled_spot, self.strike, self.time_to_expiry, 0.0, v),
            OptionType::Put => bs_put(modeled_spot, self.strike, self.time_to_expiry, 0.0, v),
        };
        (current_value - self.entry_price) * self.quantity
    }
}

pub fn calculate_matrix<T: Position>(
    current_portfolio: &[T], 
    pending_order: Option<&T>, 
    current_spot: f64, 
    surface: &VolatilitySurface
) -> RiskMatrix {
    let mut matrix = RiskMatrix {
        nodes: [ScenarioNode::default(); 33],
        worst_case_index: 0,
        worst_case_loss: 0.0,
    };
    let price_shifts = [ -0.15, -0.12, -0.09, -0.06, -0.03, 0.0, 0.03, 0.06, 0.09, 0.12, 0.15 ];
    let vol_shifts = [ -0.15, 0.0, 0.15 ];

    for (p_idx, &p_shift) in price_shifts.iter().enumerate() {
        for (v_idx, &v_shift) in vol_shifts.iter().enumerate() {
            let idx = p_idx * 3 + v_idx;
            matrix.nodes[idx] = ScenarioNode {
                spot_price: current_spot * (1.0 + p_shift),
                implied_vol_shift: v_shift, 
                node_pnl: 0.0,
                margin_req: 0.0,
            };
        }
    }

    matrix.nodes.par_iter_mut().for_each(|node| {
        let mut total_pnl = 0.0;
        for pos in current_portfolio {
            total_pnl += pos.calculate_pnl(node.spot_price, node.implied_vol_shift, surface);
        }
        if let Some(pending) = pending_order {
            total_pnl += pending.calculate_pnl(node.spot_price, node.implied_vol_shift, surface);
        }
        node.node_pnl = total_pnl;
        node.margin_req = (-total_pnl).max(0.0);
    });

    let mut worst_idx = 0;
    let mut worst_loss = 0.0;
    for (i, node) in matrix.nodes.iter().enumerate() {
        if -node.node_pnl > worst_loss {
            worst_loss = -node.node_pnl;
            worst_idx = i;
        }
    }
    matrix.worst_case_index = worst_idx;
    matrix.worst_case_loss = worst_loss;
    matrix
}

pub fn run_risk_engine(rx: Receiver<MarketSnapshot>) {
    let account_equity = 10_000.0;
    let portfolio: [OptionContract; 0] = [];

    // Real-Time naked short call (short 3 qty)
    let naked_short_call = OptionContract {
        option_type: OptionType::Call,
        strike: 70_000.0,  // Assume near ATM given current live VWAP
        time_to_expiry: 30.0 / 365.0,
        quantity: -3.0, 
        entry_price: 3_000.0,
    };

    let mut count = 0;
    while let Ok(snapshot) = rx.recv() {
        count += 1;
        if count % 10 == 0 { // Evaluate once per second
            let matrix = calculate_matrix(&portfolio, Some(&naked_short_call), snapshot.index_price, &snapshot.surface);

            println!("--- RISK ENGINE EVALUATION [{:?}] ---", snapshot.timestamp);
            println!("Live VWAP Index: ${:.2}", snapshot.index_price);
            if matrix.worst_case_loss > account_equity {
                println!("🚨 ACCOUNT IN DANGER (Loss: ${:.2} > Equity: ${:.2})", matrix.worst_case_loss, account_equity);
                let worst_node = &matrix.nodes[matrix.worst_case_index];
                println!("   Worst Scenario: Spot heavily shifts to ${:.2} and Volatility shifts {:.0}%", worst_node.spot_price, worst_node.implied_vol_shift * 100.0);
            } else {
                println!("✅ ACCOUNT SAFE (Max Loss: ${:.2})", matrix.worst_case_loss);
            }
            println!("-------------------------------------\n");
        }
    }
}
