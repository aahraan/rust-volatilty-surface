use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolatilitySurface {
    /// Raw SVI parameters (a, b, rho, m, sigma) for the Gatheral formula
    pub parameter_a: f64,
    pub parameter_b: f64,
    pub parameter_rho: f64,
    pub parameter_m: f64,
    pub parameter_sigma: f64,
    
    // High-level observable stats for tracking
    pub atm_vol: f64,
    pub skew: f64,
    pub kurtosis: f64,
}

impl VolatilitySurface {
    /// Creates a calibrated volatility surface. In production, this runs a least squares fit.
    pub fn new(atm_vol: f64, skew: f64, kurtosis: f64) -> Self {
        // Mock transformation to SVI params for the 33-scenario engine
        // In a real quant-library, we'd use Levenberg-Marquardt to fit.
        Self {
            atm_vol,
            skew,
            kurtosis,
            parameter_a: atm_vol * atm_vol, 
            parameter_b: kurtosis.abs() * 0.1, 
            parameter_rho: skew.max(-1.0).min(1.0),
            parameter_m: 0.0,
            parameter_sigma: 0.1,
        }
    }

    /// Computes the total variance for a given log-moneyness slice (k = ln(K/F))
    #[inline]
    fn compute_total_variance(&self, k: f64) -> f64 {
        // SVI formula: w(k) = a + b [ rho (k - m) + sqrt((k - m)^2 + sigma^2) ]
        let diff = k - self.parameter_m;
        // Optimization: explicit usage of fast intrinsic sqrts
        let diff_sq = diff * diff;
        let sigma_sq = self.parameter_sigma * self.parameter_sigma;
        let root_term = (diff_sq + sigma_sq).sqrt();
        
        self.parameter_a + self.parameter_b * (self.parameter_rho * diff + root_term)
    }

    /// Returns Mark Implied Volatility for a specific strike and underlying forward price.
    /// Fast-path uses raw f64 ops without allocations.
    #[inline(always)]
    pub fn interpolate(&self, strike: f64, forward_price: f64, time_to_expiry: f64) -> f64 {
        if time_to_expiry <= 0.0 || forward_price <= 0.0 || strike <= 0.0 {
            return 0.0;
        }
        
        let k = (strike / forward_price).ln();
        let total_variance = self.compute_total_variance(k);
        
        // Mark IV = sqrt(w(k) / t)
        (total_variance.max(0.0) / time_to_expiry).sqrt()
    }
}
