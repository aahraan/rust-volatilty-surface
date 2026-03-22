use tokio::sync::mpsc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{StreamExt, SinkExt};
use url::Url;

pub struct PriceUpdate {
    pub exchange_id: usize,
    pub price: f64,
    pub volume: f64,
}

pub struct MarketDataAggregator {
    pub atomic_vwap: Arc<AtomicU64>,
}

impl MarketDataAggregator {
    pub fn new() -> Self {
        Self {
            atomic_vwap: Arc::new(AtomicU64::new(0.0_f64.to_bits())),
        }
    }

    pub fn start(&self) {
        let (tx, mut rx) = mpsc::unbounded_channel::<PriceUpdate>();
        
        let tx_binance = tx.clone();
        tokio::spawn(async move {
            Self::binance_client(0, tx_binance).await;
        });

        let tx_bybit = tx.clone();
        tokio::spawn(async move {
            Self::bybit_client(1, tx_bybit).await;
        });

        let tx_deribit = tx.clone();
        tokio::spawn(async move {
            Self::deribit_client(2, tx_deribit).await;
        });

        let vwap_ref = Arc::clone(&self.atomic_vwap);
        tokio::spawn(async move {
            let mut prices = [0.0; 3];
            let mut volumes = [0.0; 3];

            while let Some(update) = rx.recv().await {
                // Highly optimized logic
                prices[update.exchange_id] = update.price;
                volumes[update.exchange_id] = update.volume;

                let mut total_vol = 0.0;
                let mut weighted_sum = 0.0;
                
                for i in 0..3 {
                    weighted_sum += prices[i] * volumes[i];
                    total_vol += volumes[i];
                }

                let vwap = if total_vol > 0.0 { weighted_sum / total_vol } else { 0.0 };
                vwap_ref.store(vwap.to_bits(), Ordering::Release);
            }
        });
    }

    #[inline(always)]
    fn fast_parse_f64(bytes: &[u8], pattern: &[u8]) -> Option<f64> {
        if let Some(pos) = bytes.windows(pattern.len()).position(|w| w == pattern) {
            let start = pos + pattern.len();
            let mut end = start;
            while end < bytes.len() && (bytes[end].is_ascii_digit() || bytes[end] == b'.' || bytes[end] == b'e' || bytes[end] == b'-' || bytes[end] == b'+') {
                end += 1;
            }
            let s = std::str::from_utf8(&bytes[start..end]).ok()?;
            s.parse::<f64>().ok()
        } else {
            None
        }
    }

    async fn binance_client(exchange_id: usize, tx: mpsc::UnboundedSender<PriceUpdate>) {
        let url = Url::parse("wss://stream.binance.com:9443/ws/btcusdt@ticker").unwrap();
        if let Ok((ws_stream, _)) = connect_async(url).await {
            let (_, mut read) = ws_stream.split();
            while let Some(Ok(msg)) = read.next().await {
                if let Message::Text(text) = msg {
                    let bytes = text.as_bytes();
                    if let (Some(price), Some(volume)) = (
                        Self::fast_parse_f64(bytes, b"\"c\":\""),
                        Self::fast_parse_f64(bytes, b"\"v\":\""),
                    ) {
                        let _ = tx.send(PriceUpdate { exchange_id, price, volume });
                    }
                }
            }
        }
    }

    async fn bybit_client(exchange_id: usize, tx: mpsc::UnboundedSender<PriceUpdate>) {
        let url = Url::parse("wss://stream.bybit.com/v5/public/spot").unwrap();
        let mut retry_count = 0;
        loop {
            if let Ok((ws_stream, _)) = connect_async(url.clone()).await {
                let (mut write, mut read) = ws_stream.split();
                let sub_msg = r#"{"req_id": "1", "op": "subscribe", "args": ["tickers.BTCUSDT"]}"#;
                let _ = write.send(Message::Text(sub_msg.to_string())).await;
                
                while let Some(Ok(msg)) = read.next().await {
                    if let Message::Text(text) = msg {
                        let bytes = text.as_bytes();
                        if let (Some(price), Some(volume)) = (
                            Self::fast_parse_f64(bytes, b"\"lastPrice\":\""),
                            Self::fast_parse_f64(bytes, b"\"volume24h\":\""),
                        ) {
                            let _ = tx.send(PriceUpdate { exchange_id, price, volume });
                        }
                    }
                }
            }
            retry_count += 1;
            if retry_count > 5 { break; }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    async fn deribit_client(exchange_id: usize, tx: mpsc::UnboundedSender<PriceUpdate>) {
        let url = Url::parse("wss://www.deribit.com/ws/api/v2").unwrap();
        let mut retry_count = 0;
        loop {
            if let Ok((ws_stream, _)) = connect_async(url.clone()).await {
                let (mut write, mut read) = ws_stream.split();
                let sub_msg = r#"{"jsonrpc": "2.0", "method": "public/subscribe", "id": 42, "params": {"channels": ["ticker.BTC-PERPETUAL.100ms"]}}"#;
                let _ = write.send(Message::Text(sub_msg.to_string())).await;
                
                while let Some(Ok(msg)) = read.next().await {
                    if let Message::Text(text) = msg {
                        let bytes = text.as_bytes();
                        if let (Some(price), Some(volume)) = (
                            Self::fast_parse_f64(bytes, b"\"last_price\":"),
                            Self::fast_parse_f64(bytes, b"\"volume\":"),
                        ) {
                            let _ = tx.send(PriceUpdate { exchange_id, price, volume });
                        }
                    }
                }
            }
            retry_count += 1;
            if retry_count > 5 { break; }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }
}
