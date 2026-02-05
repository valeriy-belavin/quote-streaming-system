use crate::protocol::StockQuote;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
        Arc, Mutex,
    },
    thread,
    time::Duration,
};
use tracing::debug;

pub type QuoteTx = mpsc::Sender<StockQuote>;
pub type QuoteRx = mpsc::Receiver<StockQuote>;

#[derive(Debug, Clone)]
pub struct Broadcaster {
    inner: Arc<Mutex<Vec<QuoteTx>>>,
}

impl Broadcaster {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn subscribe(&self) -> QuoteRx {
        let (tx, rx) = mpsc::channel();
        if let Ok(mut v) = self.inner.lock() {
            v.push(tx);
        }
        rx
    }

    pub fn publish(&self, q: StockQuote) {
        if let Ok(mut v) = self.inner.lock() {
            v.retain(|tx| tx.send(q.clone()).is_ok());
        }
    }
}

#[derive(Debug, Clone)]
pub struct GeneratorConfig {
    pub tickers: Vec<String>,
    pub interval: Duration,
    pub shutdown: Arc<AtomicBool>,
}

pub fn spawn_generator(b: Broadcaster, cfg: GeneratorConfig) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        // Minimal deterministic pseudo-random-ish walk without extra crates.
        let mut state: u64 = 0x1234_5678_9abc_def0;

        let mut prices: HashMap<String, f64> = cfg
            .tickers
            .iter()
            .map(|t| (t.clone(), 100.0))
            .collect();

        while !cfg.shutdown.load(Ordering::SeqCst) {
            for t in &cfg.tickers {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let r = ((state >> 33) as i64).abs() as f64 / (i32::MAX as f64);
                let delta = (r - 0.5) * 0.8; // small move
                let p = prices.get(t).copied().unwrap_or(100.0);
                let new_p = (p + delta).max(0.01);
                prices.insert(t.clone(), new_p);

                let volume = if t == "AAPL" || t == "TSLA" {
                    800 + ((state & 0xff) as u32)
                } else {
                    200 + ((state & 0x7f) as u32)
                };
                let q = StockQuote {
                    ticker: t.clone(),
                    price: new_p,
                    volume,
                    timestamp: StockQuote::now_ms(),
                };
                debug!(ticker = %q.ticker, price = q.price, "generated quote");
                b.publish(q);
            }
            thread::sleep(cfg.interval);
        }
    })
}
