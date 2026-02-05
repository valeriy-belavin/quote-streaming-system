use crate::generator::QuoteRx;
use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};
use tracing::{info, warn};

#[derive(Debug)]
pub struct SessionConfig {
    pub session_id: u64,
    pub client_udp: SocketAddr,
    pub allowed_tickers: HashSet<String>,
    pub udp_socket: std::net::UdpSocket,
    pub quotes_rx: QuoteRx,
    pub ping_map: Arc<Mutex<std::collections::HashMap<SocketAddr, Instant>>>,
    pub ping_timeout: Duration,
    pub shutdown: Arc<AtomicBool>,
}

pub fn spawn_session(cfg: SessionConfig) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        info!(session_id = cfg.session_id, client = %cfg.client_udp, "session started");

        // Ensure there is an initial timestamp so session doesn't immediately die.
        if let Ok(mut m) = cfg.ping_map.lock() {
            m.entry(cfg.client_udp).or_insert_with(Instant::now);
        }

        while !cfg.shutdown.load(Ordering::SeqCst) {
            // ping timeout check
            let last_ping = cfg
                .ping_map
                .lock()
                .ok()
                .and_then(|m| m.get(&cfg.client_udp).copied());
            if let Some(t) = last_ping {
                if t.elapsed() > cfg.ping_timeout {
                    warn!(session_id = cfg.session_id, client = %cfg.client_udp, "ping timeout; stopping session");
                    break;
                }
            }

            // Pull next quote with a bounded wait so we can re-check ping/shutdown.
            match cfg.quotes_rx.recv_timeout(Duration::from_millis(200)) {
                Ok(q) => {
                    if !cfg.allowed_tickers.contains(&q.ticker) {
                        continue;
                    }
                    let line = q.serialize_line();
                    if let Err(e) = cfg.udp_socket.send_to(line.as_bytes(), cfg.client_udp) {
                        warn!(session_id = cfg.session_id, error = %e, "udp send failed; stopping session");
                        break;
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // loop
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    warn!(session_id = cfg.session_id, "quote channel closed; stopping session");
                    break;
                }
            }
        }

        info!(session_id = cfg.session_id, client = %cfg.client_udp, "session ended");
    })
}
