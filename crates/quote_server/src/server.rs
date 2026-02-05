use crate::{
    client_session,
    generator::{self, Broadcaster},
    protocol,
    util,
};
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    collections::{HashMap, HashSet},
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener, TcpStream, UdpSocket},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};
use tracing::{error, info, warn};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub tcp_bind: String,
    pub udp_bind: String,
    pub tickers: Vec<String>,
    pub interval: Duration,
    pub ping_timeout: Duration,
    pub shutdown: Arc<AtomicBool>,
}

pub fn run(cfg: ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    let tcp_addr = util::parse_socket_addr(&cfg.tcp_bind).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let udp_addr = util::parse_socket_addr(&cfg.udp_bind).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

    // UDP socket (socket2 as requested).
    let sock = Socket::new(Domain::for_address(udp_addr), Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.bind(&udp_addr.into())?;

    let udp: UdpSocket = sock.into();
    udp.set_read_timeout(Some(Duration::from_millis(500)))?;
    let udp_for_sessions = udp.try_clone()?;
    let udp_for_pings = udp;

    let ping_map: Arc<Mutex<HashMap<SocketAddr, Instant>>> = Arc::new(Mutex::new(HashMap::new()));
    spawn_ping_listener(udp_for_pings, ping_map.clone(), cfg.shutdown.clone());

    let broadcaster = Broadcaster::new();
    let _gen = generator::spawn_generator(
        broadcaster.clone(),
        generator::GeneratorConfig {
            tickers: cfg.tickers.clone(),
            interval: cfg.interval,
            shutdown: cfg.shutdown.clone(),
        },
    );

    let listener = TcpListener::bind(tcp_addr)?;
    listener.set_nonblocking(true)?;
    info!(tcp = %tcp_addr, udp = %udp_addr, "server listening");

    let next_session_id = Arc::new(AtomicU64::new(1));

    while !cfg.shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, peer)) => {
                info!(peer = %peer, "tcp client connected");
                let cfg2 = cfg.clone();
                let broadcaster = broadcaster.clone();
                let ping_map = ping_map.clone();
                let udp_for_sessions = udp_for_sessions.try_clone()?;
                let sid = next_session_id.fetch_add(1, Ordering::SeqCst);
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream, sid, cfg2, broadcaster, udp_for_sessions, ping_map) {
                        warn!(session_id = sid, error = %e, "client handler failed");
                    }
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => {
                error!(error = %e, "tcp accept failed");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }

    info!("shutdown requested; server exiting");
    Ok(())
}

fn handle_client(
    stream: TcpStream,
    session_id: u64,
    cfg: ServerConfig,
    broadcaster: Broadcaster,
    udp_socket: UdpSocket,
    ping_map: Arc<Mutex<HashMap<SocketAddr, Instant>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = stream;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Ok(());
    }

    match protocol::parse_stream_command(&line) {
        Ok(req) => {
            let allowed: HashSet<String> = req.tickers.into_iter().collect();
            let quotes_rx = broadcaster.subscribe();

            // Ack
            let resp = format!("OK STREAMING {}\n", session_id);
            stream.write_all(resp.as_bytes())?;
            stream.flush()?;

            // Start per-session streamer thread.
            let _handle = client_session::spawn_session(client_session::SessionConfig {
                session_id,
                client_udp: req.udp_addr,
                allowed_tickers: allowed,
                udp_socket,
                quotes_rx,
                ping_map,
                ping_timeout: cfg.ping_timeout,
                shutdown: cfg.shutdown,
            });
        }
        Err(msg) => {
            let resp = format!("ERR BAD_REQUEST {}\n", msg);
            stream.write_all(resp.as_bytes())?;
            stream.flush()?;
        }
    }

    Ok(())
}

fn spawn_ping_listener(
    udp: UdpSocket,
    ping_map: Arc<Mutex<HashMap<SocketAddr, Instant>>>,
    shutdown: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        let mut buf = [0u8; 1024];
        while !shutdown.load(Ordering::SeqCst) {
            match udp.recv_from(&mut buf) {
                Ok((n, src)) => {
                    let msg = std::str::from_utf8(&buf[..n]).unwrap_or("").trim_end_matches(['\r', '\n']);
                    if msg == "Ping" {
                        if let Ok(mut m) = ping_map.lock() {
                            m.insert(src, Instant::now());
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut => {
                    // loop
                }
                Err(e) => {
                    warn!(error = %e, "udp ping listener recv_from failed");
                    thread::sleep(Duration::from_millis(200));
                }
            }
        }
        info!("ping listener exiting");
    });
}
