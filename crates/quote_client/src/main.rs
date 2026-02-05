mod protocol;
mod util;

use clap::Parser;
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};
use tracing::{info, warn, Level};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "quote_client")]
struct Args {
    /// TCP server address
    #[arg(long)]
    tcp: String,

    /// Local UDP port to receive quotes
    #[arg(long)]
    udp_port: u16,

    /// Comma-separated tickers (simplest path; alternative to --tickers-file)
    #[arg(long, default_value = "AAPL,TSLA")]
    tickers: String,

    /// Ping interval (ms)
    #[arg(long, default_value_t = 1000)]
    ping_interval_ms: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(Level::INFO.to_string())),
        )
        .init();

    let args = Args::parse();

    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let shutdown = shutdown.clone();
        ctrlc::set_handler(move || {
            shutdown.store(true, Ordering::SeqCst);
        })?;
    }

    // UDP bind (socket2 as requested)
    let bind_addr: SocketAddr = format!("0.0.0.0:{}", args.udp_port).parse()?;
    let sock = Socket::new(Domain::for_address(bind_addr), Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.bind(&bind_addr.into())?;
    let udp: UdpSocket = sock.into();
    udp.set_read_timeout(Some(Duration::from_millis(500)))?;
    let udp_for_ping = udp.try_clone()?;

    // TCP control: send STREAM command.
    let mut tcp = TcpStream::connect(&args.tcp)?;
    let local_ip = tcp.local_addr()?.ip();
    let udp_uri = format!("udp://{}:{}", local_ip, args.udp_port);
    let cmd = format!("STREAM {} {}\n", udp_uri, args.tickers);
    tcp.write_all(cmd.as_bytes())?;
    tcp.flush()?;

    let mut reader = BufReader::new(tcp);
    let mut resp = String::new();
    reader.read_line(&mut resp)?;
    info!(response = %resp.trim_end(), "server response");
    if !resp.starts_with("OK") {
        return Ok(());
    }

    let server_udp_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    spawn_ping_thread(
        udp_for_ping,
        server_udp_addr.clone(),
        Duration::from_millis(args.ping_interval_ms),
        shutdown.clone(),
    );

    // Receive quotes on main thread.
    let mut buf = [0u8; 2048];
    while !shutdown.load(Ordering::SeqCst) {
        match udp.recv_from(&mut buf) {
            Ok((n, src)) => {
                // Capture server address for ping (spec: ping to addr/port from which quotes arrive).
                if let Ok(mut a) = server_udp_addr.lock() {
                    if a.is_none() {
                        *a = Some(src);
                        info!(server_udp = %src, "learned server udp address from first quote");
                    }
                }

                let line = std::str::from_utf8(&buf[..n]).unwrap_or("");
                match protocol::parse_quote_line(line) {
                    Ok(q) => {
                        println!("{}\t{:.4}\t{}\t{}", q.ticker, q.price, q.volume, q.timestamp);
                    }
                    Err(e) => {
                        warn!(error = %e, raw = %line.trim_end(), "bad quote line");
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut || e.kind() == std::io::ErrorKind::WouldBlock => {
                // loop
            }
            Err(e) => {
                warn!(error = %e, "udp recv_from failed");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }

    info!("shutdown requested; client exiting");
    Ok(())
}

fn spawn_ping_thread(
    udp: UdpSocket,
    server_udp_addr: Arc<Mutex<Option<SocketAddr>>>,
    interval: Duration,
    shutdown: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        while !shutdown.load(Ordering::SeqCst) {
            let dst = server_udp_addr.lock().ok().and_then(|g| *g);
            if let Some(dst) = dst {
                let _ = udp.send_to(b"Ping", dst);
            }
            thread::sleep(interval);
        }
    });
}
