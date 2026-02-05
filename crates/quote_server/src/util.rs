use std::{
    fs,
    net::ToSocketAddrs,
    path::Path,
    sync::{
        atomic::AtomicBool,
        Arc,
    },
};

pub fn shutdown_flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

pub fn default_tickers() -> Vec<String> {
    vec!["AAPL".to_string(), "GOOGL".to_string(), "TSLA".to_string()]
}

pub fn load_tickers(path: Option<&Path>) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let Some(path) = path else {
        return Ok(default_tickers());
    };

    let data = fs::read_to_string(path)?;
    let mut out = Vec::new();
    for line in data.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        out.push(t.to_string());
    }
    if out.is_empty() {
        Ok(default_tickers())
    } else {
        Ok(out)
    }
}

pub fn parse_socket_addr(s: &str) -> Result<std::net::SocketAddr, String> {
    s.to_socket_addrs()
        .map_err(|e| format!("invalid addr '{s}': {e}"))?
        .next()
        .ok_or_else(|| format!("invalid addr '{s}': no resolved addresses"))
}
