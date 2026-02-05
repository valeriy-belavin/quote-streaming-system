use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp: u64,
}

impl StockQuote {
    pub fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    pub fn serialize_line(&self) -> String {
        // No extra spaces, one quote per line
        format!(
            "{}|{:.4}|{}|{}\n",
            self.ticker, self.price, self.volume, self.timestamp
        )
    }
}

#[derive(Debug, Clone)]
pub struct StreamRequest {
    pub udp_addr: std::net::SocketAddr,
    pub tickers: Vec<String>,
}

pub fn parse_stream_command(line: &str) -> Result<StreamRequest, String> {
    // Expected:
    // STREAM udp://<ip>:<port> <T1,T2,...>
    let line = line.trim_end_matches(['\r', '\n']);
    let mut parts = line.split_whitespace();
    let Some(cmd) = parts.next() else {
        return Err("empty command".to_string());
    };
    if cmd != "STREAM" {
        return Err("unsupported command".to_string());
    }
    let Some(uri) = parts.next() else {
        return Err("missing udp uri".to_string());
    };
    let Some(tickers) = parts.next() else {
        return Err("missing tickers".to_string());
    };
    if parts.next().is_some() {
        return Err("too many arguments".to_string());
    }
    if !uri.starts_with("udp://") {
        return Err("udp:// prefix required".to_string());
    }
    let addr_part = &uri["udp://".len()..];
    let udp_addr: std::net::SocketAddr = addr_part
        .parse()
        .map_err(|e| format!("bad udp addr '{addr_part}': {e}"))?;
    if udp_addr.port() == 0 {
        return Err("udp port must be 1..65535".to_string());
    }

    let tickers: Vec<String> = tickers
        .split(',')
        .map(|t| t.trim())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_string())
        .collect();
    if tickers.is_empty() {
        return Err("tickers list is empty".to_string());
    }

    Ok(StreamRequest { udp_addr, tickers })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_stream_command_ok() {
        let req = parse_stream_command("STREAM udp://127.0.0.1:34254 AAPL,TSLA\n").unwrap();
        assert_eq!(req.udp_addr, "127.0.0.1:34254".parse::<std::net::SocketAddr>().unwrap());
        assert_eq!(req.tickers, vec!["AAPL".to_string(), "TSLA".to_string()]);
    }

    #[test]
    fn parse_stream_command_rejects_missing_prefix() {
        let err = parse_stream_command("STREAM 127.0.0.1:1 AAPL\n").unwrap_err();
        assert!(err.contains("udp://"));
    }

    #[test]
    fn parse_stream_command_rejects_empty_tickers() {
        let err = parse_stream_command("STREAM udp://127.0.0.1:1 ,,,\n").unwrap_err();
        assert!(err.contains("tickers"));
    }

    #[test]
    fn quote_serialization_has_no_spaces_and_has_newline() {
        let q = StockQuote {
            ticker: "AAPL".to_string(),
            price: 123.4567,
            volume: 10,
            timestamp: 42,
        };
        let s = q.serialize_line();
        assert!(s.ends_with('\n'));
        assert!(!s.contains(' '));
        assert!(s.starts_with("AAPL|"));
    }
}
