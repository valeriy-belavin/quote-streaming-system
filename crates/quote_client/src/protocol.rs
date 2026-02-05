#[derive(Debug, Clone)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp: u64,
}

pub fn parse_quote_line(line: &str) -> Result<StockQuote, String> {
    let s = line.trim_end_matches(['\r', '\n']);
    let mut it = s.split('|');
    let ticker = it.next().ok_or("missing ticker")?.to_string();
    let price: f64 = it
        .next()
        .ok_or("missing price")?
        .parse()
        .map_err(|e| format!("bad price: {e}"))?;
    let volume: u32 = it
        .next()
        .ok_or("missing volume")?
        .parse()
        .map_err(|e| format!("bad volume: {e}"))?;
    let timestamp: u64 = it
        .next()
        .ok_or("missing timestamp")?
        .parse()
        .map_err(|e| format!("bad timestamp: {e}"))?;
    if it.next().is_some() {
        return Err("too many fields".to_string());
    }
    if ticker.trim().is_empty() {
        return Err("empty ticker".to_string());
    }
    Ok(StockQuote {
        ticker,
        price,
        volume,
        timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_quote_line_ok() {
        let q = parse_quote_line("AAPL|101.25|10|42\n").unwrap();
        assert_eq!(q.ticker, "AAPL");
        assert!((q.price - 101.25).abs() < 1e-9);
        assert_eq!(q.volume, 10);
        assert_eq!(q.timestamp, 42);
    }

    #[test]
    fn parse_quote_line_rejects_too_many_fields() {
        let err = parse_quote_line("AAPL|1.0|1|2|3\n").unwrap_err();
        assert!(err.contains("too many"));
    }

    #[test]
    fn parse_quote_line_rejects_bad_number() {
        let err = parse_quote_line("AAPL|oops|1|2\n").unwrap_err();
        assert!(err.contains("bad price"));
    }
}
