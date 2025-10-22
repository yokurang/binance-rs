use crate::utils::base::{
    BaseStream, OptionAggTradeEvent, OptionBookTickerEvent, OptionDepthDiffEvent, OptionKlineEvent,
    OptionMetrics, OptionSymbol, OptionTickerEvent,
};
use crate::utils::BASE_DELIMITER;
use crate::recorders::base_recorder::connect_ws_with_handler;
use serde_json::Value;

// Correct options WS base (combined streams).
// Docs: https://developers.binance.com/docs/derivatives/option/websocket-market-streams
pub const BINANCE_OPTIONS_WS_BASE: &str =
    "wss://nbstream.binance.com/eoptions/stream?streams=";

// Per-instrument streams (see docs above).
fn opt_ticker(inst: &OptionSymbol) -> String {
    format!("{}{}{}", inst, BASE_DELIMITER, "ticker")
}
fn opt_trade(inst: &OptionSymbol) -> String {
    format!("{}{}{}", inst, BASE_DELIMITER, "trade")
}
fn opt_kline_1m(inst: &OptionSymbol) -> String {
    format!("{}{}{}", inst, BASE_DELIMITER, "kline_1m")
}
// Choose a depth level you want (10, 20, 50, 100) + optional @100ms cadence.
fn opt_depth_100_100ms(inst: &OptionSymbol) -> String {
    format!("{}{}{}", inst, BASE_DELIMITER, "depth100@100ms")
}

// Underlying-level auxiliary streams (handy for ETH options research)
fn underlying_mark_price(underlying_upper: &str) -> String {
    format!("{}{}{}", underlying_upper, BASE_DELIMITER, "markPrice")
}
fn underlying_ticker_by_expiry(underlying_upper: &str, yymmdd: &str) -> String {
    format!("{}{}{}{}{}", underlying_upper, BASE_DELIMITER, "ticker", BASE_DELIMITER, yymmdd)
}
fn underlying_open_interest(underlying_upper: &str, yymmdd: &str) -> String {
    format!("{}{}{}{}{}", underlying_upper, BASE_DELIMITER, "openInterest", BASE_DELIMITER, yymmdd)
}

fn log_options_event(stream: &str, data: &Value, raw: &str) {
    let e = data.get("e").and_then(|x| x.as_str()).unwrap_or("");
    match e {
        // per-instrument ticker (24h stats) — event name is "24hrTicker" in some payloads,
        // but we keep tolerant deserialization using OptionTickerEvent.
        "ticker" | "24hrTicker" | "optionTicker" => {
            if let Ok(t) = serde_json::from_value::<OptionTickerEvent>(data.clone()) {
                let m = OptionMetrics::from_option_ticker(&t);
                println!(
                    "[OPT-TICK] stream={} s={} last={:?} mark={:?} u_px={:?} bid={:?}@{:?} ask={:?}@{:?} vol24h={:?} OI={:?} Δ={:?} Γ={:?} ν={:?} Θ={:?} IV={:?}",
                    stream,
                    t.s,
                    m.price_last,
                    m.price_mark,
                    m.underlying_px,
                    m.best_bid_price, m.best_bid_qty,
                    m.best_ask_price, m.best_ask_qty,
                    m.volume_24h,
                    m.open_interest,
                    m.greeks.delta, m.greeks.gamma, m.greeks.vega, m.greeks.theta, m.greeks.iv
                );
            } else {
                println!("[OPT-TICK-RAW] stream={} raw={}", stream, raw);
            }
        }
        "trade" | "optionAggTrade" => {
            // optional: parse OptionAggTradeEvent if you want typed; print compact for now
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let p = data.get("p").and_then(|x| x.as_str()).unwrap_or("");
            let q = data.get("q").and_then(|x| x.as_str()).unwrap_or("");
            let t = data.get("t").and_then(|x| x.as_i64()).unwrap_or(0);
            let T = data.get("T").and_then(|x| x.as_i64()).unwrap_or(0);
            println!("[OPT-TRD] stream={} s={} id={} p={} q={} T={}", stream, sym, t, p, q, T);
        }
        "kline" | "optionKline" => {
            if let Ok(ke) = serde_json::from_value::<OptionKlineEvent>(data.clone()) {
                let k = ke.k;
                println!(
                    "[OPT-KLINE] stream={} s={} i={} t={} T={} o={} h={} l={} c={} v={}",
                    stream, ke.s, k.i, k.t, k.T, k.o, k.h, k.l, k.c, k.v
                );
            } else {
                println!("[OPT-KLINE-RAW] stream={} raw={}", stream, raw);
            }
        }
        // Depth events for options can vary; print sizes if present
        "depthUpdate" | "optionDepthUpdate" => {
            if let Ok(dd) = serde_json::from_value::<OptionDepthDiffEvent>(data.clone()) {
                let b = dd.b.as_ref().map(|x| x.len()).unwrap_or(0);
                let a = dd.a.as_ref().map(|x| x.len()).unwrap_or(0);
                println!(
                    "[OPT-DEPTH] stream={} s={} E={} U={:?} u={:?} b_updates={} a_updates={}",
                    stream, dd.s, dd.E, dd.U, dd.u, b, a
                );
            } else {
                println!("[OPT-DEPTH-RAW] stream={} raw={}", stream, raw);
            }
        }
        // Underlying-level streams (markPrice / OI / ticker-by-expiry) — print compact
        "markPrice" => {
            let u = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let p = data.get("p").and_then(|x| x.as_str()).unwrap_or("");
            println!("[OPT-MARK] stream={} underlying={} markPrice={}", stream, u, p);
        }
        "openInterest" => {
            let u = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let d = data.get("d").and_then(|x| x.as_str()).unwrap_or("");
            let oi = data.get("oi").and_then(|x| x.as_str()).unwrap_or("");
            println!("[OPT-OI] stream={} underlying={} expiry={} oi={}", stream, u, d, oi);
        }
        _ => {
            if !e.is_empty() {
                println!("[OPT-OTHER] stream={} e={} raw={}", stream, e, raw);
            } else {
                println!("[OPT-RAW] {}", raw);
            }
        }
    }
}

// Call this with ETH options instruments.
// Optionally pass an expiry like "251228" to include underlying-level OI/ticker streams.
pub async fn connect_options_ws(instruments: Vec<OptionSymbol>, underlying_expiry_yymmdd: Option<&str>) {
    let mut streams: Vec<String> = instruments
        .iter()
        .flat_map(|ins| vec![
            opt_ticker(ins),
            opt_trade(ins),
            opt_kline_1m(ins),
            opt_depth_100_100ms(ins),
        ])
        .collect();

    // If all instruments are ETH*, add helpful underlying streams.
    let all_eth = instruments.iter().all(|s| s.underlying.to_string().eq_ignore_ascii_case("eth"));
    if all_eth {
        streams.push(underlying_mark_price("ETH")); // mark price for ETH options universe
        if let Some(exp) = underlying_expiry_yymmdd {
            streams.push(underlying_ticker_by_expiry("ETH", exp));
            streams.push(underlying_open_interest("ETH", exp));
        }
    }

    let ws_url = format!("{}{}", BINANCE_OPTIONS_WS_BASE, streams.join("/"));
    connect_ws_with_handler(ws_url, |stream, data, raw| log_options_event(stream, data, raw)).await;
}
