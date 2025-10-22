use crate::utils::base::{BaseStream, Symbol};
use crate::utils::BASE_DELIMITER;
use crate::recorders::base_recorder::connect_ws_with_handler;
use serde_json::Value;

pub const BINANCE_SPOT_WS_BASE: &str = "wss://stream.binance.com:9443/stream?streams=";

fn spot_agg_trade(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::AggTrade)
}
fn spot_book_ticker(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::BookTicker)
}
fn spot_depth(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::DepthDiff100ms)
}
fn spot_kline_1m(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::KLine1m)
}

fn log_spot_event(stream: &str, data: &Value, raw: &str) {
    let e = data.get("e").and_then(|x| x.as_str()).unwrap_or("");
    match e {
        "aggTrade" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let t = data.get("t").and_then(|x| x.as_i64()).unwrap_or(0);
            let p = data.get("p").and_then(|x| x.as_str()).unwrap_or("");
            let q = data.get("q").and_then(|x| x.as_str()).unwrap_or("");
            let T = data.get("T").and_then(|x| x.as_i64()).unwrap_or(0);
            let m = data.get("m").and_then(|x| x.as_bool()).unwrap_or(false);
            println!("[SPOT-TRD] stream={} s={} id={} p={} q={} T={} maker={}", stream, sym, t, p, q, T, m);
        }
        "bookTicker" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let b = data.get("b").and_then(|x| x.as_str()).unwrap_or("");
            let B = data.get("B").and_then(|x| x.as_str()).unwrap_or("");
            let a = data.get("a").and_then(|x| x.as_str()).unwrap_or("");
            let A = data.get("A").and_then(|x| x.as_str()).unwrap_or("");
            println!("[SPOT-BT] stream={} s={} bid={}@{} ask={}@{}", stream, sym, b, B, a, A);
        }
        "depthUpdate" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let et = data.get("E").and_then(|x| x.as_i64()).unwrap_or(0);
            let first = data.get("U").and_then(|x| x.as_i64()).unwrap_or(0);
            let last = data.get("u").and_then(|x| x.as_i64()).unwrap_or(0);
            let bids = data.get("b").and_then(|x| x.as_array()).map(|a| a.len()).unwrap_or(0);
            let asks = data.get("a").and_then(|x| x.as_array()).map(|a| a.len()).unwrap_or(0);
            println!("[SPOT-DEPTH] stream={} s={} E={} U={} u={} b_updates={} a_updates={}", stream, sym, et, first, last, bids, asks);
        }
        "kline" => {
            if let Some(k) = data.get("k") {
                let s = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
                let i = k.get("i").and_then(|x| x.as_str()).unwrap_or("");
                let t = k.get("t").and_then(|x| x.as_i64()).unwrap_or(0);
                let T = k.get("T").and_then(|x| x.as_i64()).unwrap_or(0);
                let o = k.get("o").and_then(|x| x.as_str()).unwrap_or("");
                let h = k.get("h").and_then(|x| x.as_str()).unwrap_or("");
                let l = k.get("l").and_then(|x| x.as_str()).unwrap_or("");
                let c = k.get("c").and_then(|x| x.as_str()).unwrap_or("");
                let v = k.get("v").and_then(|x| x.as_str()).unwrap_or("");
                println!("[SPOT-KLINE] stream={} s={} i={} t={} T={} o={} h={} l={} c={} v={}", stream, s, i, t, T, o, h, l, c, v);
            } else {
                println!("[SPOT-KLINE-RAW] stream={} raw={}", stream, raw);
            }
        }
        _ => {
            if !e.is_empty() {
                println!("[SPOT-OTHER] stream={} e={} raw={}", stream, e, raw);
            } else {
                println!("[SPOT-RAW] {}", raw);
            }
        }
    }
}

pub async fn connect_spot_ws(symbols: Vec<Symbol>) {
    let streams: Vec<String> = symbols
        .iter()
        .flat_map(|sym| vec![
            spot_agg_trade(sym),
            spot_book_ticker(sym),
            spot_depth(sym),
            spot_kline_1m(sym),
        ])
        .collect();
    let ws_url = format!("{}{}", BINANCE_SPOT_WS_BASE, streams.join("/"));
    connect_ws_with_handler(ws_url, |stream, data, raw| log_spot_event(stream, data, raw)).await;
}
