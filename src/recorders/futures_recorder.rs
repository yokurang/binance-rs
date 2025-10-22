use crate::utils::base::{BaseStream, Symbol};
use crate::utils::BASE_DELIMITER;
use crate::recorders::base_recorder::connect_ws_with_handler;
use serde_json::Value;

pub const BINANCE_FUTURES_WS_BASE: &str = "wss://fstream.binance.com/stream?streams=";

fn fut_mark_price(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::MarkPrice1s)
}
fn fut_composite_index(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::CompositeIndex)
}
fn fut_depth(sym: &Symbol) -> String {
    format!("{}{}{}", sym, BASE_DELIMITER, BaseStream::DepthDiff100ms)
}

fn log_futures_event(stream: &str, data: &Value, raw: &str) {
    let e = data.get("e").and_then(|x| x.as_str()).unwrap_or("");
    match e {
        "markPriceUpdate" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let et = data.get("E").and_then(|x| x.as_i64()).unwrap_or(0);
            let p = data.get("p").and_then(|x| x.as_str()).unwrap_or("");
            let r = data.get("r").and_then(|x| x.as_str()).unwrap_or("");
            let nxt = data.get("T").and_then(|x| x.as_i64()).unwrap_or(0);
            println!("[MARK] stream={} e={} s={} E={} p={} r={} T={}", stream, e, sym, et, p, r, nxt);
        }
        "compositeIndex" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let et = data.get("E").and_then(|x| x.as_i64()).unwrap_or(0);
            let p = data.get("p").and_then(|x| x.as_str()).unwrap_or("");
            let c_cnt = data.get("c").and_then(|x| x.as_array()).map(|a| a.len()).unwrap_or(0);
            println!("[COMP] stream={} e={} s={} E={} price={} components={}", stream, e, sym, et, p, c_cnt);
        }
        "depthUpdate" => {
            let sym = data.get("s").and_then(|x| x.as_str()).unwrap_or("");
            let et = data.get("E").and_then(|x| x.as_i64()).unwrap_or(0);
            let first = data.get("U").and_then(|x| x.as_i64()).unwrap_or(0);
            let last = data.get("u").and_then(|x| x.as_i64()).unwrap_or(0);
            let bids = data.get("b").and_then(|x| x.as_array()).map(|a| a.len()).unwrap_or(0);
            let asks = data.get("a").and_then(|x| x.as_array()).map(|a| a.len()).unwrap_or(0);
            println!("[DEPTH] stream={} e={} s={} E={} U={} u={} b_updates={} a_updates={}", stream, e, sym, et, first, last, bids, asks);
        }
        _ => {
            if !e.is_empty() {
                println!("[OTHER] stream={} e={} raw={}", stream, e, raw);
            } else {
                println!("[RAW] {}", raw);
            }
        }
    }
}

pub async fn connect_futures_ws(symbols: Vec<Symbol>) {
    let streams: Vec<String> = symbols
        .iter()
        .flat_map(|sym| vec![fut_mark_price(sym), fut_composite_index(sym), fut_depth(sym)])
        .collect();
    let ws_url = format!("{}{}", BINANCE_FUTURES_WS_BASE, streams.join("/"));
    connect_ws_with_handler(ws_url, |stream, data, raw| log_futures_event(stream, data, raw)).await;
}
