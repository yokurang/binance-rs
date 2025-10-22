use serde::de::Error as _;
use serde::Deserializer;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::fmt::Formatter;
use std::str::FromStr;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum BaseExchange {
    BinanceSpot,
    BinanceFutures,
    BinanceOptions,
}

impl fmt::Display for BaseExchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BaseExchange::BinanceSpot => write!(f, "binance_spot"),
            BaseExchange::BinanceFutures => write!(f, "binance_futures"),
            BaseExchange::BinanceOptions => write!(f, "binance_options"),
        }
    }
}

impl FromStr for BaseExchange {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "binance_spot" => Ok(BaseExchange::BinanceSpot),
            "binance_futures" => Ok(BaseExchange::BinanceFutures),
            "binance_options" => Ok(BaseExchange::BinanceOptions),
            _ => Err(format!("Unknown exchange: {}", s)),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct Symbol(String);

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Symbol {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim().to_lowercase();
        if s.is_empty() {
            return Err("empty symbol".into());
        }
        Ok(Symbol(s))
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct BaseSymbol {
    pub symbol: Symbol,
    pub exchange: BaseExchange,
}

impl BaseSymbol {
    pub fn new(symbol: Symbol, exchange: BaseExchange) -> BaseSymbol {
        BaseSymbol { symbol, exchange }
    }
}

impl fmt::Display for BaseSymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.exchange, self.symbol)
    }
}

impl FromStr for BaseSymbol {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split('@').collect();
        if parts.len() != 2 {
            return Err(format!("Invalid Symbol: {}", s));
        }
        Ok(BaseSymbol {
            exchange: BaseExchange::from_str(parts[0])?,
            symbol: Symbol::from_str(parts[1])?,
        })
    }
}

pub trait SymbolLike {
    fn name(&self) -> String;
}

impl SymbolLike for BaseSymbol {
    fn name(&self) -> String {
        format!("{}@{}", self.exchange, self.symbol)
    }
}

pub const BASE_DELIMITER: &str = "@";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
pub enum BaseStream {
    CompositeIndex,
    Trade,
    Depth20_100s,
    DepthDiff100ms,
    MarkPrice1s,
    ForceOrder,
    BookTicker,
    AggTrade,
    KLine1m,
    OptionTicker,
    OptionAggTrade,
    OptionBookTicker,
    OptionDepth100ms,
    OptionKLine1m,
}

impl fmt::Display for BaseStream {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            BaseStream::CompositeIndex => write!(f, "compositeIndex"),
            BaseStream::Trade => write!(f, "trade"),
            BaseStream::Depth20_100s => write!(f, "depth20@100ms"),
            BaseStream::DepthDiff100ms => write!(f, "depth@100ms"),
            BaseStream::MarkPrice1s => write!(f, "markPrice@1s"),
            BaseStream::ForceOrder => write!(f, "forceOrder"),
            BaseStream::BookTicker => write!(f, "bookTicker"),
            BaseStream::AggTrade => write!(f, "aggTrade"),
            BaseStream::KLine1m => write!(f, "kline_1m"),
            BaseStream::OptionTicker => write!(f, "optTicker"),
            BaseStream::OptionAggTrade => write!(f, "optAggTrade"),
            BaseStream::OptionBookTicker => write!(f, "optBookTicker"),
            BaseStream::OptionDepth100ms => write!(f, "optDepth@100ms"),
            BaseStream::OptionKLine1m => write!(f, "optKline_1m"),
        }
    }
}

impl FromStr for BaseStream {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "compositeIndex" => Ok(BaseStream::CompositeIndex),
            "trade" => Ok(BaseStream::Trade),
            "depth20@100ms" => Ok(BaseStream::Depth20_100s),
            "depth@100ms" => Ok(BaseStream::DepthDiff100ms),
            "markPrice@1s" => Ok(BaseStream::MarkPrice1s),
            "forceOrder" => Ok(BaseStream::ForceOrder),
            "bookTicker" => Ok(BaseStream::BookTicker),
            "aggTrade" => Ok(BaseStream::AggTrade),
            "kline_1m" => Ok(BaseStream::KLine1m),
            "optTicker" => Ok(BaseStream::OptionTicker),
            "optAggTrade" => Ok(BaseStream::OptionAggTrade),
            "optBookTicker" => Ok(BaseStream::OptionBookTicker),
            "optDepth@100ms" => Ok(BaseStream::OptionDepth100ms),
            "optKline_1m" => Ok(BaseStream::OptionKLine1m),
            other => Err(format!("Unknown BaseStream '{}'.", other)),
        }
    }
}

impl BaseStream {
    pub fn ws_message_type(&self) -> &'static str {
        match self {
            BaseStream::CompositeIndex => "compositeIndex",
            BaseStream::Trade => "trade",
            BaseStream::Depth20_100s => "",
            BaseStream::DepthDiff100ms => "depthUpdate",
            BaseStream::MarkPrice1s => "markPriceUpdate",
            BaseStream::ForceOrder => "forceOrder",
            BaseStream::BookTicker => "bookTicker",
            BaseStream::AggTrade => "aggTrade",
            BaseStream::KLine1m => "kline",
            BaseStream::OptionTicker => "optionTicker",
            BaseStream::OptionAggTrade => "optionAggTrade",
            BaseStream::OptionBookTicker => "optionBookTicker",
            BaseStream::OptionDepth100ms => "optionDepthUpdate",
            BaseStream::OptionKLine1m => "optionKline",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WSStreamConnection {
    pub symbol: Symbol,
    pub stream: BaseStream,
}

impl<'de> Deserialize<'de> for WSStreamConnection {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        const DELIM: &str = "@";
        let mut parts = raw.splitn(2, DELIM);
        let sym_str = parts
            .next()
            .ok_or_else(|| D::Error::custom("missing symbol"))?;
        let stream_str = parts
            .next()
            .ok_or_else(|| D::Error::custom("missing stream"))?;
        let symbol = Symbol::from_str(sym_str).map_err(D::Error::custom)?;
        let stream = BaseStream::from_str(stream_str).map_err(D::Error::custom)?;
        Ok(WSStreamConnection { symbol, stream })
    }
}

impl WSStreamConnection {
    pub fn to_stream_str(&self) -> String {
        format!("{}{}{}", self.symbol, BASE_DELIMITER, self.stream)
    }
}

#[derive(Deserialize, Debug)]
#[serde(untagged)]
pub enum WsInbound {
    Combined {
        stream: WSStreamConnection,
        data: EventPayload,
    },
    Single(EventPayload),
}

#[derive(Deserialize, Debug)]
#[serde(untagged)]
pub enum EventPayload {
    MarkPrice(MarkPriceEvent),
    BookTicker(BookTickerEvent),
    DepthDiff(DepthDiffEvent),
    CompositeIndex(CompositeIndexEvent),
    PartialDepth(PartialDepthEvent),
    OptionTicker(OptionTickerEvent),
    OptionAggTrade(OptionAggTradeEvent),
    OptionBookTicker(OptionBookTickerEvent),
    OptionDepthDiff(OptionDepthDiffEvent),
    OptionKline(OptionKlineEvent),
    Unknown(Value),
}

#[derive(Deserialize, Debug)]
pub struct MarkPriceEvent {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub p: String,
    #[serde(default)]
    pub i: Option<String>,
    #[serde(default)]
    pub P: Option<String>,
    #[serde(default)]
    pub r: Option<String>,
    #[serde(default)]
    pub T: Option<i64>,
}

#[derive(Deserialize, Debug)]
pub struct BookTickerEvent {
    pub e: String,
    #[serde(default)]
    pub E: Option<i64>,
    #[serde(default)]
    pub u: Option<i64>,
    pub s: String,
    pub b: String,
    pub B: String,
    pub a: String,
    pub A: String,
}

#[derive(Deserialize, Debug)]
pub struct DepthDiffEvent {
    pub e: String,
    pub E: i64,
    #[serde(default)]
    pub T: Option<i64>,
    pub s: String,
    pub U: i64,
    pub u: i64,
    #[serde(default)]
    pub pu: Option<i64>,
    pub b: Vec<[String; 2]>,
    pub a: Vec<[String; 2]>,
}

#[derive(Deserialize, Debug)]
pub struct PartialDepthEvent {
    pub lastUpdateId: i64,
    #[serde(default)]
    pub prevLastUpdateId: Option<i64>,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

#[derive(Deserialize, Debug)]
pub struct CompositeIndexEvent {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub p: String,
    pub C: String,
    pub c: Vec<CompositeComponent>,
}

#[derive(Deserialize, Debug)]
pub struct CompositeComponent {
    pub b: String,
    pub q: String,
    pub w: String,
    pub W: String,
    pub i: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OptionType {
    Call,
    Put,
}

impl fmt::Display for OptionType {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            OptionType::Call => write!(f, "C"),
            OptionType::Put => write!(f, "P"),
        }
    }
}

impl FromStr for OptionType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "C" | "CALL" => Ok(OptionType::Call),
            "P" | "PUT" => Ok(OptionType::Put),
            other => Err(format!("Unknown option type '{}'", other)),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PositionSide {
    Long,
    Short,
}

impl fmt::Display for PositionSide {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            PositionSide::Long => write!(f, "long"),
            PositionSide::Short => write!(f, "short"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct OptionSymbol {
    pub underlying: Symbol,
    pub expiry_yymmdd: i64,
    pub strike: i64,
    pub kind: OptionType,
}

impl fmt::Display for OptionSymbol {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{:06}-{}-{}",
            self.underlying, self.expiry_yymmdd, self.strike, self.kind
        )
    }
}

impl FromStr for OptionSymbol {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() != 4 {
            return Err(format!(
                "Invalid option symbol '{}'; expected UNDERLYING-YYMMDD-STRIKE-C|P",
                s
            ));
        }
        let under_raw = parts[0].to_lowercase();
        let underlying = if under_raw.ends_with("usdt") && under_raw.len() > 4 {
            Symbol(under_raw.trim_end_matches("usdt").to_string())
        } else {
            Symbol(under_raw)
        };
        let expiry_yymmdd: i64 = parts[1]
            .parse::<i64>()
            .map_err(|_| format!("Invalid expiry '{}'", parts[1]))?;
        let strike: i64 = parts[2]
            .parse::<i64>()
            .map_err(|_| format!("Invalid strike '{}'", parts[2]))?;
        let kind = OptionType::from_str(parts[3])?;
        Ok(OptionSymbol {
            underlying,
            expiry_yymmdd,
            strike,
            kind,
        })
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct OptionContractMeta {
    pub multiplier: f64,
    #[serde(default)]
    pub quote_asset: Option<String>,
    #[serde(default)]
    pub settlement_asset: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct OptionPosition {
    pub symbol: OptionSymbol,
    pub side: PositionSide,
    pub quantity: f64,
    pub entry_price: f64,
    #[serde(default)]
    pub meta: Option<OptionContractMeta>,
}

impl OptionPosition {
    pub fn payoff_at(&self, underlying_price: f64) -> f64 {
        let strike = self.symbol.strike as f64;
        let m = self.meta.as_ref().map(|m| m.multiplier).unwrap_or(1.0);
        let intrinsic = match self.symbol.kind {
            OptionType::Call => (underlying_price - strike).max(0.0),
            OptionType::Put => (strike - underlying_price).max(0.0),
        };
        let sign = match self.side {
            PositionSide::Long => 1.0,
            PositionSide::Short => -1.0,
        };
        sign * (intrinsic - self.entry_price) * self.quantity * m
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionTickerEvent {
    pub e: String,
    #[serde(default)]
    pub E: Option<i64>,
    pub s: String,
    #[serde(
        default,
        alias = "p",
        alias = "last",
        alias = "lp",
        alias = "lastPrice"
    )]
    pub price_last: Option<String>,
    #[serde(default, alias = "mark", alias = "mp", alias = "markPrice")]
    pub price_mark: Option<String>,
    #[serde(
        default,
        alias = "u",
        alias = "index",
        alias = "idxPrice",
        alias = "underlyingPrice"
    )]
    pub underlying_price: Option<String>,
    #[serde(default, alias = "b", alias = "bid", alias = "bestBid")]
    pub best_bid_price: Option<String>,
    #[serde(default, alias = "B", alias = "bidQty", alias = "bestBidQty")]
    pub best_bid_qty: Option<String>,
    #[serde(default, alias = "a", alias = "ask", alias = "bestAsk")]
    pub best_ask_price: Option<String>,
    #[serde(default, alias = "A", alias = "askQty", alias = "bestAskQty")]
    pub best_ask_qty: Option<String>,
    #[serde(
        default,
        alias = "vol",
        alias = "VOLUME",
        alias = "volume",
        alias = "v24",
        alias = "volume24h"
    )]
    pub volume_24h: Option<String>,
    #[serde(
        default,
        alias = "oi",
        alias = "openInterest",
        alias = "open_interest",
        alias = "openInterestQty"
    )]
    pub open_interest: Option<String>,
    #[serde(default, alias = "delta", alias = "d")]
    pub greeks_delta: Option<String>,
    #[serde(default, alias = "gamma", alias = "g")]
    pub greeks_gamma: Option<String>,
    #[serde(default, alias = "vega", alias = "ve")]
    pub greeks_vega: Option<String>,
    #[serde(default, alias = "theta", alias = "th")]
    pub greeks_theta: Option<String>,
    #[serde(
        default,
        alias = "iv",
        alias = "impliedVolatility",
        alias = "implied_vol"
    )]
    pub greeks_iv: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionAggTradeEvent {
    pub e: String,
    #[serde(default)]
    pub E: Option<i64>,
    pub s: String,
    #[serde(default)]
    pub t: Option<i64>,
    #[serde(default)]
    pub p: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub m: Option<bool>,
    #[serde(default)]
    pub T: Option<i64>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionBookTickerEvent {
    pub e: String,
    #[serde(default)]
    pub E: Option<i64>,
    pub s: String,
    #[serde(default, alias = "b", alias = "bid", alias = "bestBid")]
    pub best_bid_price: Option<String>,
    #[serde(default, alias = "B", alias = "bidQty", alias = "bestBidQty")]
    pub best_bid_qty: Option<String>,
    #[serde(default, alias = "a", alias = "ask", alias = "bestAsk")]
    pub best_ask_price: Option<String>,
    #[serde(default, alias = "A", alias = "askQty", alias = "bestAskQty")]
    pub best_ask_qty: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionDepthDiffEvent {
    pub e: String,
    pub E: i64,
    pub s: String,
    #[serde(default)]
    pub U: Option<i64>,
    #[serde(default)]
    pub u: Option<i64>,
    #[serde(default)]
    pub b: Option<Vec<[String; 2]>>,
    #[serde(default)]
    pub a: Option<Vec<[String; 2]>>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionKlineEvent {
    pub e: String,
    #[serde(default)]
    pub E: Option<i64>,
    pub s: String,
    pub k: OptionKline,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OptionKline {
    pub t: i64,
    pub T: i64,
    pub s: String,
    pub i: String,
    pub f: i64,
    pub L: i64,
    pub o: String,
    pub c: String,
    pub h: String,
    pub l: String,
    pub v: String,
    pub n: i64,
    pub x: bool,
    pub q: String,
    pub V: String,
    pub Q: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Greeks {
    pub delta: Option<f64>,
    pub gamma: Option<f64>,
    pub vega: Option<f64>,
    pub theta: Option<f64>,
    pub iv: Option<f64>,
}

impl Greeks {
    pub fn from_option_ticker(e: &OptionTickerEvent) -> Self {
        let p = |s: &Option<String>| s.as_ref().and_then(|x| x.parse::<f64>().ok());
        Self {
            delta: p(&e.greeks_delta),
            gamma: p(&e.greeks_gamma),
            vega: p(&e.greeks_vega),
            theta: p(&e.greeks_theta),
            iv: p(&e.greeks_iv),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct OptionMetrics {
    pub price_last: Option<f64>,
    pub price_mark: Option<f64>,
    pub underlying_px: Option<f64>,
    pub best_bid_price: Option<f64>,
    pub best_bid_qty: Option<f64>,
    pub best_ask_price: Option<f64>,
    pub best_ask_qty: Option<f64>,
    pub volume_24h: Option<f64>,
    pub open_interest: Option<f64>,
    pub greeks: Greeks,
}

impl OptionMetrics {
    pub fn from_option_ticker(e: &OptionTickerEvent) -> Self {
        let p = |s: &Option<String>| s.as_ref().and_then(|x| x.parse::<f64>().ok());
        Self {
            price_last: p(&e.price_last),
            price_mark: p(&e.price_mark),
            underlying_px: p(&e.underlying_price),
            best_bid_price: p(&e.best_bid_price),
            best_bid_qty: p(&e.best_bid_qty),
            best_ask_price: p(&e.best_ask_price),
            best_ask_qty: p(&e.best_ask_qty),
            volume_24h: p(&e.volume_24h),
            open_interest: p(&e.open_interest),
            greeks: Greeks::from_option_ticker(e),
        }
    }
}
