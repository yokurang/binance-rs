use std::str::FromStr;
use crate::recorders::connect_options_ws;
use crate::utils::base::OptionSymbol;

mod recorders;
mod utils;
mod data;

#[tokio::main]
async fn main() {
    let instruments = vec![
        OptionSymbol::from_str("ETH-251228-2500-C").unwrap(),
        OptionSymbol::from_str("ETH-251228-2500-P").unwrap(),
        OptionSymbol::from_str("ETH-251228-3000-C").unwrap(),
        OptionSymbol::from_str("ETH-251228-3000-P").unwrap(),
        OptionSymbol::from_str("ETH-251228-3500-C").unwrap(),
        OptionSymbol::from_str("ETH-251228-3500-P").unwrap(),
        OptionSymbol::from_str("ETH-251228-4000-C").unwrap(),
        OptionSymbol::from_str("ETH-251228-4000-P").unwrap(),
    ];

    // Option A: no underlying-level expiry streams
    connect_options_ws(instruments, None).await;

    // Option B: include ETH@ticker@<YYMMDD> and ETH@openInterest@<YYMMDD>
    // connect_options_ws(instruments, Some("251228")).await;
}
