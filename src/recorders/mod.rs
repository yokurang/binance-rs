pub mod base_recorder;

#[cfg(feature = "futures")]
pub mod futures_recorder;

#[cfg(feature = "spot")]
pub mod spot_recorder;

#[cfg(feature = "options")]
pub mod options_recorder;

// Re-exports gated by features
#[cfg(feature = "futures")]
pub use futures_recorder::connect_futures_ws;

#[cfg(feature = "spot")]
pub use spot_recorder::connect_spot_ws;

#[cfg(feature = "options")]
pub use options_recorder::connect_options_ws;
