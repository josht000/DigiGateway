//! DigiGateway market-data gateway.
#![allow(clippy::too_many_arguments)] // Actor setup/event payloads are explicit and bounded.

pub mod backfill;
pub mod bar_builder;
pub mod client_ws;
pub mod config;
pub mod hub;
pub mod metrics;
pub mod nats;
pub mod recording;
pub mod replay_interop;
pub mod server;
pub mod upstream;
pub mod watchdog;
