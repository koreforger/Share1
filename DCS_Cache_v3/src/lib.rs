pub mod contracts {
    include!(concat!(env!("OUT_DIR"), "/contracts.rs"));
}
pub mod api;
mod build_scheduler;
pub mod config;
pub mod memory;
pub mod policy;
pub mod protocol;
pub mod routing;
#[cfg(test)]
mod routing_tests;
pub mod runtime;
pub mod secrets;
pub mod security;
pub mod snapshot;
pub mod source;
mod source_build;
pub mod source_map;
pub mod sql;
pub mod store;
pub mod string_key;
pub mod telemetry;
pub mod web;
