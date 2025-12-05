//! Benchmark module for valkey-sideway.
//!
//! This module provides a benchmarking framework for testing Valkey over RDMA,
//! similar to valkey-benchmark but using the RDMA transport.

pub mod client;
pub mod commands;
pub mod config;
pub mod runner;
pub mod stats;

pub use config::BenchmarkConfig;
pub use runner::BenchmarkRunner;
