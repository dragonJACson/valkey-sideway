//! Valkey RDMA Benchmark Tool
//!
//! A benchmarking tool for testing Valkey performance over RDMA transport,
//! similar to valkey-benchmark but using RDMA instead of TCP.

mod benchmark;
mod rdma_protocol;

use anyhow::Result;
use clap::Parser;
use log::{debug, info};

use benchmark::{BenchmarkConfig, BenchmarkRunner};

fn main() -> Result<()> {
    // Initialize logger - set RUST_LOG=debug or RUST_LOG=trace for verbose output
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let config = BenchmarkConfig::parse();
    debug!("Parsed config: {:?}", config);

    // Print banner unless in quiet/CSV mode
    if !config.quiet && !config.csv {
        println!("Valkey RDMA Benchmark");
        println!("=====================");
        println!("Server: {}:{}", config.host, config.port);
        println!("Clients: {}", config.clients);
        println!("Requests: {}", config.requests);
        println!("Data size: {} bytes", config.data_size);
        if config.keyspace_len > 0 {
            println!("Keyspace: {}", config.keyspace_len);
        }
        if let Some(ref tests) = config.tests {
            println!("Tests: {}", tests.join(", "));
        } else {
            println!("Tests: all");
        }
        println!();
        println!("Tip: Set RUST_LOG=debug or RUST_LOG=trace for verbose logging");
        println!();
    }

    info!("Starting benchmark against {}:{}", config.host, config.port);

    let runner = BenchmarkRunner::new(config);
    runner.run()
}
