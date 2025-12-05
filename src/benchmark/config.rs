//! Benchmark configuration and CLI argument parsing.

use clap::Parser;
use std::net::IpAddr;

/// Completion queue notification mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompletionMode {
    /// Event-based: block on completion channel until CQ event arrives.
    #[default]
    Event,
    /// Polling: busy-poll the CQ without blocking.
    Polling,
}

/// Valkey RDMA Benchmark Tool
///
/// A benchmarking tool for testing Valkey performance over RDMA transport,
/// similar to valkey-benchmark but using RDMA instead of TCP.
#[derive(Parser, Debug, Clone)]
#[command(name = "valkey-sideway-bench")]
#[command(version, about, long_about = None)]
pub struct BenchmarkConfig {
    /// Server hostname or IP address
    #[arg(long, default_value = "127.0.0.1")]
    pub host: IpAddr,

    /// Server port
    #[arg(short = 'p', long, default_value_t = 6379)]
    pub port: u16,

    /// Local bind address (optional)
    #[arg(short = 'b', long)]
    pub bind_address: Option<IpAddr>,

    /// Number of parallel connections
    #[arg(short = 'c', long, default_value_t = 50)]
    pub clients: usize,

    /// Total number of requests
    #[arg(short = 'n', long, default_value_t = 100000)]
    pub requests: u64,

    /// Data size of SET/GET value in bytes
    #[arg(short = 'd', long, default_value_t = 3)]
    pub data_size: usize,

    /// Use random keys from keyspace of this size.
    /// Using this option the benchmark will use random keys
    /// for SET/GET/INCR operations.
    #[arg(short = 'r', long, default_value_t = 0)]
    pub keyspace_len: u64,

    /// Only run the comma-separated list of tests.
    /// Available tests: ping, set, get, incr, mset, mget
    #[arg(short = 't', long, value_delimiter = ',')]
    pub tests: Option<Vec<String>>,

    /// Number of pipelined requests (1 = no pipelining)
    #[arg(short = 'P', long, default_value_t = 1)]
    pub pipeline: usize,

    /// Quiet mode - only show query/sec values
    #[arg(short = 'q', long, default_value_t = false)]
    pub quiet: bool,

    /// Output in CSV format
    #[arg(long, default_value_t = false)]
    pub csv: bool,

    /// Loop forever running the tests
    #[arg(short = 'l', long, default_value_t = false)]
    pub loop_forever: bool,

    /// Key prefix to use for benchmark keys
    #[arg(long, default_value = "key")]
    pub key_prefix: String,

    /// Use busy-polling mode instead of event-based completion notification.
    /// Polling may reduce latency at the cost of higher CPU usage.
    #[arg(long, default_value_t = false)]
    pub poll: bool,
}

impl BenchmarkConfig {
    /// Returns the completion mode based on CLI flags.
    pub fn completion_mode(&self) -> CompletionMode {
        if self.poll {
            CompletionMode::Polling
        } else {
            CompletionMode::Event
        }
    }

    /// Check if a specific test is selected to run
    pub fn is_test_selected(&self, test_name: &str) -> bool {
        match &self.tests {
            Some(tests) => tests.iter().any(|t| t.eq_ignore_ascii_case(test_name)),
            None => true, // Run all tests if none specified
        }
    }

    /// Get the keyspace length, defaulting to requests count if not set
    pub fn effective_keyspace_len(&self) -> u64 {
        if self.keyspace_len > 0 {
            self.keyspace_len
        } else {
            self.requests
        }
    }
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".parse().unwrap(),
            port: 6379,
            bind_address: None,
            clients: 50,
            requests: 100000,
            data_size: 3,
            keyspace_len: 0,
            tests: None,
            pipeline: 1,
            quiet: false,
            csv: false,
            loop_forever: false,
            key_prefix: "key".to_string(),
            poll: false,
        }
    }
}
