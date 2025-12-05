//! Benchmark runner - orchestrates the benchmark execution.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use indicatif::{ProgressBar, ProgressStyle};
use log::{debug, info, trace};
use rand::Rng;

use super::client::RdmaClient;
use super::commands::{BenchmarkCommand, CommandRegistry, random_key_index};
use super::config::BenchmarkConfig;
use super::stats::BenchmarkStats;

/// Throughput display interval
const THROUGHPUT_INTERVAL: Duration = Duration::from_millis(250);

/// Benchmark runner.
pub struct BenchmarkRunner {
    config: BenchmarkConfig,
}

impl BenchmarkRunner {
    /// Create a new benchmark runner.
    pub fn new(config: BenchmarkConfig) -> Self {
        Self { config }
    }

    /// Run all selected benchmarks.
    pub fn run(&self) -> Result<()> {
        // Print CSV header if needed
        if self.config.csv {
            BenchmarkStats::print_csv_header();
        }

        // Generate random data for payloads
        let mut data = generate_random_data(self.config.data_size);

        loop {
            // Run PING benchmark
            if self.config.is_test_selected("ping") {
                self.run_single_benchmark(
                    CommandRegistry::create("ping", self.config.data_size, 10).unwrap(),
                    &mut data,
                )?;
            }

            // Run SET benchmark
            if self.config.is_test_selected("set") {
                self.run_single_benchmark(
                    CommandRegistry::create("set", self.config.data_size, 10).unwrap(),
                    &mut data,
                )?;
            }

            // Run GET benchmark
            if self.config.is_test_selected("get") {
                self.run_single_benchmark(
                    CommandRegistry::create("get", self.config.data_size, 10).unwrap(),
                    &mut data,
                )?;
            }

            // Run MSET benchmark
            if self.config.is_test_selected("mset") {
                self.run_single_benchmark(
                    CommandRegistry::create("mset", self.config.data_size, 10).unwrap(),
                    &mut data,
                )?;
            }

            // Run MGET benchmark
            if self.config.is_test_selected("mget") {
                self.run_single_benchmark(
                    CommandRegistry::create("mget", self.config.data_size, 10).unwrap(),
                    &mut data,
                )?;
            }

            if !self.config.loop_forever {
                break;
            }

            if !self.config.csv {
                println!();
            }
        }

        Ok(())
    }

    /// Run a single benchmark for a specific command.
    fn run_single_benchmark(
        &self,
        command: Box<dyn BenchmarkCommand>,
        data: &mut [u8],
    ) -> Result<()> {
        info!("Starting benchmark: {}", command.title());

        let command = Arc::new(command);
        let mut stats = BenchmarkStats::new(
            &command.title(),
            self.config.requests,
            self.config.data_size,
            self.config.clients,
        );

        // Create progress bar (only if not quiet and not CSV)
        let progress = if !self.config.quiet && !self.config.csv {
            let pb = ProgressBar::new(self.config.requests);
            pb.set_style(
                ProgressStyle::default_bar()
                    .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} {msg}")
                    .unwrap()
                    .progress_chars("#>-"),
            );
            Some(pb)
        } else {
            None
        };

        // Connect client
        debug!("Connecting RDMA client for benchmark");
        let mut client = RdmaClient::connect(
            self.config.host,
            self.config.port,
            self.config.bind_address,
            self.config.completion_mode(),
        )?;
        info!("Client connected, starting benchmark loop");

        stats.reset_start_time();
        let keyspace = self.config.effective_keyspace_len();

        // Main benchmark loop
        let mut last_throughput = Instant::now();
        let mut request_count = 0u64;

        while !stats.is_complete() {
            // Generate random key index
            let key_index = random_key_index(keyspace);

            // Build request
            let request = command.build_request(key_index, data, &self.config.key_prefix);

            if request_count < 3 {
                debug!(
                    "Request #{}: key_index={}, cmd_preview={:?}",
                    request_count,
                    key_index,
                    String::from_utf8_lossy(&request[..request.len().min(80)])
                );
            }

            // Execute and measure
            let start = Instant::now();
            let response = client.execute(&request)?;
            let latency = start.elapsed();

            if request_count < 3 {
                debug!(
                    "Response #{}: latency={:?}, preview={:?}",
                    request_count,
                    latency,
                    String::from_utf8_lossy(&response[..response.len().min(80)])
                );
            }

            request_count += 1;

            // Record stats
            stats.record_latency(latency);

            // Validate response
            if !command.validate_response(&response) {
                trace!(
                    "Invalid response for {}: {:?}",
                    command.name(),
                    String::from_utf8_lossy(&response)
                );
            }

            // Update progress bar
            if let Some(ref pb) = progress {
                pb.set_position(stats.completed());
            }

            // Print throughput periodically
            if !self.config.quiet
                && !self.config.csv
                && last_throughput.elapsed() >= THROUGHPUT_INTERVAL
            {
                stats.print_throughput(self.config.quiet, progress.as_ref());
                last_throughput = Instant::now();
            }
        }

        // Finish progress bar
        if let Some(pb) = progress {
            pb.finish_and_clear();
        }

        info!(
            "Benchmark {} completed: {} requests",
            command.name(),
            request_count
        );

        // Print final report
        stats.print_report(self.config.quiet, self.config.csv);

        Ok(())
    }
}

/// Generate random alphanumeric data of the specified size.
fn generate_random_data(size: usize) -> Vec<u8> {
    const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::rng();

    (0..size)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx]
        })
        .collect()
}
