//! Benchmark statistics collection and reporting.
//!
//! Uses HDR Histogram for accurate latency percentile calculations.

use hdrhistogram::Histogram;
use indicatif::ProgressBar;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Minimum latency value for histogram (1 microsecond)
const HISTOGRAM_MIN_VALUE: u64 = 1;
/// Maximum latency value for histogram (10 seconds in microseconds)
const HISTOGRAM_MAX_VALUE: u64 = 10_000_000;
/// Significant figures for histogram precision
const HISTOGRAM_SIGFIG: u8 = 3;

/// Statistics collector for a single benchmark run.
pub struct BenchmarkStats {
    /// Title/name of the benchmark
    title: String,
    /// When the benchmark started
    start_time: Instant,
    /// Total requests to issue
    total_requests: u64,
    /// Completed requests counter
    completed_requests: AtomicU64,
    /// Previous completed count (for throughput calculation)
    previous_completed: AtomicU64,
    /// Previous tick time
    previous_tick: Mutex<Instant>,
    /// Latency histogram (in microseconds)
    latency_histogram: Mutex<Histogram<u64>>,
    /// Current second histogram (for instantaneous stats)
    current_sec_histogram: Mutex<Histogram<u64>>,
    /// Data size used in the benchmark
    data_size: usize,
    /// Number of parallel clients
    num_clients: usize,
}

impl BenchmarkStats {
    /// Create a new stats collector.
    pub fn new(title: &str, total_requests: u64, data_size: usize, num_clients: usize) -> Self {
        Self {
            title: title.to_string(),
            start_time: Instant::now(),
            total_requests,
            completed_requests: AtomicU64::new(0),
            previous_completed: AtomicU64::new(0),
            previous_tick: Mutex::new(Instant::now()),
            latency_histogram: Mutex::new(
                Histogram::new_with_bounds(
                    HISTOGRAM_MIN_VALUE,
                    HISTOGRAM_MAX_VALUE,
                    HISTOGRAM_SIGFIG,
                )
                .expect("Failed to create histogram"),
            ),
            current_sec_histogram: Mutex::new(
                Histogram::new_with_bounds(
                    HISTOGRAM_MIN_VALUE,
                    HISTOGRAM_MAX_VALUE,
                    HISTOGRAM_SIGFIG,
                )
                .expect("Failed to create histogram"),
            ),
            data_size,
            num_clients,
        }
    }

    /// Reset the start time (call this right before the benchmark loop).
    pub fn reset_start_time(&mut self) {
        self.start_time = Instant::now();
        *self.previous_tick.lock().unwrap() = Instant::now();
    }

    /// Record a completed request with its latency.
    pub fn record_latency(&self, latency: Duration) {
        let latency_us = latency.as_micros() as u64;
        // Clamp to histogram bounds
        let latency_us = latency_us.clamp(HISTOGRAM_MIN_VALUE, HISTOGRAM_MAX_VALUE);

        self.completed_requests.fetch_add(1, Ordering::Relaxed);

        if let Ok(mut hist) = self.latency_histogram.lock() {
            let _ = hist.record(latency_us);
        }
        if let Ok(mut hist) = self.current_sec_histogram.lock() {
            let _ = hist.record(latency_us);
        }
    }

    /// Get the number of completed requests.
    pub fn completed(&self) -> u64 {
        self.completed_requests.load(Ordering::Relaxed)
    }

    /// Get the total number of requests.
    #[allow(dead_code)]
    pub fn total(&self) -> u64 {
        self.total_requests
    }

    /// Check if the benchmark is complete.
    pub fn is_complete(&self) -> bool {
        self.completed() >= self.total_requests
    }

    /// Get elapsed time since start.
    pub fn elapsed(&self) -> Duration {
        self.start_time.elapsed()
    }

    /// Get throughput stats for live display.
    /// Returns (overall_rps, instantaneous_rps, overall_avg_ms, instant_avg_ms)
    pub fn get_throughput_stats(&self) -> (f64, f64, f64, f64) {
        let completed = self.completed();
        let elapsed = self.elapsed().as_secs_f64();

        let overall_rps = if elapsed > 0.0 {
            completed as f64 / elapsed
        } else {
            0.0
        };

        let overall_avg_ms = {
            let hist = self.latency_histogram.lock().unwrap();
            hist.mean() / 1000.0
        };

        // Calculate instantaneous stats
        let mut prev_tick = self.previous_tick.lock().unwrap();
        let prev_completed = self.previous_completed.load(Ordering::Relaxed);
        let tick_elapsed = prev_tick.elapsed().as_secs_f64();

        let instantaneous_rps = if tick_elapsed > 0.0 {
            (completed - prev_completed) as f64 / tick_elapsed
        } else {
            overall_rps
        };

        let instant_avg_ms = {
            let mut hist = self.current_sec_histogram.lock().unwrap();
            let avg = hist.mean() / 1000.0;
            hist.reset();
            avg
        };

        // Update previous values
        *prev_tick = Instant::now();
        self.previous_completed.store(completed, Ordering::Relaxed);

        (
            overall_rps,
            instantaneous_rps,
            overall_avg_ms,
            instant_avg_ms,
        )
    }

    /// Print the live throughput line via the progress bar.
    pub fn print_throughput(&self, quiet: bool, progress: Option<&ProgressBar>) {
        if quiet {
            return;
        }

        let (overall_rps, instant_rps, overall_avg, instant_avg) = self.get_throughput_stats();

        let msg = format!(
            "rps={:.1} (overall: {:.1}) avg_msec={:.3} (overall: {:.3})",
            instant_rps, overall_rps, instant_avg, overall_avg
        );

        if let Some(pb) = progress {
            pb.set_message(msg);
        } else {
            print!("\r{}: {}    ", self.title, msg);
            use std::io::Write;
            let _ = std::io::stdout().flush();
        }
    }

    /// Print the final latency report.
    pub fn print_report(&self, quiet: bool, csv: bool) {
        let elapsed = self.elapsed();
        let completed = self.completed();
        let elapsed_secs = elapsed.as_secs_f64();
        let rps = completed as f64 / elapsed_secs;

        let hist = self.latency_histogram.lock().unwrap();

        let p0 = hist.min() as f64 / 1000.0;
        let p50 = hist.value_at_quantile(0.50) as f64 / 1000.0;
        let p95 = hist.value_at_quantile(0.95) as f64 / 1000.0;
        let p99 = hist.value_at_quantile(0.99) as f64 / 1000.0;
        let p100 = hist.max() as f64 / 1000.0;
        let avg = hist.mean() / 1000.0;

        if csv {
            println!(
                "\"{}\",\"{:.2}\",\"{:.3}\",\"{:.3}\",\"{:.3}\",\"{:.3}\",\"{:.3}\",\"{:.3}\"",
                self.title, rps, avg, p0, p50, p95, p99, p100
            );
            return;
        }

        if quiet {
            println!(
                "{}: {:.2} requests per second, p50={:.3} msec",
                self.title, rps, p50
            );
            return;
        }

        // Clear the throughput line
        print!("\r{:80}\r", "");

        println!("====== {} ======", self.title);
        println!(
            "  {} requests completed in {:.2} seconds",
            completed, elapsed_secs
        );
        println!("  {} parallel clients", self.num_clients);
        println!("  {} bytes payload", self.data_size);
        println!("  RDMA transport");
        println!();
        println!("Latency by percentile distribution:");
        println!("  {:>10} <= {:.3} milliseconds (p0)", "0.000%", p0);
        println!("  {:>10} <= {:.3} milliseconds (p50)", "50.000%", p50);
        println!("  {:>10} <= {:.3} milliseconds (p95)", "95.000%", p95);
        println!("  {:>10} <= {:.3} milliseconds (p99)", "99.000%", p99);
        println!(
            "  {:>10} <= {:.3} milliseconds (p100/max)",
            "100.000%", p100
        );
        println!();
        println!("Summary:");
        println!("  throughput: {:.2} requests per second", rps);
        println!("  latency avg: {:.3} msec", avg);
        println!();
    }

    /// Print CSV header.
    pub fn print_csv_header() {
        println!(
            "\"test\",\"rps\",\"avg_latency_ms\",\"min_latency_ms\",\"p50_latency_ms\",\"p95_latency_ms\",\"p99_latency_ms\",\"max_latency_ms\""
        );
    }
}

/// Latency measurement helper using RAII pattern.
#[allow(dead_code)]
pub struct LatencyGuard<'a> {
    stats: &'a BenchmarkStats,
    start: Instant,
}

#[allow(dead_code)]
impl<'a> LatencyGuard<'a> {
    pub fn new(stats: &'a BenchmarkStats) -> Self {
        Self {
            stats,
            start: Instant::now(),
        }
    }
}

impl Drop for LatencyGuard<'_> {
    fn drop(&mut self) {
        self.stats.record_latency(self.start.elapsed());
    }
}
