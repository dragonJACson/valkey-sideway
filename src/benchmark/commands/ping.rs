//! PING command implementation.

use super::{BenchmarkCommand, resp};

/// PING command - simple connectivity and latency test.
pub struct PingCommand;

impl BenchmarkCommand for PingCommand {
    fn name(&self) -> &'static str {
        "PING"
    }

    fn build_request(&self, _key_index: u64, _data: &[u8], _key_prefix: &str) -> Vec<u8> {
        resp::command(&[b"PING"])
    }

    fn validate_response(&self, response: &[u8]) -> bool {
        // PING returns "+PONG\r\n"
        response.starts_with(b"+PONG") || response.starts_with(b"$4\r\nPONG")
    }
}
