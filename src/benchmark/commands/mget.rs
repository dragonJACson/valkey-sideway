//! MGET command implementation.

use super::{BenchmarkCommand, generate_key, resp};

/// MGET command - retrieves multiple keys atomically.
pub struct MgetCommand {
    key_count: usize,
}

impl MgetCommand {
    pub fn new(key_count: usize) -> Self {
        Self { key_count }
    }
}

impl BenchmarkCommand for MgetCommand {
    fn name(&self) -> &'static str {
        "MGET"
    }

    fn title(&self) -> String {
        format!("MGET ({} keys)", self.key_count)
    }

    fn build_request(&self, key_index: u64, _data: &[u8], key_prefix: &str) -> Vec<u8> {
        // MGET key1 key2 key3 ...
        let mut parts: Vec<Vec<u8>> = Vec::with_capacity(1 + self.key_count);
        parts.push(b"MGET".to_vec());

        for i in 0..self.key_count {
            let key = generate_key(key_prefix, key_index.wrapping_add(i as u64));
            parts.push(key.into_bytes());
        }

        let refs: Vec<&[u8]> = parts.iter().map(|v| v.as_slice()).collect();
        resp::command(&refs)
    }

    fn validate_response(&self, response: &[u8]) -> bool {
        // MGET returns an array "*N\r\n..."
        response.starts_with(b"*")
    }

    fn commands_per_request(&self) -> usize {
        self.key_count
    }
}
