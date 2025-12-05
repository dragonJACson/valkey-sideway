//! MSET command implementation.

use super::{BenchmarkCommand, generate_key, resp};

/// MSET command - sets multiple keys to values atomically.
pub struct MsetCommand {
    key_count: usize,
    data_size: usize,
}

impl MsetCommand {
    pub fn new(key_count: usize, data_size: usize) -> Self {
        Self {
            key_count,
            data_size,
        }
    }
}

impl BenchmarkCommand for MsetCommand {
    fn name(&self) -> &'static str {
        "MSET"
    }

    fn title(&self) -> String {
        format!(
            "MSET ({} keys, {} bytes each)",
            self.key_count, self.data_size
        )
    }

    fn build_request(&self, key_index: u64, data: &[u8], key_prefix: &str) -> Vec<u8> {
        // MSET key1 value1 key2 value2 ...
        let mut parts: Vec<Vec<u8>> = Vec::with_capacity(1 + self.key_count * 2);
        parts.push(b"MSET".to_vec());

        for i in 0..self.key_count {
            let key = generate_key(key_prefix, key_index.wrapping_add(i as u64));
            parts.push(key.into_bytes());
            parts.push(data.to_vec());
        }

        let refs: Vec<&[u8]> = parts.iter().map(|v| v.as_slice()).collect();
        resp::command(&refs)
    }

    fn validate_response(&self, response: &[u8]) -> bool {
        // MSET returns "+OK\r\n"
        response.starts_with(b"+OK")
    }

    fn commands_per_request(&self) -> usize {
        self.key_count
    }
}
