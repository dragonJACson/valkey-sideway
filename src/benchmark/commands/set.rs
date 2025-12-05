//! SET command implementation.

use super::{BenchmarkCommand, generate_key, resp};

/// SET command - sets a key to a value.
pub struct SetCommand {
    data_size: usize,
}

impl SetCommand {
    pub fn new(data_size: usize) -> Self {
        Self { data_size }
    }
}

impl BenchmarkCommand for SetCommand {
    fn name(&self) -> &'static str {
        "SET"
    }

    fn title(&self) -> String {
        format!("SET ({} bytes)", self.data_size)
    }

    fn build_request(&self, key_index: u64, data: &[u8], key_prefix: &str) -> Vec<u8> {
        let key = generate_key(key_prefix, key_index);
        resp::command(&[b"SET", key.as_bytes(), data])
    }

    fn validate_response(&self, response: &[u8]) -> bool {
        // SET returns "+OK\r\n"
        response.starts_with(b"+OK")
    }
}
