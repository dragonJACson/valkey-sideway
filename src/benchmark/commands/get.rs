//! GET command implementation.

use super::{BenchmarkCommand, generate_key, resp};

/// GET command - retrieves the value of a key.
pub struct GetCommand;

impl BenchmarkCommand for GetCommand {
    fn name(&self) -> &'static str {
        "GET"
    }

    fn build_request(&self, key_index: u64, _data: &[u8], key_prefix: &str) -> Vec<u8> {
        let key = generate_key(key_prefix, key_index);
        resp::command(&[b"GET", key.as_bytes()])
    }

    fn validate_response(&self, response: &[u8]) -> bool {
        // GET returns either bulk string "$N\r\n...\r\n" or null "$-1\r\n"
        response.starts_with(b"$")
    }
}
