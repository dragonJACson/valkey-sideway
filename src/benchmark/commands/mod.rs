//! Benchmark command definitions.
//!
//! This module defines the `BenchmarkCommand` trait and implementations
//! for various Valkey commands (SET, GET, MSET, MGET, etc.).

mod get;
mod mget;
mod mset;
mod ping;
mod set;

pub use get::GetCommand;
pub use mget::MgetCommand;
pub use mset::MsetCommand;
pub use ping::PingCommand;
pub use set::SetCommand;

use rand::Rng;

/// Trait for benchmark commands.
///
/// Implement this trait to add support for new Valkey commands in the benchmark.
/// Each command knows how to:
/// - Build its RESP-encoded request
/// - Validate the response from the server
pub trait BenchmarkCommand: Send + Sync {
    /// Returns the name of the command (e.g., "SET", "GET")
    fn name(&self) -> &'static str;

    /// Returns a descriptive title for the benchmark output
    fn title(&self) -> String {
        self.name().to_string()
    }

    /// Build a RESP-encoded request for this command.
    ///
    /// # Arguments
    /// * `key_index` - The key index to use (for random key generation)
    /// * `data` - Random data payload (used for SET-like commands)
    /// * `key_prefix` - Prefix for key names
    fn build_request(&self, key_index: u64, data: &[u8], key_prefix: &str) -> Vec<u8>;

    /// Validate the response from the server.
    ///
    /// Returns `true` if the response indicates success.
    fn validate_response(&self, response: &[u8]) -> bool;

    /// Returns the number of commands in a single request (for pipelining stats)
    #[allow(dead_code)]
    fn commands_per_request(&self) -> usize {
        1
    }
}

/// Generate a random key based on the key index and keyspace.
pub fn generate_key(key_prefix: &str, key_index: u64) -> String {
    format!("{}:{:012}", key_prefix, key_index)
}

/// Generate a random key index within the keyspace.
pub fn random_key_index(keyspace_len: u64) -> u64 {
    if keyspace_len == 0 {
        0
    } else {
        rand::rng().random_range(0..keyspace_len)
    }
}

/// RESP protocol helpers for building commands.
pub mod resp {
    /// Build a RESP array header
    pub fn array_header(count: usize) -> Vec<u8> {
        format!("*{}\r\n", count).into_bytes()
    }

    /// Build a RESP bulk string
    pub fn bulk_string(s: &[u8]) -> Vec<u8> {
        let mut result = format!("${}\r\n", s.len()).into_bytes();
        result.extend_from_slice(s);
        result.extend_from_slice(b"\r\n");
        result
    }

    /// Build a complete RESP command from parts
    pub fn command(parts: &[&[u8]]) -> Vec<u8> {
        let mut result = array_header(parts.len());
        for part in parts {
            result.extend(bulk_string(part));
        }
        result
    }
}

/// Registry of available benchmark commands.
pub struct CommandRegistry;

impl CommandRegistry {
    /// Get all available command names.
    #[allow(dead_code)]
    pub fn available_commands() -> &'static [&'static str] {
        &["ping", "set", "get", "mset", "mget"]
    }

    /// Create a command by name.
    pub fn create(
        name: &str,
        data_size: usize,
        mkey_count: usize,
    ) -> Option<Box<dyn BenchmarkCommand>> {
        match name.to_lowercase().as_str() {
            "ping" => Some(Box::new(PingCommand)),
            "set" => Some(Box::new(SetCommand::new(data_size))),
            "get" => Some(Box::new(GetCommand)),
            "mset" => Some(Box::new(MsetCommand::new(mkey_count, data_size))),
            "mget" => Some(Box::new(MgetCommand::new(mkey_count))),
            _ => None,
        }
    }
}
