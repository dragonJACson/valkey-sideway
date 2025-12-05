# valkey-sideway

An RDMA benchmark tool for [Valkey](https://valkey.io/), similar to `valkey-benchmark` but using RDMA transport instead of TCP.

Built on top of [sideway](https://github.com/RDMA-Rust/sideway), a Rust RDMA library.

## Features

- RDMA-based communication with Valkey server (requires Valkey with RDMA support)
- Supports common benchmark commands: `PING`, `SET`, `GET`, `MSET`, `MGET`
- Configurable number of parallel connections and request count
- HDR histogram for latency statistics
- Event-based or busy-polling completion modes
- CSV output for integration with analysis tools

## Requirements

- Linux with RDMA-capable hardware (InfiniBand, RoCE, or SoftRoCE)
- RDMA kernel modules and userspace libraries (`rdma-core`, `libibverbs`, `librdmacm`)
- Valkey server with RDMA support enabled

## Building

```bash
cargo build --release
```

## Usage

```bash
# Basic benchmark against local Valkey RDMA server
valkey-sideway --host 192.168.1.100 -n 100000

# Run specific tests with 100 clients
valkey-sideway --host 192.168.1.100 -c 100 -t set,get

# Use busy-polling mode for lower latency
valkey-sideway --host 192.168.1.100 --poll

# Quiet mode with CSV output
valkey-sideway --host 192.168.1.100 -q --csv
```

## Example Output

```
Valkey RDMA Benchmark
=====================
Server: 192.168.1.100:6379
Clients: 50
Requests: 100000
Data size: 3 bytes
Tests: all

====== PING ======
  100000 requests completed in 0.42 seconds
  238095 requests per second
  p50: 0.180 ms, p99: 0.312 ms, p99.9: 0.456 ms
```
