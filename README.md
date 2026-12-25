# itch-rs

A production-grade, modular Rust ecosystem for the **NASDAQ TotalView-ITCH 5.0**
market-data protocol — distributed as **à la carte crates**, zero `unsafe` across
the entire workspace, and ~1.5–2.5 ns/message wire-codec latency.

> ITCH is a one-way binary feed describing every event on the NASDAQ order book:
> orders added, executed, cancelled, replaced; trades printing; cross sessions
> clearing; circuit breakers; imbalance indicators; and more.

## Workspace Layout (19 crates)

| Layer | Crate | Purpose |
|---|---|---|
| **Core Protocol** | [`itch-protocol`](crates/itch-protocol) | All 20 ITCH 5.0 messages, strong newtypes, closed-set enums, zero-alloc binary codec, optional `serde` feature |
| **Transports** | [`itch-tcp`](crates/itch-tcp) | Length-prefixed TCP framing over `tokio_util::codec` (`Stream` + `Sink`) |
| | [`itch-soup`](crates/itch-soup) | Production SoupBinTCP 3.00 unicast client & server (login, heartbeat, sequence-resume reconnect) |
| | [`itch-mold`](crates/itch-mold) | Production MoldUDP64 V1.00 multicast receiver, publisher, gap recovery & request server |
| | [`itch-compressed`](crates/itch-compressed) | NASDAQ "Compressed via SoupBinTCP" zstd stream wrapper |
| **Data Sources** | [`itch-source`](crates/itch-source) | `MessageSource`, `SeqStore`, `SubscriptionPolicy` traits + built-in adapters |
| | [`itch-source-redis`](crates/itch-source-redis) | Distributed `RedisSeqStore` backend |
| | [`itch-source-postgres`](crates/itch-source-postgres) | Durable `PostgresSeqStore` backend |
| | [`itch-source-kafka`](crates/itch-source-kafka) | Upstream `KafkaSource` consumer |
| **Order Book & Analytics** | [`itch-book`](crates/itch-book) | L2 & FIFO-strict L3 order-book reconstruction, `BookManager`, OHLCV, VWAP/TWAP, microprice, OBI, time/volume/tick bars |
| | [`itch-orderbook`](crates/itch-orderbook) | Bridge adapter between `OrderBook-rs` and ITCH 5.0 |
| **Replay & Simulation** | [`itch-replay`](crates/itch-replay) | Zero-alloc `.itch` capture reader & writer (Glimpse + Raw) with transparent `.gz` / `.zst` streaming |
| | [`itch-sim`](crates/itch-sim) | Deterministic, FIFO-compliant multi-symbol stochastic market simulator (`MessageSource` + `Iterator`) |
| **Data Science** | [`itch-arrow`](crates/itch-arrow) | Columnar Apache Arrow `RecordBatch` & Zstd-compressed Parquet exporter (Polars / DuckDB ready) |
| **QA & Meta** | [`itch-conformance`](crates/itch-conformance) | Reusable ITCH 5.0 / SoupBinTCP / MoldUDP64 conformance vectors |
| | [`itch-rs`](crates/itch-rs) | Convenience meta-crate with feature-gated re-exports |
| **CLI, TUI & Demos** | [`itch-cli`](crates/itch-cli) (`itch`) | All-in-one CLI (`sim`, `inspect`, `filter`, `convert`, `book`) + live `ratatui` market terminal (`tui`) |
| | [`itch-server`](crates/itch-server) | Pluggable publisher supporting `--transport tcp|soup|mold` and `--source iterator|replay-glimpse|replay-raw` |
| | [`itch-client`](crates/itch-client) | Subscriber supporting `--transport tcp|soup|mold` |

## Quick Start

### 1. All-in-One CLI & Live Terminal (`itch`)

```bash
# Generate a realistic 50,000-message multi-symbol NASDAQ capture
cargo run -p itch-cli -- sim --out sample.itch --count 50000

# Inspect message distribution, throughput, and top symbols (.itch, .gz, .zst)
cargo run -p itch-cli -- inspect sample.itch

# Filter to specific symbols & message types
cargo run -p itch-cli -- filter sample.itch --symbols AAPL,NVDA --types R,A,E,P --out aapl_nvda.itch

# Convert to JSONL, CSV, or Zstd-compressed Apache Parquet (ready for DuckDB / Polars)
cargo run -p itch-cli -- convert sample.itch --to parquet --out sample.parquet
cargo run -p itch-cli -- convert sample.itch --to jsonl   --out sample.jsonl

# Reconstruct L2 order books + spread, microprice, OBI, VWAP, TWAP, OHLCV
cargo run -p itch-cli -- book sample.itch --symbol AAPL --depth 10

# Launch the live interactive ratatui Order Book & Trade Tape terminal!
cargo run -p itch-cli -- tui
# Or replay a capture / attach to a live TCP feed:
cargo run -p itch-cli -- tui --file sample.itch --rate 500
cargo run -p itch-cli -- tui --tcp 127.0.0.1:9100
```

### 2. Client / Server Across Transports (`tcp`, `soup`, `mold`)

```bash
# Terminal A — start server (TCP, SoupBinTCP, or MoldUDP64; synthetic or .itch/.gz/.zst replay)
cargo run -p itch-server -- --transport tcp
cargo run -p itch-server -- --transport soup --bind 127.0.0.1:9100
cargo run -p itch-server -- --transport mold --bind 233.252.0.1:5000 --source replay-glimpse --source-path sample.itch

# Terminal B — subscribe with itch-client
cargo run -p itch-client -- --transport tcp
cargo run -p itch-client -- --transport soup --server 127.0.0.1:9100
cargo run -p itch-client -- --transport mold --server 233.252.0.1:5000 --mold-interface 127.0.0.1
```

## Supported Messages (ITCH 5.0)

All 20 message types from the NASDAQ TotalView-ITCH 5.0 specification are implemented
end-to-end (encode + decode + golden vectors + property tests + optional `serde`):

| Tag | Name | Body (B) |
|---|---|---:|
| `S` | System Event | 11 |
| `R` | Stock Directory | 38 |
| `H` | Stock Trading Action | 24 |
| `Y` | Reg SHO Restriction | 19 |
| `L` | Market Participant Position | 25 |
| `V` | MWCB Decline Level | 34 |
| `W` | MWCB Status | 11 |
| `K` | IPO Quoting Period Update | 27 |
| `A` | Add Order | 35 |
| `F` | Add Order with MPID | 39 |
| `E` | Order Executed | 30 |
| `C` | Order Executed with Price | 35 |
| `X` | Order Cancel | 22 |
| `D` | Order Delete | 18 |
| `U` | Order Replace | 34 |
| `P` | Trade (Non-Cross) | 43 |
| `Q` | Cross Trade | 39 |
| `B` | Broken Trade | 18 |
| `I` | NOII | 49 |
| `N` | Retail Price Improvement | 19 |

## Design Principles

- **`#![forbid(unsafe_code)]`** enforced workspace-wide.
- **Zero-allocation wire codec**: `Message::decode` and `Message::encode` allocate nothing on the hot path (~1.5–2.5 ns/msg on Apple M-series).
- **Fixed-point integer prices**: `Price4` (`u32 / 10⁴`) and `Price8` (`u64 / 10⁸`) stay integer on the hot path.
- **Strict crate boundaries**: `itch-protocol` has zero I/O or async dependencies; sibling transports (`itch-tcp`, `itch-soup`, `itch-mold`) never depend on each other.
- **Exhaustive closed-set matching**: no wildcard `_` arms on `Message` or ASCII-coded enums.

See [`docs/`](docs/README.md) for the full architecture, protocol spec, transport spec, ADRs, benchmarks, and roadmap.

## Contribution and Contact

### **Contact Information**
- **Author**: Joaquín Béjar García
- **Email**: jb@taunais.com
- **Telegram**: [@joaquin_bejar](https://t.me/joaquin_bejar)
- **Repository**: <https://github.com/joaquinbejar/itch-rs>

## License

Dual-licensed under MIT or Apache-2.0, at your option.

<!-- related-projects:start -->
## Related projects

No other repositories by the same author depend on this project, and it depends on none of them. See all repositories at https://github.com/joaquinbejar?tab=repositories.

<!-- related-projects:end -->
