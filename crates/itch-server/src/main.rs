//! Demo ITCH 5.0 publisher binary.
//!
//! Thin glue layer per ADR-0012 (`docs/ITCH-SOURCE.md` §6).
//! Wires a pluggable `MessageSource`, a durable `SeqStore` for
//! retransmission, a `SubscriptionPolicy` for warmup, and a
//! runtime-selectable transport (`tcp` / `soup` / `mold`) into a
//! single publisher.
//!
//! On startup, binds a listener (default `127.0.0.1:9100`,
//! override via `--bind ADDR` or `ITCH_BIND` env var) and serves
//! clients with a configurable message source (`iterator`,
//! `replay-glimpse`, or `replay-raw`, including transparent `.gz`
//! and `.zst` decompression).
//!
//! # Examples
//!
//! Default behavior (synthetic session, TCP transport):
//! ```bash
//! cargo run -p itch-server
//! ```
//!
//! With a custom bind address and the SoupBinTCP transport:
//! ```bash
//! cargo run -p itch-server -- --bind 0.0.0.0:9100 --transport soup
//! ```
//!
//! Replaying a compressed `.itch.gz` capture over MoldUDP64:
//! ```bash
//! cargo run -p itch-server -- --bind 233.252.0.1:5000 --transport mold \
//!     --source replay-glimpse --source-path sample.itch.gz
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::env;
use std::io::Read;
use std::net::SocketAddr;
use std::pin::Pin;
use std::process::ExitCode;
use std::task::{Context, Poll};

use clap::{Parser, ValueEnum};
use futures::Stream;
use itch_mold::{MoldPublisher, PublisherConfig, session_from_str};
use itch_protocol::Message;
use itch_replay::{CaptureFormat, MessageIterator, open_file};
use itch_source::{
    IteratorSource, MessageSource, RingBufferSeqStore, SourceError, StaticPolicy, canonical_session,
};
use tracing::{error, info};
use tracing_subscriber::{EnvFilter, fmt};

const DEFAULT_BIND: &str = "127.0.0.1:9100";
const DEFAULT_CACHE_SIZE: usize = 65_536;
const DEFAULT_MOLD_SESSION: &str = "ITCH000001";

/// Transport kind selected on the CLI.
///
/// Dispatch is at runtime per ADR-0005 / ADR-0008 — no compile-time
/// `#[cfg(feature = "...")]` switching across transports.
#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum Transport {
    /// Length-prefixed framing over TCP (the default).
    Tcp,
    /// SoupBinTCP 3.00 (production unicast, `itch-soup`).
    Soup,
    /// MoldUDP64 V1.00 (production multicast, `itch-mold`).
    Mold,
}

/// Source kind selected on the CLI.
#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum SourceKind {
    /// Wrap the canonical synthetic session via `IteratorSource`.
    Iterator,
    /// `.itch` Glimpse-format file replay (supports `.gz` / `.zst`).
    ReplayGlimpse,
    /// Raw `.itch` capture file replay (supports `.gz` / `.zst`).
    ReplayRaw,
}

/// Adapter that exposes an `itch-replay` [`MessageIterator`] as an
/// `itch-source` [`MessageSource`].
struct ReplayMessageSource {
    iter: MessageIterator<Box<dyn Read + Send>>,
}

impl Stream for ReplayMessageSource {
    type Item = Result<Message, SourceError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.iter.next() {
            Some(Ok(msg)) => Poll::Ready(Some(Ok(msg))),
            Some(Err(err)) => Poll::Ready(Some(Err(SourceError::Backend(Box::new(err))))),
            None => Poll::Ready(None),
        }
    }
}

/// ITCH 5.0 publisher CLI arguments.
#[derive(Parser)]
#[command(about = "ITCH 5.0 publisher (thin glue over itch-source + a switchable transport)")]
struct Args {
    /// Bind address (or multicast destination for `--transport mold`).
    /// Defaults to `127.0.0.1:9100` (also honored via `ITCH_BIND`).
    #[arg(long)]
    bind: Option<String>,

    /// Transport. Default `tcp`. Selects the wire protocol used to
    /// serve clients; runtime dispatch (no `#[cfg(feature)]`).
    #[arg(long, value_enum, default_value_t = Transport::Tcp)]
    transport: Transport,

    /// Message source kind. Default `iterator` (canonical session).
    #[arg(long, value_enum, default_value_t = SourceKind::Iterator)]
    source: SourceKind,

    /// Path to the source file (required for `replay-glimpse` /
    /// `replay-raw`; `.gz` and `.zst` are decompressed automatically).
    #[arg(long)]
    source_path: Option<String>,

    /// `RingBufferSeqStore` capacity (frames retained for
    /// retransmission). Default 65 536.
    #[arg(long, default_value_t = DEFAULT_CACHE_SIZE)]
    cache_size: usize,

    /// MoldUDP64 10-byte session identifier (`--transport mold` only).
    #[arg(long, default_value = DEFAULT_MOLD_SESSION)]
    mold_session: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            error!(?err, "server exited with error");
            ExitCode::from(1)
        }
    }
}

fn build_source(args: &Args) -> std::io::Result<Box<dyn MessageSource>> {
    match args.source {
        SourceKind::Iterator => Ok(Box::new(IteratorSource::from(canonical_session()))),
        SourceKind::ReplayGlimpse | SourceKind::ReplayRaw => {
            let path = args.source_path.as_deref().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "--source-path is required when using replay-glimpse or replay-raw",
                )
            })?;
            let format = match args.source {
                SourceKind::ReplayGlimpse => CaptureFormat::Glimpse,
                SourceKind::ReplayRaw => CaptureFormat::RawBodies,
                SourceKind::Iterator => unreachable!(),
            };
            let iter = open_file(path, format)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            Ok(Box::new(ReplayMessageSource { iter }))
        }
    }
}

async fn run(args: Args) -> std::io::Result<()> {
    let bind_addr = args
        .bind
        .clone()
        .or_else(|| env::var("ITCH_BIND").ok())
        .unwrap_or_else(|| DEFAULT_BIND.to_string());

    let addr: SocketAddr = bind_addr.parse().map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid address: {e}"),
        )
    })?;

    let source = build_source(&args)?;
    let store = RingBufferSeqStore::with_capacity(args.cache_size);
    let policy = StaticPolicy::empty();

    info!(
        addr = %bind_addr,
        transport = ?args.transport,
        source = ?args.source,
        cache_size = args.cache_size,
        "binding server"
    );

    // Runtime transport dispatch — never cross-transport edges,
    // each branch consumes exactly one transport crate (ADR-0008).
    match args.transport {
        Transport::Tcp => {
            itch_tcp::Server::bind(addr, source, store, policy)
                .await?
                .serve()
                .await
        }
        Transport::Soup => {
            itch_soup::SoupServer::bind(addr, source, store, policy)
                .await?
                .serve()
                .await
        }
        Transport::Mold => {
            let session = session_from_str(&args.mold_session).map_err(|e| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
            })?;
            let cfg = PublisherConfig::new(addr, session);
            let publisher = MoldPublisher::bind(cfg)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            let handle = publisher.serve(source);
            handle
                .await
                .map_err(|e| std::io::Error::other(format!("mold publisher task failed: {e}")))?
                .map_err(|e| std::io::Error::other(e.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn default_transport_is_tcp() {
        let args = Args::try_parse_from(["itch-server"]).expect("parse");
        assert_eq!(args.transport, Transport::Tcp);
    }

    #[test]
    fn transport_flag_parses_each_variant() {
        for (flag, expected) in [
            ("tcp", Transport::Tcp),
            ("soup", Transport::Soup),
            ("mold", Transport::Mold),
        ] {
            let args = Args::try_parse_from(["itch-server", "--transport", flag]).expect("parse");
            assert_eq!(args.transport, expected, "flag {flag} did not parse");
        }
    }

    #[test]
    fn transport_flag_rejects_unknown_value() {
        let err = Args::try_parse_from(["itch-server", "--transport", "rdma"]);
        assert!(err.is_err(), "expected parse error for unknown transport");
    }

    #[test]
    fn replay_source_without_path_returns_invalid_input() {
        let args = Args {
            bind: Some("127.0.0.1:0".to_string()),
            transport: Transport::Tcp,
            source: SourceKind::ReplayGlimpse,
            source_path: None,
            cache_size: 1024,
            mold_session: DEFAULT_MOLD_SESSION.to_string(),
        };
        let err = build_source(&args).err().expect("missing path should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}
