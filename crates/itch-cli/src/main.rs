//! Unified power-user CLI and live `ratatui` TUI for NASDAQ
//! TotalView-ITCH 5.0 captures and streams.
//!
//! Subcommands:
//! - `itch sim` — generate a realistic multi-symbol `.itch` capture
//! - `itch inspect` — fast capture statistics, message distribution, top symbols
//! - `itch filter` — slice captures by symbol and/or message type
//! - `itch convert` — export captures to JSONL, CSV, or Zstd Parquet
//! - `itch book` — reconstruct L2 depth + microstructure metrics + VWAP/TWAP
//! - `itch tui` — live interactive `ratatui` order-book terminal

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod tui;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand, ValueEnum};
use itch_arrow::{ArrowExportError, DEFAULT_BATCH_SIZE, ParquetExporter};
use itch_book::{
    BookManager, BookMetrics, OhlcvAccumulator, VwapAccumulator, depth_shares, imbalance_depth,
};
use itch_protocol::{Message, Side, Stock, StockLocate};
use itch_replay::{CaptureFormat, ReplayError, create_file, open_file};
use itch_sim::{MarketSimulator, SimConfig};
use thiserror::Error;

use crate::tui::{TuiSource, run_tui};

/// Typed error surface for the `itch` CLI.
#[derive(Debug, Error)]
pub enum CliError {
    /// Filesystem or stdout I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    /// Capture read/write error.
    #[error("replay error: {0}")]
    Replay(#[from] ReplayError),
    /// Arrow / Parquet export error.
    #[error("arrow export error: {0}")]
    Arrow(#[from] ArrowExportError),
    /// JSON serialization error.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    /// Invalid CLI arguments.
    #[error("invalid argument: {0}")]
    InvalidArg(String),
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum WireFormat {
    /// 2-byte big-endian length-prefixed Glimpse capture (NASDAQ standard).
    Glimpse,
    /// Raw concatenated ITCH message bodies without length prefix.
    Raw,
}

impl From<WireFormat> for CaptureFormat {
    fn from(value: WireFormat) -> Self {
        match value {
            WireFormat::Glimpse => Self::Glimpse,
            WireFormat::Raw => Self::RawBodies,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ExportFormat {
    /// Newline-delimited JSON (one ITCH message per line).
    Jsonl,
    /// Flat CSV with key order/trade columns.
    Csv,
    /// Zstd-compressed Apache Parquet (Polars / DuckDB ready).
    Parquet,
}

#[derive(Parser)]
#[command(
    name = "itch",
    about = "All-in-one CLI & live TUI for NASDAQ TotalView-ITCH 5.0",
    version
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Generate a realistic multi-symbol simulated ITCH 5.0 capture file.
    Sim {
        /// Output capture file path (e.g. `sample.itch`).
        #[arg(long, short)]
        out: PathBuf,
        /// Total number of ITCH messages to generate.
        #[arg(long, short = 'n', default_value_t = 50_000)]
        count: u64,
        /// Deterministic PRNG seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Wire capture framing format.
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
    },

    /// Inspect a capture file (.itch, .itch.gz, .itch.zst): stats,
    /// message distribution, time range, and top symbols.
    Inspect {
        /// Input capture file path.
        input: PathBuf,
        /// Wire capture framing format.
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
        /// Number of top symbols to display.
        #[arg(long, default_value_t = 10)]
        top: usize,
    },

    /// Filter a capture file by ticker symbol(s) and/or ITCH message tag(s).
    Filter {
        /// Input capture file path (.itch, .itch.gz, .itch.zst).
        input: PathBuf,
        /// Output capture file path.
        #[arg(long, short)]
        out: PathBuf,
        /// Comma-separated ticker symbols to keep (e.g. `AAPL,NVDA`).
        #[arg(long, value_delimiter = ',')]
        symbols: Vec<String>,
        /// Comma-separated 1-char ITCH message tags to keep (e.g. `A,E,P`).
        #[arg(long, value_delimiter = ',')]
        types: Vec<char>,
        /// Input/output wire capture framing format.
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
    },

    /// Convert a capture file to JSONL, CSV, or Zstd-compressed Parquet.
    Convert {
        /// Input capture file path (.itch, .itch.gz, .itch.zst).
        input: PathBuf,
        /// Target export format.
        #[arg(long, value_enum)]
        to: ExportFormat,
        /// Output file path.
        #[arg(long, short)]
        out: PathBuf,
        /// Input wire capture framing format.
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
    },

    /// Reconstruct L2 order books + microstructure metrics (spread,
    /// mid, microprice, OBI, VWAP, TWAP, OHLCV) from a capture file.
    Book {
        /// Input capture file path (.itch, .itch.gz, .itch.zst).
        input: PathBuf,
        /// Optional ticker symbol to display (defaults to all symbols).
        #[arg(long, short)]
        symbol: Option<String>,
        /// Number of price levels per side to print.
        #[arg(long, default_value_t = 5)]
        depth: usize,
        /// Input wire capture framing format.
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
    },

    /// Launch the interactive live ratatui order-book terminal.
    Tui {
        /// Replay a capture file (.itch, .itch.gz, .itch.zst) in the TUI.
        #[arg(long)]
        file: Option<PathBuf>,
        /// Connect to a live `itch-tcp` server (`host:port`).
        #[arg(long)]
        tcp: Option<String>,
        /// Use the built-in multi-symbol market simulator (default if
        /// neither `--file` nor `--tcp` is given).
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Target message rate in messages/second for sim or file replay.
        #[arg(long, default_value_t = 200)]
        rate: u64,
        /// L2 price levels per side.
        #[arg(long, default_value_t = 12)]
        depth: usize,
        /// Capture file wire framing format (`--file` only).
        #[arg(long, value_enum, default_value_t = WireFormat::Glimpse)]
        format: WireFormat,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "error: {err}");
            ExitCode::from(1)
        }
    }
}

async fn dispatch(cli: Cli) -> Result<(), CliError> {
    match cli.command {
        Command::Sim {
            out,
            count,
            seed,
            format,
        } => cmd_sim(&out, count, seed, format.into()),
        Command::Inspect { input, format, top } => cmd_inspect(&input, format.into(), top),
        Command::Filter {
            input,
            out,
            symbols,
            types,
            format,
        } => cmd_filter(&input, &out, &symbols, &types, format.into()),
        Command::Convert {
            input,
            to,
            out,
            format,
        } => cmd_convert(&input, to, &out, format.into()),
        Command::Book {
            input,
            symbol,
            depth,
            format,
        } => cmd_book(&input, symbol.as_deref(), depth, format.into()),
        Command::Tui {
            file,
            tcp,
            seed,
            rate,
            depth,
            format,
        } => {
            let src = if let Some(path) = file {
                TuiSource::File {
                    path,
                    format: format.into(),
                    rate_msg_per_sec: rate,
                }
            } else if let Some(addr) = tcp {
                TuiSource::Tcp { addr }
            } else {
                TuiSource::Sim {
                    seed,
                    rate_msg_per_sec: rate,
                }
            };
            run_tui(src, depth).await
        }
    }
}

fn cmd_sim(out: &PathBuf, count: u64, seed: u64, format: CaptureFormat) -> Result<(), CliError> {
    let t0 = Instant::now();
    let mut writer = create_file(out, format)?;
    let sim = MarketSimulator::new(SimConfig::nasdaq_top5(seed, Some(count)));
    let mut bytes_written = 0u64;
    for msg in sim {
        bytes_written = bytes_written.saturating_add(writer.write_message(&msg)? as u64);
    }
    writer.flush()?;
    let elapsed = t0.elapsed();
    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "Generated {} messages ({} bytes) to {} in {:.2?}",
        writer.written_messages(),
        bytes_written,
        out.display(),
        elapsed
    )?;
    Ok(())
}

fn cmd_inspect(input: &PathBuf, format: CaptureFormat, top: usize) -> Result<(), CliError> {
    let t0 = Instant::now();
    let iter = open_file(input, format)?;
    let mut total = 0u64;
    let mut by_tag: BTreeMap<char, u64> = BTreeMap::new();
    let mut locate_counts: HashMap<StockLocate, u64> = HashMap::new();
    let mut locate_names: HashMap<StockLocate, String> = HashMap::new();
    let mut min_ts = u64::MAX;
    let mut max_ts = 0u64;

    for item in iter {
        let msg = item?;
        total += 1;
        *by_tag.entry(char::from(msg.tag())).or_insert(0) += 1;
        let h = msg.header();
        let ts = h.timestamp.as_u64();
        min_ts = min_ts.min(ts);
        max_ts = max_ts.max(ts);
        if h.stock_locate.as_u16() != 0 {
            *locate_counts.entry(h.stock_locate).or_insert(0) += 1;
        }
        if let Message::StockDirectory(d) = msg
            && let Ok(name) = d.stock.as_str()
        {
            locate_names.insert(d.header.stock_locate, name.to_owned());
        }
    }

    let elapsed = t0.elapsed().as_secs_f64().max(1e-9);
    let mps = (total as f64) / elapsed;
    let mut out = io::stdout().lock();
    writeln!(out, "File:       {}", input.display())?;
    writeln!(out, "Messages:   {total}")?;
    writeln!(out, "Throughput: {:.2} M msg/s ({elapsed:.3}s)", mps / 1e6)?;
    if total > 0 {
        writeln!(out, "Time range: {min_ts} ns .. {max_ts} ns")?;
    }
    writeln!(out, "\nMessage distribution:")?;
    let max_tag_count = by_tag.values().copied().max().unwrap_or(1).max(1);
    for (tag, cnt) in &by_tag {
        let pct = (*cnt as f64) * 100.0 / (total.max(1) as f64);
        let bar_len = ((*cnt * 24) / max_tag_count) as usize;
        let bar = "#".repeat(bar_len);
        writeln!(out, "  [{tag}] {cnt:>10} ({pct:>5.1}%) {bar}")?;
    }

    if !locate_counts.is_empty() && top > 0 {
        let mut ranked: Vec<(StockLocate, u64)> = locate_counts.into_iter().collect();
        ranked.sort_by_key(|a| std::cmp::Reverse(a.1));
        writeln!(out, "\nTop symbols:")?;
        for (loc, cnt) in ranked.into_iter().take(top) {
            let name = locate_names.get(&loc).map_or("?", String::as_str);
            writeln!(
                out,
                "  {name:<8} (locate={:>5}): {cnt:>10} msgs",
                loc.as_u16()
            )?;
        }
    }
    Ok(())
}

fn cmd_filter(
    input: &PathBuf,
    out_path: &PathBuf,
    symbols: &[String],
    types: &[char],
    format: CaptureFormat,
) -> Result<(), CliError> {
    let want_symbols: HashSet<Stock> = symbols.iter().map(|s| Stock::new(s)).collect();
    let want_tags: HashSet<u8> = types.iter().map(|c| *c as u8).collect();
    let mut matching_locates: HashSet<StockLocate> = HashSet::new();

    let iter = open_file(input, format)?;
    let mut writer = create_file(out_path, format)?;
    let mut scanned = 0u64;

    for item in iter {
        let msg = item?;
        scanned += 1;

        if let Message::StockDirectory(d) = &msg
            && want_symbols.contains(&d.stock)
        {
            matching_locates.insert(d.header.stock_locate);
        }

        let tag_ok = want_tags.is_empty() || want_tags.contains(&msg.tag());
        let sym_ok = want_symbols.is_empty()
            || matching_locates.contains(&msg.header().stock_locate)
            || message_stock(&msg).is_some_and(|s| want_symbols.contains(&s));

        if tag_ok && sym_ok {
            writer.write_message(&msg)?;
        }
    }
    writer.flush()?;
    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "Filtered {} / {} messages into {}",
        writer.written_messages(),
        scanned,
        out_path.display()
    )?;
    Ok(())
}

fn cmd_convert(
    input: &PathBuf,
    to: ExportFormat,
    out_path: &PathBuf,
    format: CaptureFormat,
) -> Result<(), CliError> {
    let t0 = Instant::now();
    let iter = open_file(input, format)?;
    let mut count = 0u64;

    match to {
        ExportFormat::Jsonl => {
            let mut writer = BufWriter::with_capacity(64 * 1024, File::create(out_path)?);
            for item in iter {
                let msg = item?;
                serde_json::to_writer(&mut writer, &msg)?;
                writer.write_all(b"\n")?;
                count += 1;
            }
            writer.flush()?;
        }
        ExportFormat::Csv => {
            let mut writer = BufWriter::with_capacity(64 * 1024, File::create(out_path)?);
            writeln!(
                writer,
                "msg_type,stock_locate,timestamp_ns,stock,side,order_ref,shares,price"
            )?;
            for item in iter {
                let msg = item?;
                write_csv_row(&mut writer, &msg)?;
                count += 1;
            }
            writer.flush()?;
        }
        ExportFormat::Parquet => {
            let mut exporter = ParquetExporter::create(out_path, DEFAULT_BATCH_SIZE)?;
            for item in iter {
                let msg = item?;
                exporter.push(&msg)?;
            }
            count = exporter.finish()?;
        }
    }

    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "Converted {count} messages to {} ({:?}) in {:.2?}",
        out_path.display(),
        to,
        t0.elapsed()
    )?;
    Ok(())
}

fn cmd_book(
    input: &PathBuf,
    symbol_filter: Option<&str>,
    depth: usize,
    format: CaptureFormat,
) -> Result<(), CliError> {
    let iter = open_file(input, format)?;
    let mut manager = BookManager::new();
    let mut vwap = VwapAccumulator::new();
    let mut ohlcv = OhlcvAccumulator::new();

    for item in iter {
        let msg = item?;
        let _ = manager.apply(&msg);
        vwap.apply(&msg);
        ohlcv.apply(&msg);
    }

    let mut locates: Vec<(StockLocate, String)> = manager
        .directory()
        .iter()
        .map(|(&loc, stock)| {
            let name = stock
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|_| format!("LOC#{}", loc.as_u16()));
            (loc, name)
        })
        .collect();
    locates.sort_by(|a, b| a.1.cmp(&b.1));

    let want = symbol_filter.map(str::to_ascii_uppercase);
    let mut stdout = io::stdout().lock();
    for (loc, name) in locates {
        if let Some(ref w) = want
            && name.to_ascii_uppercase() != *w
        {
            continue;
        }
        let Some(book) = manager.l2(loc) else {
            continue;
        };
        let m = BookMetrics::from_book(book);
        writeln!(stdout, "=== {name} (locate={}) ===", loc.as_u16())?;
        writeln!(
            stdout,
            "  Mid: {:?} | Microprice: {:?} | Spread: {:?} | Top OBI: {:?} | 5-lvl OBI: {:?}",
            m.mid_price().map(|v| format!("{v:.4}")),
            m.microprice().map(|v| format!("{v:.4}")),
            m.spread().map(|v| format!("{v:.4}")),
            m.imbalance_top().map(|v| format!("{:+.2}%", v * 100.0)),
            imbalance_depth(book, 5).map(|v| format!("{:+.2}%", v * 100.0)),
        )?;
        writeln!(
            stdout,
            "  5-lvl Depth: {} bid / {} ask | VWAP: {:?} | TWAP: {:?}",
            depth_shares(book, Side::Buy, 5),
            depth_shares(book, Side::Sell, 5),
            vwap.vwap(loc).map(|v| format!("{v:.4}")),
            vwap.twap(loc).map(|v| format!("{v:.4}")),
        )?;
        if let Some(bar) = ohlcv.bar(loc) {
            writeln!(
                stdout,
                "  OHLCV: O={:.4} H={:.4} L={:.4} C={:.4} V={} trades={}",
                bar.open.as_decimal(),
                bar.high.as_decimal(),
                bar.low.as_decimal(),
                bar.close.as_decimal(),
                bar.volume,
                bar.trade_count
            )?;
        }
        let bids: Vec<_> = book.levels(Side::Buy).take(depth).collect();
        let asks: Vec<_> = book.levels(Side::Sell).take(depth).collect();
        writeln!(
            stdout,
            "  {:>10} {:>10}  |  {:<10} {:<10}",
            "Bid Qty", "Bid Px", "Ask Px", "Ask Qty"
        )?;
        for i in 0..depth.min(bids.len().max(asks.len())) {
            let (bq, bp) = bids
                .get(i)
                .map_or((String::new(), String::new()), |(p, q)| {
                    (q.to_string(), format!("{:.4}", p.as_decimal()))
                });
            let (ap, aq) = asks
                .get(i)
                .map_or((String::new(), String::new()), |(p, q)| {
                    (format!("{:.4}", p.as_decimal()), q.to_string())
                });
            writeln!(stdout, "  {bq:>10} {bp:>10}  |  {ap:<10} {aq:<10}")?;
        }
    }
    Ok(())
}

fn write_csv_row(w: &mut impl Write, msg: &Message) -> Result<(), CliError> {
    let h = msg.header();
    let tag = char::from(msg.tag());
    let loc = h.stock_locate.as_u16();
    let ts = h.timestamp.as_u64();
    let stock = message_stock(msg)
        .and_then(|s| s.as_str().ok().map(str::to_owned))
        .unwrap_or_default();

    let (side, order_ref, shares, price) = match msg {
        Message::AddOrder(m) => (
            side_char(m.side),
            m.order_ref.as_u64().to_string(),
            m.shares.as_u32().to_string(),
            format!("{:.4}", m.price.as_decimal()),
        ),
        Message::AddOrderWithMpid(m) => (
            side_char(m.side),
            m.order_ref.as_u64().to_string(),
            m.shares.as_u32().to_string(),
            format!("{:.4}", m.price.as_decimal()),
        ),
        Message::OrderExecuted(m) => (
            "",
            m.order_ref.as_u64().to_string(),
            m.executed_shares.as_u32().to_string(),
            String::new(),
        ),
        Message::OrderExecutedWithPrice(m) => (
            "",
            m.order_ref.as_u64().to_string(),
            m.executed_shares.as_u32().to_string(),
            format!("{:.4}", m.execution_price.as_decimal()),
        ),
        Message::OrderCancel(m) => (
            "",
            m.order_ref.as_u64().to_string(),
            m.cancelled_shares.as_u32().to_string(),
            String::new(),
        ),
        Message::OrderDelete(m) => (
            "",
            m.order_ref.as_u64().to_string(),
            String::new(),
            String::new(),
        ),
        Message::OrderReplace(m) => (
            "",
            m.new_order_ref.as_u64().to_string(),
            m.shares.as_u32().to_string(),
            format!("{:.4}", m.price.as_decimal()),
        ),
        Message::TradeNonCross(m) => (
            side_char(m.side),
            m.order_ref.as_u64().to_string(),
            m.shares.as_u32().to_string(),
            format!("{:.4}", m.price.as_decimal()),
        ),
        Message::CrossTrade(m) => (
            "",
            String::new(),
            m.shares.to_string(),
            format!("{:.4}", m.cross_price.as_decimal()),
        ),
        Message::SystemEvent(_)
        | Message::StockDirectory(_)
        | Message::StockTradingAction(_)
        | Message::RegShoRestriction(_)
        | Message::MarketParticipantPosition(_)
        | Message::MwcbDeclineLevel(_)
        | Message::MwcbStatus(_)
        | Message::IpoQuotingPeriodUpdate(_)
        | Message::BrokenTrade(_)
        | Message::Noii(_)
        | Message::RetailPriceImprovement(_) => ("", String::new(), String::new(), String::new()),
    };

    writeln!(
        w,
        "{tag},{loc},{ts},{stock},{side},{order_ref},{shares},{price}"
    )?;
    Ok(())
}

#[inline]
fn side_char(side: Side) -> &'static str {
    match side {
        Side::Buy => "B",
        Side::Sell => "S",
    }
}

/// Exhaustive 20-variant extractor for messages carrying a `Stock` symbol.
#[inline]
fn message_stock(msg: &Message) -> Option<Stock> {
    match msg {
        Message::StockDirectory(m) => Some(m.stock),
        Message::StockTradingAction(m) => Some(m.stock),
        Message::RegShoRestriction(m) => Some(m.stock),
        Message::MarketParticipantPosition(m) => Some(m.stock),
        Message::IpoQuotingPeriodUpdate(m) => Some(m.stock),
        Message::AddOrder(m) => Some(m.stock),
        Message::AddOrderWithMpid(m) => Some(m.stock),
        Message::TradeNonCross(m) => Some(m.stock),
        Message::CrossTrade(m) => Some(m.stock),
        Message::Noii(m) => Some(m.stock),
        Message::RetailPriceImprovement(m) => Some(m.stock),
        Message::SystemEvent(_)
        | Message::MwcbDeclineLevel(_)
        | Message::MwcbStatus(_)
        | Message::OrderExecuted(_)
        | Message::OrderExecutedWithPrice(_)
        | Message::OrderCancel(_)
        | Message::OrderDelete(_)
        | Message::OrderReplace(_)
        | Message::BrokenTrade(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_end_to_end_sim_filter_convert_and_book() {
        let dir = tempfile::tempdir().expect("tempdir");
        let raw_cap = dir.path().join("sim.itch");
        let filtered_cap = dir.path().join("aapl.itch");
        let jsonl_out = dir.path().join("sim.jsonl");
        let csv_out = dir.path().join("sim.csv");
        let parquet_out = dir.path().join("sim.parquet");

        cmd_sim(&raw_cap, 500, 42, CaptureFormat::Glimpse).expect("sim");
        cmd_inspect(&raw_cap, CaptureFormat::Glimpse, 5).expect("inspect");
        cmd_filter(
            &raw_cap,
            &filtered_cap,
            &["AAPL".to_string()],
            &['R', 'A', 'E', 'P'],
            CaptureFormat::Glimpse,
        )
        .expect("filter");
        cmd_convert(
            &raw_cap,
            ExportFormat::Jsonl,
            &jsonl_out,
            CaptureFormat::Glimpse,
        )
        .expect("jsonl");
        cmd_convert(
            &raw_cap,
            ExportFormat::Csv,
            &csv_out,
            CaptureFormat::Glimpse,
        )
        .expect("csv");
        cmd_convert(
            &raw_cap,
            ExportFormat::Parquet,
            &parquet_out,
            CaptureFormat::Glimpse,
        )
        .expect("parquet");
        cmd_book(&raw_cap, Some("AAPL"), 5, CaptureFormat::Glimpse).expect("book");

        assert!(filtered_cap.metadata().expect("meta").len() > 0);
        assert!(jsonl_out.metadata().expect("meta").len() > 0);
        assert!(csv_out.metadata().expect("meta").len() > 0);
        assert!(parquet_out.metadata().expect("meta").len() > 0);
    }
}
