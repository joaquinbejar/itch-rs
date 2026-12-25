//! Apache Arrow [`RecordBatch`] and Zstd-compressed Parquet exporter
//! for NASDAQ TotalView-ITCH 5.0 message streams.
//!
//! Converts any stream or iterator of [`itch_protocol::Message`]
//! values into columnar Arrow batches and Parquet files ready for
//! zero-copy analytics in Polars, DuckDB, DataFusion, and PyArrow.
//!
//! # Schema
//!
//! [`itch_schema`] defines a unified 14-column table covering all 20
//! ITCH 5.0 message types:
//!
//! | Column            | Arrow Type | Nullable | Notes                                    |
//! |-------------------|------------|----------|------------------------------------------|
//! | `msg_type`        | `Utf8`     | no       | Single-char ITCH tag (`"A"`, `"E"`, ...) |
//! | `stock_locate`    | `UInt16`   | no       | Daily per-symbol locate index            |
//! | `tracking_number` | `UInt16`   | no       | NASDAQ internal tracking number          |
//! | `timestamp_ns`    | `UInt64`   | no       | Nanoseconds since midnight ET            |
//! | `stock`           | `Utf8`     | yes      | Trimmed ASCII ticker symbol              |
//! | `side`            | `Utf8`     | yes      | `"B"` or `"S"`                           |
//! | `order_ref`       | `UInt64`   | yes      | Resting or original order reference      |
//! | `new_order_ref`   | `UInt64`   | yes      | Replacement order reference (`U`)        |
//! | `shares`          | `UInt64`   | yes      | Order, executed, cancelled, or trade qty |
//! | `price`           | `Float64`  | yes      | Price in USD (`price_raw / 10_000`)      |
//! | `price_raw`       | `UInt32`   | yes      | Exact fixed-point `Price4` ticks         |
//! | `match_number`    | `UInt64`   | yes      | Execution / trade match identifier       |
//! | `mpid`            | `Utf8`     | yes      | Trimmed 4-char MPID attribution          |
//! | `event_code`      | `Utf8`     | yes      | System event / trading state code        |

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::builder::{
    Float64Builder, StringBuilder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use itch_protocol::{AlphaCoded, Message, Mpid, Price4, Side, Stock};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use thiserror::Error;

/// Default number of ITCH messages buffered per Arrow `RecordBatch`.
pub const DEFAULT_BATCH_SIZE: usize = 65_536;

/// Errors returned by [`BatchBuilder`] and [`ParquetExporter`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ArrowExportError {
    /// Underlying filesystem I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Arrow record-batch construction failure.
    #[error("Arrow error: {0}")]
    Arrow(#[from] ArrowError),
    /// Parquet writer failure.
    #[error("Parquet error: {0}")]
    Parquet(#[from] ParquetError),
}

/// Canonical Arrow [`Schema`] for ITCH 5.0 message batches.
#[must_use]
pub fn itch_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("msg_type", DataType::Utf8, false),
        Field::new("stock_locate", DataType::UInt16, false),
        Field::new("tracking_number", DataType::UInt16, false),
        Field::new("timestamp_ns", DataType::UInt64, false),
        Field::new("stock", DataType::Utf8, true),
        Field::new("side", DataType::Utf8, true),
        Field::new("order_ref", DataType::UInt64, true),
        Field::new("new_order_ref", DataType::UInt64, true),
        Field::new("shares", DataType::UInt64, true),
        Field::new("price", DataType::Float64, true),
        Field::new("price_raw", DataType::UInt32, true),
        Field::new("match_number", DataType::UInt64, true),
        Field::new("mpid", DataType::Utf8, true),
        Field::new("event_code", DataType::Utf8, true),
    ]))
}

/// Columnar builder that accumulates [`Message`] values into Arrow
/// [`RecordBatch`]es.
pub struct BatchBuilder {
    schema: Arc<Schema>,
    capacity: usize,
    len: usize,
    msg_type: StringBuilder,
    stock_locate: UInt16Builder,
    tracking_number: UInt16Builder,
    timestamp_ns: UInt64Builder,
    stock: StringBuilder,
    side: StringBuilder,
    order_ref: UInt64Builder,
    new_order_ref: UInt64Builder,
    shares: UInt64Builder,
    price: Float64Builder,
    price_raw: UInt32Builder,
    match_number: UInt64Builder,
    mpid: StringBuilder,
    event_code: StringBuilder,
}

impl BatchBuilder {
    /// Construct a new builder pre-sized for `capacity` rows.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            schema: itch_schema(),
            capacity: cap,
            len: 0,
            msg_type: StringBuilder::with_capacity(cap, cap),
            stock_locate: UInt16Builder::with_capacity(cap),
            tracking_number: UInt16Builder::with_capacity(cap),
            timestamp_ns: UInt64Builder::with_capacity(cap),
            stock: StringBuilder::with_capacity(cap, cap * 8),
            side: StringBuilder::with_capacity(cap, cap),
            order_ref: UInt64Builder::with_capacity(cap),
            new_order_ref: UInt64Builder::with_capacity(cap),
            shares: UInt64Builder::with_capacity(cap),
            price: Float64Builder::with_capacity(cap),
            price_raw: UInt32Builder::with_capacity(cap),
            match_number: UInt64Builder::with_capacity(cap),
            mpid: StringBuilder::with_capacity(cap, cap * 4),
            event_code: StringBuilder::with_capacity(cap, cap),
        }
    }

    /// Number of buffered rows awaiting [`Self::finish`].
    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` when no rows are currently buffered.
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Configured target row capacity per batch.
    #[inline]
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Append one decoded ITCH 5.0 message to the columnar buffers.
    ///
    /// Matches every [`Message`] variant explicitly (no wildcard).
    pub fn push(&mut self, msg: &Message) {
        let h = msg.header();
        let tag_buf = [msg.tag()];
        let tag_str = std::str::from_utf8(&tag_buf).unwrap_or("?");
        self.msg_type.append_value(tag_str);
        self.stock_locate.append_value(h.stock_locate.as_u16());
        self.tracking_number
            .append_value(h.tracking_number.as_u16());
        self.timestamp_ns.append_value(h.timestamp.as_u64());

        let mut stock: Option<Stock> = None;
        let mut side: Option<Side> = None;
        let mut order_ref: Option<u64> = None;
        let mut new_order_ref: Option<u64> = None;
        let mut shares: Option<u64> = None;
        let mut price4: Option<Price4> = None;
        let mut match_num: Option<u64> = None;
        let mut mpid: Option<Mpid> = None;
        let mut event_byte: Option<u8> = None;

        match msg {
            Message::SystemEvent(m) => {
                event_byte = Some(m.event_code.to_byte());
            }
            Message::StockDirectory(m) => {
                stock = Some(m.stock);
                shares = Some(u64::from(m.round_lot_size.as_u32()));
            }
            Message::StockTradingAction(m) => {
                stock = Some(m.stock);
                event_byte = Some(m.trading_state.to_byte());
            }
            Message::RegShoRestriction(m) => {
                stock = Some(m.stock);
                event_byte = Some(m.reg_sho_action.to_byte());
            }
            Message::MarketParticipantPosition(m) => {
                stock = Some(m.stock);
                mpid = Some(m.mpid);
                event_byte = Some(m.market_participant_state.to_byte());
            }
            Message::MwcbDeclineLevel(_) => {}
            Message::MwcbStatus(m) => {
                event_byte = Some(m.breached_level.to_byte());
            }
            Message::IpoQuotingPeriodUpdate(m) => {
                stock = Some(m.stock);
                price4 = Some(m.ipo_price);
                event_byte = Some(m.ipo_quotation_release_qualifier.to_byte());
            }
            Message::AddOrder(m) => {
                stock = Some(m.stock);
                side = Some(m.side);
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.shares.as_u32()));
                price4 = Some(m.price);
            }
            Message::AddOrderWithMpid(m) => {
                stock = Some(m.stock);
                side = Some(m.side);
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.shares.as_u32()));
                price4 = Some(m.price);
                mpid = Some(m.attribution);
            }
            Message::OrderExecuted(m) => {
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.executed_shares.as_u32()));
                match_num = Some(m.match_number.as_u64());
            }
            Message::OrderExecutedWithPrice(m) => {
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.executed_shares.as_u32()));
                price4 = Some(m.execution_price);
                match_num = Some(m.match_number.as_u64());
                event_byte = Some(m.printable.to_byte());
            }
            Message::OrderCancel(m) => {
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.cancelled_shares.as_u32()));
            }
            Message::OrderDelete(m) => {
                order_ref = Some(m.order_ref.as_u64());
            }
            Message::OrderReplace(m) => {
                order_ref = Some(m.original_order_ref.as_u64());
                new_order_ref = Some(m.new_order_ref.as_u64());
                shares = Some(u64::from(m.shares.as_u32()));
                price4 = Some(m.price);
            }
            Message::TradeNonCross(m) => {
                stock = Some(m.stock);
                side = Some(m.side);
                order_ref = Some(m.order_ref.as_u64());
                shares = Some(u64::from(m.shares.as_u32()));
                price4 = Some(m.price);
                match_num = Some(m.match_number.as_u64());
            }
            Message::CrossTrade(m) => {
                stock = Some(m.stock);
                shares = Some(m.shares);
                price4 = Some(m.cross_price);
                match_num = Some(m.match_number.as_u64());
                event_byte = Some(m.cross_type.to_byte());
            }
            Message::BrokenTrade(m) => {
                match_num = Some(m.match_number.as_u64());
            }
            Message::Noii(m) => {
                stock = Some(m.stock);
                shares = Some(m.paired_shares);
                price4 = Some(m.far_price);
                event_byte = Some(m.imbalance_direction.to_byte());
            }
            Message::RetailPriceImprovement(m) => {
                stock = Some(m.stock);
                event_byte = Some(m.interest_flag.to_byte());
            }
        }

        match stock.and_then(|s| s.as_str().ok().map(str::to_owned)) {
            Some(s) => self.stock.append_value(s),
            None => self.stock.append_null(),
        }
        match side {
            Some(Side::Buy) => self.side.append_value("B"),
            Some(Side::Sell) => self.side.append_value("S"),
            None => self.side.append_null(),
        }
        self.order_ref.append_option(order_ref);
        self.new_order_ref.append_option(new_order_ref);
        self.shares.append_option(shares);
        self.price.append_option(price4.map(Price4::as_decimal));
        self.price_raw.append_option(price4.map(Price4::as_u32));
        self.match_number.append_option(match_num);
        match mpid.and_then(|m| m.as_str().ok().map(str::to_owned)) {
            Some(s) => self.mpid.append_value(s),
            None => self.mpid.append_null(),
        }
        match event_byte {
            Some(b) => {
                let buf = [b];
                self.event_code
                    .append_value(std::str::from_utf8(&buf).unwrap_or("?"));
            }
            None => self.event_code.append_null(),
        }

        self.len += 1;
    }

    /// Finalize the currently buffered rows into an Arrow
    /// [`RecordBatch`] and reset the builder for the next batch.
    ///
    /// # Errors
    ///
    /// Returns [`ArrowExportError::Arrow`] if constructing the
    /// `RecordBatch` fails.
    pub fn finish(&mut self) -> Result<RecordBatch, ArrowExportError> {
        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(self.msg_type.finish()),
                Arc::new(self.stock_locate.finish()),
                Arc::new(self.tracking_number.finish()),
                Arc::new(self.timestamp_ns.finish()),
                Arc::new(self.stock.finish()),
                Arc::new(self.side.finish()),
                Arc::new(self.order_ref.finish()),
                Arc::new(self.new_order_ref.finish()),
                Arc::new(self.shares.finish()),
                Arc::new(self.price.finish()),
                Arc::new(self.price_raw.finish()),
                Arc::new(self.match_number.finish()),
                Arc::new(self.mpid.finish()),
                Arc::new(self.event_code.finish()),
            ],
        )?;
        self.len = 0;
        Ok(batch)
    }
}

/// Streaming Zstd-compressed Parquet exporter for ITCH 5.0 messages.
pub struct ParquetExporter {
    writer: ArrowWriter<File>,
    builder: BatchBuilder,
    total_rows: u64,
}

impl ParquetExporter {
    /// Create a new Parquet file at `path`, flushing Arrow batches
    /// every `batch_size` messages.
    ///
    /// # Errors
    ///
    /// Returns [`ArrowExportError::Io`] or
    /// [`ArrowExportError::Parquet`] if the file or writer cannot be
    /// initialized.
    pub fn create(path: impl AsRef<Path>, batch_size: usize) -> Result<Self, ArrowExportError> {
        let file = File::create(path)?;
        let schema = itch_schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let writer = ArrowWriter::try_new(file, schema, Some(props))?;
        Ok(Self {
            writer,
            builder: BatchBuilder::with_capacity(batch_size),
            total_rows: 0,
        })
    }

    /// Push one ITCH message into the exporter, automatically flushing
    /// a Parquet row group when the batch reaches capacity.
    ///
    /// # Errors
    ///
    /// Returns [`ArrowExportError`] if flushing a full batch fails.
    pub fn push(&mut self, msg: &Message) -> Result<(), ArrowExportError> {
        self.builder.push(msg);
        if self.builder.len() >= self.builder.capacity() {
            self.flush_batch()?;
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<(), ArrowExportError> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let batch = self.builder.finish()?;
        let rows = batch.num_rows() as u64;
        self.writer.write(&batch)?;
        self.total_rows = self.total_rows.saturating_add(rows);
        Ok(())
    }

    /// Flush any remaining buffered rows, close the Parquet footer,
    /// and return the total number of rows written.
    ///
    /// # Errors
    ///
    /// Returns [`ArrowExportError`] if the final batch or footer write
    /// fails.
    pub fn finish(mut self) -> Result<u64, ArrowExportError> {
        self.flush_batch()?;
        self.writer.close()?;
        Ok(self.total_rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use itch_sim::{MarketSimulator, SimConfig};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn test_parquet_exporter_roundtrip_1000_simulated_messages() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sim.parquet");

        let sim = MarketSimulator::new(SimConfig::nasdaq_top5(99, Some(1_000)));
        let mut exporter = ParquetExporter::create(&path, 256).expect("create parquet");
        for msg in sim {
            exporter.push(&msg).expect("push");
        }
        let written = exporter.finish().expect("finish");
        assert_eq!(written, 1_000);

        let file = File::open(&path).expect("open parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("reader builder")
            .build()
            .expect("build reader");

        let mut total_read = 0usize;
        for batch_res in reader {
            let batch = batch_res.expect("read batch");
            assert_eq!(batch.num_columns(), 14);
            total_read += batch.num_rows();
        }
        assert_eq!(total_read, 1_000);
    }
}
