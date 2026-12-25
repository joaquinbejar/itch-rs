#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]

use itch_protocol::messages::{
    AddOrder, AddOrderWithMpid, BrokenTrade, CrossTrade, IpoQuotingPeriodUpdate,
    MarketParticipantPosition, MwcbDeclineLevel, MwcbStatus, Noii, OrderCancel, OrderDelete,
    OrderExecuted, OrderExecutedWithPrice, OrderReplace, RegShoRestriction, RetailPriceImprovement,
    StockDirectory, StockTradingAction, SystemEvent, TradeNonCross,
};
use itch_protocol::{Message, ProtocolError};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use thiserror::Error;

/// Maximum wire frame length accepted by the replay decoder (1 KiB).
pub const MAX_MESSAGE_LEN: usize = 1024;

/// Total wire length (tag + body) for an ITCH 5.0 message tag, or
/// `None` if the tag is not one of the 20 known kinds.
#[inline]
#[must_use]
fn message_total_len(tag: u8) -> Option<usize> {
    let body = match tag {
        b'S' => SystemEvent::BODY_LEN,
        b'R' => StockDirectory::BODY_LEN,
        b'H' => StockTradingAction::BODY_LEN,
        b'Y' => RegShoRestriction::BODY_LEN,
        b'L' => MarketParticipantPosition::BODY_LEN,
        b'V' => MwcbDeclineLevel::BODY_LEN,
        b'W' => MwcbStatus::BODY_LEN,
        b'K' => IpoQuotingPeriodUpdate::BODY_LEN,
        b'A' => AddOrder::BODY_LEN,
        b'F' => AddOrderWithMpid::BODY_LEN,
        b'E' => OrderExecuted::BODY_LEN,
        b'C' => OrderExecutedWithPrice::BODY_LEN,
        b'X' => OrderCancel::BODY_LEN,
        b'D' => OrderDelete::BODY_LEN,
        b'U' => OrderReplace::BODY_LEN,
        b'P' => TradeNonCross::BODY_LEN,
        b'Q' => CrossTrade::BODY_LEN,
        b'B' => BrokenTrade::BODY_LEN,
        b'I' => Noii::BODY_LEN,
        b'N' => RetailPriceImprovement::BODY_LEN,
        _ => return None,
    };
    Some(1 + body)
}

/// Captured message format.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CaptureFormat {
    /// Glimpse archive format: each message preceded by u16 BE length (= 1 + body len).
    Glimpse,
    /// Raw concatenated message bodies (no length prefix).
    RawBodies,
}

/// Compression wrapper detected or requested for a capture file.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CompressionKind {
    /// Uncompressed raw bytes.
    None,
    /// Gzip-compressed stream (`.gz` / `.gzip`).
    Gzip,
    /// Zstandard-compressed stream (`.zst` / `.zstd`).
    Zstd,
}

impl CompressionKind {
    /// Infer compression format from a file path's extension
    /// (case-insensitive).
    #[must_use]
    pub fn from_path(path: &Path) -> Self {
        match path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("gz" | "gzip") => Self::Gzip,
            Some("zst" | "zstd") => Self::Zstd,
            _ => Self::None,
        }
    }
}

/// Replay errors.
#[derive(Debug, Error, Clone)]
#[non_exhaustive]
pub enum ReplayError {
    /// Underlying I/O failure.
    #[error("I/O error: {0}")]
    Io(String),
    /// ITCH 5.0 wire-codec decode or encode error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    /// Unexpected EOF mid-frame.
    #[error("truncated at offset {offset}: {msg}")]
    Truncated {
        /// Byte offset in the decompressed stream where truncation occurred.
        offset: u64,
        /// Human-readable description.
        msg: String,
    },
    /// Announced frame length exceeded [`MAX_MESSAGE_LEN`].
    #[error("frame too large at offset {offset}: got {got}, max {max}")]
    FrameTooLarge {
        /// Byte offset in the decompressed stream.
        offset: u64,
        /// Announced frame length in bytes.
        got: usize,
        /// Maximum allowed frame length in bytes.
        max: usize,
    },
    /// Compression format requested at runtime is not compiled in.
    #[error("compression format {kind:?} requires the corresponding cargo feature")]
    UnsupportedCompression {
        /// Compression kind that was not enabled.
        kind: CompressionKind,
    },
}

impl From<std::io::Error> for ReplayError {
    fn from(e: std::io::Error) -> Self {
        ReplayError::Io(e.to_string())
    }
}

/// Iterator over ITCH messages from a reader in the given format.
///
/// Reuses an internal buffer across messages so steady-state
/// iteration performs zero heap allocations per message.
pub struct MessageIterator<R: Read> {
    reader: R,
    format: CaptureFormat,
    offset: u64,
    buf: Vec<u8>,
}

impl<R: Read> MessageIterator<R> {
    /// Create a new iterator over messages in the given format.
    #[must_use]
    pub fn new(reader: R, format: CaptureFormat) -> Self {
        Self {
            reader,
            format,
            offset: 0,
            buf: vec![0u8; MAX_MESSAGE_LEN],
        }
    }

    /// Current byte offset consumed from the underlying reader.
    #[inline]
    #[must_use]
    pub const fn offset(&self) -> u64 {
        self.offset
    }

    /// Read exactly `n` bytes into `self.buf[start..start + n]`.
    ///
    /// Returns `Ok(true)` on success, `Ok(false)` if EOF arrives
    /// before any byte is read (clean end-of-stream), or
    /// `Err(Truncated)` if EOF arrives after a partial read.
    fn read_exact_at(&mut self, start: usize, n: usize) -> Result<bool, ReplayError> {
        let end = start + n;
        if self.buf.len() < end {
            self.buf.resize(end, 0);
        }
        let mut read_total = 0;
        while read_total < n {
            let nread = self
                .reader
                .read(&mut self.buf[start + read_total..end])
                .map_err(|e| ReplayError::Io(e.to_string()))?;
            if nread == 0 {
                if read_total == 0 {
                    return Ok(false);
                }
                let off = self.offset + read_total as u64;
                self.offset = off;
                return Err(ReplayError::Truncated {
                    offset: off,
                    msg: format!("expected {} bytes, got EOF", n - read_total),
                });
            }
            read_total += nread;
        }
        self.offset += n as u64;
        Ok(true)
    }
}

impl<R: Read> Iterator for MessageIterator<R> {
    type Item = Result<Message, ReplayError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.format {
            CaptureFormat::Glimpse => self.next_glimpse(),
            CaptureFormat::RawBodies => self.next_raw_bodies(),
        }
    }
}

impl<R: Read> MessageIterator<R> {
    fn next_glimpse(&mut self) -> Option<Result<Message, ReplayError>> {
        // Read u16 BE length prefix. EOF here = clean end-of-stream.
        match self.read_exact_at(0, 2) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(e) => return Some(Err(e)),
        }
        let len = u16::from_be_bytes([self.buf[0], self.buf[1]]) as usize;
        if len == 0 {
            return None; // Spec-compliant end-of-stream marker.
        }

        if len > MAX_MESSAGE_LEN {
            return Some(Err(ReplayError::FrameTooLarge {
                offset: self.offset,
                got: len,
                max: MAX_MESSAGE_LEN,
            }));
        }

        // EOF here is `Truncated`, not `None` — we've already
        // committed to reading `len` bytes after the prefix.
        match self.read_exact_at(0, len) {
            Ok(true) => {}
            Ok(false) => {
                return Some(Err(ReplayError::Truncated {
                    offset: self.offset,
                    msg: format!("expected {len} bytes after length prefix, got EOF"),
                }));
            }
            Err(e) => return Some(Err(e)),
        }

        match Message::decode(&self.buf[..len]) {
            Ok(msg) => Some(Ok(msg)),
            Err(e) => Some(Err(ReplayError::Protocol(e))),
        }
    }

    fn next_raw_bodies(&mut self) -> Option<Result<Message, ReplayError>> {
        // ITCH 5.0 messages all have fixed tag-determined wire
        // lengths. Read the 1-byte tag into buf[0], then read the
        // body directly into buf[1..total] — zero per-message alloc.
        match self.read_exact_at(0, 1) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(e) => return Some(Err(e)),
        }
        let tag = self.buf[0];

        let total = match message_total_len(tag) {
            Some(n) => n,
            None => {
                return Some(Err(ReplayError::Protocol(
                    ProtocolError::UnknownMessageType(tag),
                )));
            }
        };

        if total > MAX_MESSAGE_LEN {
            return Some(Err(ReplayError::FrameTooLarge {
                offset: self.offset,
                got: total,
                max: MAX_MESSAGE_LEN,
            }));
        }

        let remaining = total - 1;
        match self.read_exact_at(1, remaining) {
            Ok(true) => {}
            Ok(false) => {
                return Some(Err(ReplayError::Truncated {
                    offset: self.offset,
                    msg: format!("expected {remaining} body bytes after tag 0x{tag:02X}, got EOF"),
                }));
            }
            Err(e) => return Some(Err(e)),
        }

        match Message::decode(&self.buf[..total]) {
            Ok(msg) => Some(Ok(msg)),
            Err(e) => Some(Err(ReplayError::Protocol(e))),
        }
    }
}

/// Create an iterator over ITCH messages in the given format.
#[must_use]
pub fn iter_messages<R: Read>(reader: R, format: CaptureFormat) -> MessageIterator<R> {
    MessageIterator::new(reader, format)
}

/// Open a capture file on disk, automatically decompressing `.gz`
/// and `.zst` files in streaming fashion without writing a
/// temporary decompressed copy to disk.
///
/// # Errors
///
/// Returns [`ReplayError::Io`] if the file cannot be opened or the
/// decompressor fails to initialise, or
/// [`ReplayError::UnsupportedCompression`] if the required cargo
/// feature (`gzip` / `zstd`) is disabled.
pub fn open_file(
    path: impl AsRef<Path>,
    format: CaptureFormat,
) -> Result<MessageIterator<Box<dyn Read + Send>>, ReplayError> {
    let path = path.as_ref();
    let kind = CompressionKind::from_path(path);
    let file = File::open(path)?;
    let buffered = BufReader::with_capacity(64 * 1024, file);
    let reader: Box<dyn Read + Send> = match kind {
        CompressionKind::None => Box::new(buffered),
        CompressionKind::Gzip => {
            #[cfg(feature = "gzip")]
            {
                Box::new(flate2::read::MultiGzDecoder::new(buffered))
            }
            #[cfg(not(feature = "gzip"))]
            {
                return Err(ReplayError::UnsupportedCompression { kind });
            }
        }
        CompressionKind::Zstd => {
            #[cfg(feature = "zstd")]
            {
                Box::new(zstd::stream::read::Decoder::new(buffered)?)
            }
            #[cfg(not(feature = "zstd"))]
            {
                return Err(ReplayError::UnsupportedCompression { kind });
            }
        }
    };
    Ok(MessageIterator::new(reader, format))
}

/// Streaming writer for ITCH 5.0 capture files in either
/// [`CaptureFormat::Glimpse`] or [`CaptureFormat::RawBodies`].
pub struct MessageWriter<W: Write> {
    writer: W,
    format: CaptureFormat,
    buf: [u8; 128],
    written_messages: u64,
}

impl<W: Write> MessageWriter<W> {
    /// Wrap a writer in a [`MessageWriter`].
    #[must_use]
    pub const fn new(writer: W, format: CaptureFormat) -> Self {
        Self {
            writer,
            format,
            buf: [0u8; 128],
            written_messages: 0,
        }
    }

    /// Encode and write one message, returning the total bytes written
    /// (including the 2-byte length prefix in Glimpse mode).
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Protocol`] on encode failure or
    /// [`ReplayError::Io`] on write failure.
    pub fn write_message(&mut self, msg: &Message) -> Result<usize, ReplayError> {
        let n = msg.encode(&mut self.buf)?;
        match self.format {
            CaptureFormat::Glimpse => {
                let len = u16::try_from(n).map_err(|_| ReplayError::FrameTooLarge {
                    offset: 0,
                    got: n,
                    max: usize::from(u16::MAX),
                })?;
                self.writer.write_all(&len.to_be_bytes())?;
                self.writer.write_all(&self.buf[..n])?;
                self.written_messages += 1;
                Ok(2 + n)
            }
            CaptureFormat::RawBodies => {
                self.writer.write_all(&self.buf[..n])?;
                self.written_messages += 1;
                Ok(n)
            }
        }
    }

    /// Number of messages successfully written so far.
    #[inline]
    #[must_use]
    pub const fn written_messages(&self) -> u64 {
        self.written_messages
    }

    /// Flush the underlying writer.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Io`] if flushing fails.
    pub fn flush(&mut self) -> Result<(), ReplayError> {
        self.writer.flush()?;
        Ok(())
    }

    /// Consume the writer and return the inner `W`.
    #[must_use]
    pub fn into_inner(self) -> W {
        self.writer
    }
}

/// Create a buffered capture file on disk for writing ITCH messages.
///
/// # Errors
///
/// Returns [`ReplayError::Io`] if the file cannot be created.
pub fn create_file(
    path: impl AsRef<Path>,
    format: CaptureFormat,
) -> Result<MessageWriter<BufWriter<File>>, ReplayError> {
    let file = File::create(path)?;
    Ok(MessageWriter::new(
        BufWriter::with_capacity(64 * 1024, file),
        format,
    ))
}

#[cfg(feature = "tokio")]
/// Optional Tokio async helpers for capture replay.
pub mod tokio_support {
    use super::*;
    use futures::stream::{self, Stream};
    use tokio::io::AsyncRead;

    /// Async stream over ITCH messages from an async reader.
    ///
    /// v0.4 ships a placeholder that yields an empty stream. The
    /// full async port lands alongside the v0.5 `itch-replay` API
    /// once the synchronous path has stabilised.
    pub fn stream_messages<R: AsyncRead + Unpin>(
        _reader: R,
        _format: CaptureFormat,
    ) -> impl Stream<Item = Result<Message, ReplayError>> {
        stream::iter(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use itch_protocol::enums::{Authenticity, FinancialStatus, MarketCategory, YesNo};
    use itch_protocol::primitives::{Shares, Stock, StockLocate, Timestamp, TrackingNumber};
    use itch_protocol::{Header, Message, StockDirectory};
    use std::io::Cursor;

    fn sample_dir_msg(ts: u64) -> Message {
        Message::StockDirectory(StockDirectory {
            header: Header {
                stock_locate: StockLocate::from_u16(1),
                tracking_number: TrackingNumber::from_u16(1),
                timestamp: Timestamp::from_u64(ts),
            },
            stock: Stock::new("AAPL"),
            market_category: MarketCategory::NasdaqGlobalSelect,
            financial_status: FinancialStatus::Normal,
            round_lot_size: Shares::from_u32(100),
            round_lots_only: YesNo::No,
            issue_classification: b'D',
            issue_subtype: *b"Z ",
            authenticity: Authenticity::Live,
            ..Default::default()
        })
    }

    #[test]
    fn test_glimpse_format_round_trip() {
        let msgs = vec![sample_dir_msg(1000), sample_dir_msg(2000)];
        let mut data = Vec::new();
        let mut writer = MessageWriter::new(&mut data, CaptureFormat::Glimpse);
        for msg in &msgs {
            writer.write_message(msg).expect("write glimpse");
        }
        assert_eq!(writer.written_messages(), 2);

        let iter = MessageIterator::new(Cursor::new(data), CaptureFormat::Glimpse);
        let decoded: Vec<_> = iter.collect::<Result<Vec<_>, _>>().expect("decode");
        assert_eq!(decoded, msgs);
    }

    #[test]
    fn test_raw_bodies_format_round_trip() {
        let msgs = vec![sample_dir_msg(1000), sample_dir_msg(2000)];
        let mut data = Vec::new();
        let mut writer = MessageWriter::new(&mut data, CaptureFormat::RawBodies);
        for msg in &msgs {
            writer.write_message(msg).expect("write raw");
        }

        let iter = MessageIterator::new(Cursor::new(data), CaptureFormat::RawBodies);
        let decoded: Vec<_> = iter.collect::<Result<Vec<_>, _>>().expect("decode");
        assert_eq!(decoded, msgs);
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_open_file_gzip_streaming_roundtrip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sample.itch.gz");
        let msgs = vec![sample_dir_msg(1000), sample_dir_msg(2000)];

        {
            let file = File::create(&path).expect("create gz");
            let gz = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
            let mut writer = MessageWriter::new(gz, CaptureFormat::Glimpse);
            for msg in &msgs {
                writer.write_message(msg).expect("write");
            }
            writer.into_inner().finish().expect("finish gz");
        }

        let decoded: Vec<_> = open_file(&path, CaptureFormat::Glimpse)
            .expect("open gz")
            .collect::<Result<Vec<_>, _>>()
            .expect("decode gz");
        assert_eq!(decoded, msgs);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_open_file_zstd_streaming_roundtrip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sample.itch.zst");
        let msgs = vec![sample_dir_msg(1000), sample_dir_msg(2000)];

        {
            let file = File::create(&path).expect("create zst");
            let mut zst = zstd::stream::write::Encoder::new(file, 1).expect("zst encoder");
            {
                let mut writer = MessageWriter::new(&mut zst, CaptureFormat::Glimpse);
                for msg in &msgs {
                    writer.write_message(msg).expect("write");
                }
            }
            zst.finish().expect("finish zst");
        }

        let decoded: Vec<_> = open_file(&path, CaptureFormat::Glimpse)
            .expect("open zst")
            .collect::<Result<Vec<_>, _>>()
            .expect("decode zst");
        assert_eq!(decoded, msgs);
    }

    #[test]
    fn test_truncated_glimpse() {
        let data = vec![0x00, 0x10];
        let mut iter = MessageIterator::new(Cursor::new(data), CaptureFormat::Glimpse);

        match iter.next() {
            Some(Err(ReplayError::Truncated { offset, .. })) => {
                assert_eq!(offset, 2);
            }
            other => panic!("expected Truncated error, got {other:?}"),
        }
    }

    #[test]
    fn test_frame_too_large() {
        let data = vec![0xFF, 0xFF];
        let mut iter = MessageIterator::new(Cursor::new(data), CaptureFormat::Glimpse);

        match iter.next() {
            Some(Err(ReplayError::FrameTooLarge { got, max, .. })) => {
                assert_eq!(got, 65535);
                assert_eq!(max, MAX_MESSAGE_LEN);
            }
            other => panic!("expected FrameTooLarge error, got {other:?}"),
        }
    }
}
