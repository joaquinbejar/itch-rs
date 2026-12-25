//! Market-microstructure analytics over [`L2Book`] snapshots and
//! ITCH 5.0 message streams.
//!
//! Provides three zero-dependency, synchronous building blocks:
//!
//! - [`BookMetrics`] — top-of-book and multi-level liquidity metrics
//!   computed directly from an [`L2Book`]: exact integer spread in
//!   [`Price4`] ticks, mid-price, volume-weighted microprice, top-of-
//!   book and N-level Order Book Imbalance (OBI), and cumulative
//!   share / notional depth.
//! - [`VwapAccumulator`] — per-symbol overflow-safe (`u128` notional)
//!   VWAP and time-weighted average price (TWAP) tracker over
//!   printable trades (`P`, `Q`, printable `C`).
//! - [`BarAggregator`] — streaming OHLCV + VWAP bar builder
//!   supporting **time bars**, **volume bars**, and **tick bars**.

use std::collections::HashMap;

use itch_protocol::{Message, Price4, Printable, Side, StockLocate, Timestamp};

use crate::book::L2Book;

// ---------------------------------------------------------------------------
// BookMetrics — top-of-book and multi-level L2 microstructure
// ---------------------------------------------------------------------------

/// Instantaneous top-of-book microstructure snapshot derived from an
/// [`L2Book`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookMetrics {
    /// Best bid `(price, shares)`, if any.
    pub best_bid: Option<(Price4, u64)>,
    /// Best ask `(price, shares)`, if any.
    pub best_ask: Option<(Price4, u64)>,
}

impl BookMetrics {
    /// Compute top-of-book metrics from `book`.
    #[inline]
    #[must_use]
    pub fn from_book(book: &L2Book) -> Self {
        Self {
            best_bid: book.best_bid(),
            best_ask: book.best_ask(),
        }
    }

    /// Returns `true` when both sides are present and
    /// `best_bid >= best_ask` (locked or crossed book).
    #[inline]
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid, self.best_ask), (Some((b, _)), Some((a, _))) if b >= a)
    }

    /// Exact integer bid-ask spread in [`Price4`] ticks
    /// (`1 tick = $0.0001`).
    ///
    /// Returns `None` if either side is empty or the book is crossed
    /// (`best_ask < best_bid`).
    #[inline]
    #[must_use]
    pub fn spread_ticks(&self) -> Option<u32> {
        let (bid, _) = self.best_bid?;
        let (ask, _) = self.best_ask?;
        ask.as_u32().checked_sub(bid.as_u32())
    }

    /// Bid-ask spread in dollars (`f64`).
    ///
    /// Returns `None` if either side is empty or the book is crossed.
    #[inline]
    #[must_use]
    pub fn spread(&self) -> Option<f64> {
        self.spread_ticks()
            .map(|t| f64::from(t) / f64::from(Price4::SCALE))
    }

    /// Mid-price in dollars: `(best_bid + best_ask) / 2`.
    #[inline]
    #[must_use]
    pub fn mid_price(&self) -> Option<f64> {
        let (bid, _) = self.best_bid?;
        let (ask, _) = self.best_ask?;
        Some(0.5 * (bid.as_decimal() + ask.as_decimal()))
    }

    /// Volume-weighted microprice in dollars:
    /// `(bid * ask_shares + ask * bid_shares) / (bid_shares + ask_shares)`.
    ///
    /// Shifts toward the ask when bid liquidity dominates, and toward
    /// the bid when ask liquidity dominates. Returns `None` if either
    /// side is missing or total top-of-book shares is zero.
    #[inline]
    #[must_use]
    pub fn microprice(&self) -> Option<f64> {
        let (bid, bid_sz) = self.best_bid?;
        let (ask, ask_sz) = self.best_ask?;
        let total = bid_sz.checked_add(ask_sz)?;
        if total == 0 {
            return None;
        }
        let num = bid.as_decimal() * (ask_sz as f64) + ask.as_decimal() * (bid_sz as f64);
        Some(num / (total as f64))
    }

    /// Top-of-book Order Book Imbalance (OBI):
    /// `(bid_shares - ask_shares) / (bid_shares + ask_shares)` in
    /// `[-1.0, 1.0]`.
    #[inline]
    #[must_use]
    pub fn imbalance_top(&self) -> Option<f64> {
        let (_, bid_sz) = self.best_bid?;
        let (_, ask_sz) = self.best_ask?;
        imbalance_ratio(bid_sz, ask_sz)
    }
}

/// Multi-level Order Book Imbalance (OBI) across the top `levels`
/// price levels on each side, in `[-1.0, 1.0]`.
///
/// Returns `None` when `levels == 0` or total share volume across
/// the inspected levels is zero.
#[must_use]
pub fn imbalance_depth(book: &L2Book, levels: usize) -> Option<f64> {
    if levels == 0 {
        return None;
    }
    let bid_sz = depth_shares(book, Side::Buy, levels);
    let ask_sz = depth_shares(book, Side::Sell, levels);
    imbalance_ratio(bid_sz, ask_sz)
}

/// Total resting shares across the top `levels` price levels on
/// `side`.
#[must_use]
pub fn depth_shares(book: &L2Book, side: Side, levels: usize) -> u64 {
    book.levels(side)
        .take(levels)
        .fold(0u64, |acc, (_, sz)| acc.saturating_add(sz))
}

/// Total resting notional value (in dollars) across the top `levels`
/// price levels on `side`.
#[must_use]
pub fn depth_notional(book: &L2Book, side: Side, levels: usize) -> f64 {
    book.levels(side)
        .take(levels)
        .fold(0.0f64, |acc, (p, sz)| acc + p.as_decimal() * (sz as f64))
}

/// Depth-weighted mid-price across the top `levels` price levels on
/// each side.
///
/// Computes the share-weighted average bid price `B` and ask price
/// `A` over `levels`, then returns `(B * ask_sz + A * bid_sz) /
/// (bid_sz + ask_sz)`. Returns `None` if either side has zero shares.
#[must_use]
pub fn weighted_mid(book: &L2Book, levels: usize) -> Option<f64> {
    if levels == 0 {
        return None;
    }
    let bid_sz = depth_shares(book, Side::Buy, levels);
    let ask_sz = depth_shares(book, Side::Sell, levels);
    let total = bid_sz.checked_add(ask_sz)?;
    if bid_sz == 0 || ask_sz == 0 || total == 0 {
        return None;
    }
    let avg_bid = depth_notional(book, Side::Buy, levels) / (bid_sz as f64);
    let avg_ask = depth_notional(book, Side::Sell, levels) / (ask_sz as f64);
    Some((avg_bid * (ask_sz as f64) + avg_ask * (bid_sz as f64)) / (total as f64))
}

#[inline]
#[must_use]
fn imbalance_ratio(bid_sz: u64, ask_sz: u64) -> Option<f64> {
    let total = bid_sz.checked_add(ask_sz)?;
    if total == 0 {
        return None;
    }
    Some(((bid_sz as f64) - (ask_sz as f64)) / (total as f64))
}

// ---------------------------------------------------------------------------
// VwapAccumulator — overflow-safe per-symbol VWAP + TWAP
// ---------------------------------------------------------------------------

/// Per-symbol running VWAP and TWAP state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VwapStats {
    /// Symbol's [`StockLocate`].
    pub stock_locate: StockLocate,
    /// Cumulative `sum(price_ticks * shares)` in `Price4` tick-shares.
    pub notional_ticks: u128,
    /// Cumulative shares traded.
    pub volume: u64,
    /// Number of printable trades accumulated.
    pub trade_count: u64,
    /// Last trade price observed.
    pub last_price: Price4,
    /// Timestamp of the first trade observed.
    pub first_ts: Timestamp,
    /// Timestamp of the most recent trade observed.
    pub last_ts: Timestamp,
    /// Time-weighted cumulative price sum (`sum(prev_price_ticks * dt_ns)`).
    pub twap_weighted_ticks: u128,
    /// Total elapsed nanoseconds between `first_ts` and `last_ts`.
    pub twap_elapsed_ns: u64,
}

impl VwapStats {
    /// Volume-weighted average price in dollars (`f64`).
    ///
    /// Returns `None` if `volume == 0`.
    #[inline]
    #[must_use]
    pub fn vwap(&self) -> Option<f64> {
        if self.volume == 0 {
            return None;
        }
        let ticks = (self.notional_ticks as f64) / (self.volume as f64);
        Some(ticks / f64::from(Price4::SCALE))
    }

    /// Time-weighted average price in dollars (`f64`).
    ///
    /// If all trades occurred at the same timestamp (`twap_elapsed_ns == 0`),
    /// returns `last_price.as_decimal()`.
    #[inline]
    #[must_use]
    pub fn twap(&self) -> f64 {
        if self.twap_elapsed_ns == 0 {
            return self.last_price.as_decimal();
        }
        let ticks = (self.twap_weighted_ticks as f64) / (self.twap_elapsed_ns as f64);
        ticks / f64::from(Price4::SCALE)
    }

    /// Cumulative dollar notional traded.
    #[inline]
    #[must_use]
    pub fn notional(&self) -> f64 {
        (self.notional_ticks as f64) / f64::from(Price4::SCALE)
    }
}

/// Per-symbol VWAP and TWAP accumulator over printable ITCH 5.0 trade
/// messages (`P`, `Q`, and printable `C`).
#[derive(Debug, Default)]
pub struct VwapAccumulator {
    per_symbol: HashMap<StockLocate, VwapStats>,
}

impl VwapAccumulator {
    /// Construct an empty accumulator.
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of symbols tracked.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.per_symbol.len()
    }

    /// Returns `true` when no printable trades have been applied yet.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.per_symbol.is_empty()
    }

    /// Look up the running stats for `stock_locate`.
    #[inline]
    #[must_use]
    pub fn stats(&self, stock_locate: StockLocate) -> Option<&VwapStats> {
        self.per_symbol.get(&stock_locate)
    }

    /// Convenience shortcut for `self.stats(stock_locate).and_then(VwapStats::vwap)`.
    #[inline]
    #[must_use]
    pub fn vwap(&self, stock_locate: StockLocate) -> Option<f64> {
        self.stats(stock_locate).and_then(VwapStats::vwap)
    }

    /// Convenience shortcut for `self.stats(stock_locate).map(VwapStats::twap)`.
    #[inline]
    #[must_use]
    pub fn twap(&self, stock_locate: StockLocate) -> Option<f64> {
        self.stats(stock_locate).map(VwapStats::twap)
    }

    /// Iterate over all tracked `(StockLocate, &VwapStats)` pairs.
    pub fn iter(&self) -> impl Iterator<Item = (StockLocate, &VwapStats)> {
        self.per_symbol.iter().map(|(&k, v)| (k, v))
    }

    /// Fold one decoded ITCH 5.0 message into the accumulator.
    ///
    /// Matches every [`Message`] variant explicitly (no wildcard).
    pub fn apply(&mut self, msg: &Message) {
        if let Some((locate, ts, price, shares)) = extract_printable_trade(msg) {
            self.record_trade(locate, ts, price, shares);
        }
    }

    fn record_trade(
        &mut self,
        stock_locate: StockLocate,
        ts: Timestamp,
        price: Price4,
        shares: u64,
    ) {
        let delta_notional = u128::from(price.as_u32()) * u128::from(shares);
        self.per_symbol
            .entry(stock_locate)
            .and_modify(|s| {
                let dt = ts.as_u64().saturating_sub(s.last_ts.as_u64());
                s.twap_weighted_ticks = s
                    .twap_weighted_ticks
                    .saturating_add(u128::from(s.last_price.as_u32()) * u128::from(dt));
                s.twap_elapsed_ns = s.twap_elapsed_ns.saturating_add(dt);
                s.notional_ticks = s.notional_ticks.saturating_add(delta_notional);
                s.volume = s.volume.saturating_add(shares);
                s.trade_count = s.trade_count.saturating_add(1);
                s.last_price = price;
                if ts > s.last_ts {
                    s.last_ts = ts;
                }
            })
            .or_insert(VwapStats {
                stock_locate,
                notional_ticks: delta_notional,
                volume: shares,
                trade_count: 1,
                last_price: price,
                first_ts: ts,
                last_ts: ts,
                twap_weighted_ticks: 0,
                twap_elapsed_ns: 0,
            });
    }
}

// ---------------------------------------------------------------------------
// BarAggregator — Time, Volume, and Tick OHLCV + VWAP bars
// ---------------------------------------------------------------------------

/// Bar-completion rule for [`BarAggregator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarRule {
    /// Close the current bar when a trade arrives in a later
    /// fixed-width time bucket of `interval_ns` nanoseconds.
    Time {
        /// Bucket width in nanoseconds (must be `>= 1`).
        interval_ns: u64,
    },
    /// Close the current bar once cumulative shares reach or exceed
    /// `shares_per_bar`.
    Volume {
        /// Target share volume per bar (must be `>= 1`).
        shares_per_bar: u64,
    },
    /// Close the current bar after `trades_per_bar` printable trades.
    Tick {
        /// Number of trades per bar (must be `>= 1`).
        trades_per_bar: u64,
    },
}

/// A completed OHLCV + VWAP bar emitted by [`BarAggregator`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompletedBar {
    /// Symbol's [`StockLocate`].
    pub stock_locate: StockLocate,
    /// Timestamp of the first trade in the bar (or bucket start for time bars).
    pub start_ts: Timestamp,
    /// Timestamp of the last trade in the bar.
    pub end_ts: Timestamp,
    /// Opening trade price.
    pub open: Price4,
    /// Highest trade price in the bar.
    pub high: Price4,
    /// Lowest trade price in the bar.
    pub low: Price4,
    /// Closing trade price.
    pub close: Price4,
    /// Total shares traded in the bar.
    pub volume: u64,
    /// Volume-weighted average price in dollars.
    pub vwap: f64,
    /// Number of trades folded into the bar.
    pub trade_count: u64,
}

#[derive(Debug, Clone, Copy)]
struct OpenBar {
    stock_locate: StockLocate,
    bucket_id: u64,
    start_ts: Timestamp,
    end_ts: Timestamp,
    open: Price4,
    high: Price4,
    low: Price4,
    close: Price4,
    volume: u64,
    notional_ticks: u128,
    trade_count: u64,
}

impl OpenBar {
    fn new(
        stock_locate: StockLocate,
        bucket_id: u64,
        ts: Timestamp,
        price: Price4,
        shares: u64,
    ) -> Self {
        Self {
            stock_locate,
            bucket_id,
            start_ts: ts,
            end_ts: ts,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: shares,
            notional_ticks: u128::from(price.as_u32()) * u128::from(shares),
            trade_count: 1,
        }
    }

    fn fold(&mut self, ts: Timestamp, price: Price4, shares: u64) {
        if price > self.high {
            self.high = price;
        }
        if price < self.low {
            self.low = price;
        }
        self.close = price;
        self.end_ts = ts;
        self.volume = self.volume.saturating_add(shares);
        self.notional_ticks = self
            .notional_ticks
            .saturating_add(u128::from(price.as_u32()) * u128::from(shares));
        self.trade_count = self.trade_count.saturating_add(1);
    }

    fn finish(self) -> CompletedBar {
        let vwap = if self.volume == 0 {
            self.close.as_decimal()
        } else {
            ((self.notional_ticks as f64) / (self.volume as f64)) / f64::from(Price4::SCALE)
        };
        CompletedBar {
            stock_locate: self.stock_locate,
            start_ts: self.start_ts,
            end_ts: self.end_ts,
            open: self.open,
            high: self.high,
            low: self.low,
            close: self.close,
            volume: self.volume,
            vwap,
            trade_count: self.trade_count,
        }
    }
}

/// Streaming per-symbol OHLCV + VWAP bar aggregator.
#[derive(Debug)]
pub struct BarAggregator {
    rule: BarRule,
    open_bars: HashMap<StockLocate, OpenBar>,
}

impl BarAggregator {
    /// Construct a new aggregator with the given [`BarRule`].
    #[must_use]
    pub fn new(rule: BarRule) -> Self {
        Self {
            rule,
            open_bars: HashMap::new(),
        }
    }

    /// Configured bar rule.
    #[inline]
    #[must_use]
    pub const fn rule(&self) -> BarRule {
        self.rule
    }

    /// Feed one ITCH 5.0 message. Returns `Some(CompletedBar)` when
    /// the trade closes an open bar.
    pub fn apply(&mut self, msg: &Message) -> Option<CompletedBar> {
        let (locate, ts, price, shares) = extract_printable_trade(msg)?;
        match self.rule {
            BarRule::Time { interval_ns } => {
                let width = interval_ns.max(1);
                let bucket = ts.as_u64() / width;
                if let Some(existing) = self.open_bars.get_mut(&locate) {
                    if existing.bucket_id == bucket {
                        existing.fold(ts, price, shares);
                        None
                    } else {
                        let finished = existing.finish();
                        *existing = OpenBar::new(locate, bucket, ts, price, shares);
                        Some(finished)
                    }
                } else {
                    self.open_bars
                        .insert(locate, OpenBar::new(locate, bucket, ts, price, shares));
                    None
                }
            }
            BarRule::Volume { shares_per_bar } => {
                let threshold = shares_per_bar.max(1);
                let entry = self
                    .open_bars
                    .entry(locate)
                    .and_modify(|b| b.fold(ts, price, shares))
                    .or_insert_with(|| OpenBar::new(locate, 0, ts, price, shares));
                if entry.volume >= threshold {
                    self.open_bars.remove(&locate).map(OpenBar::finish)
                } else {
                    None
                }
            }
            BarRule::Tick { trades_per_bar } => {
                let threshold = trades_per_bar.max(1);
                let entry = self
                    .open_bars
                    .entry(locate)
                    .and_modify(|b| b.fold(ts, price, shares))
                    .or_insert_with(|| OpenBar::new(locate, 0, ts, price, shares));
                if entry.trade_count >= threshold {
                    self.open_bars.remove(&locate).map(OpenBar::finish)
                } else {
                    None
                }
            }
        }
    }

    /// Flush all currently open partial bars (e.g. at end-of-session).
    #[must_use]
    pub fn flush_all(&mut self) -> Vec<CompletedBar> {
        let mut bars: Vec<CompletedBar> = self
            .open_bars
            .drain()
            .map(|(_, bar)| bar.finish())
            .collect();
        bars.sort_by_key(|b| (b.stock_locate, b.start_ts));
        bars
    }
}

/// Exhaustive 20-variant extractor for printable trade prints.
#[inline]
fn extract_printable_trade(msg: &Message) -> Option<(StockLocate, Timestamp, Price4, u64)> {
    match msg {
        Message::TradeNonCross(t) => Some((
            t.header.stock_locate,
            t.header.timestamp,
            t.price,
            u64::from(t.shares.as_u32()),
        )),
        Message::CrossTrade(c) => Some((
            c.header.stock_locate,
            c.header.timestamp,
            c.cross_price,
            c.shares,
        )),
        Message::OrderExecutedWithPrice(e) => match e.printable {
            Printable::Printable => Some((
                e.header.stock_locate,
                e.header.timestamp,
                e.execution_price,
                u64::from(e.executed_shares.as_u32()),
            )),
            Printable::NonPrintable => None,
        },
        Message::SystemEvent(_)
        | Message::StockDirectory(_)
        | Message::StockTradingAction(_)
        | Message::RegShoRestriction(_)
        | Message::MarketParticipantPosition(_)
        | Message::MwcbDeclineLevel(_)
        | Message::MwcbStatus(_)
        | Message::IpoQuotingPeriodUpdate(_)
        | Message::AddOrder(_)
        | Message::AddOrderWithMpid(_)
        | Message::OrderExecuted(_)
        | Message::OrderCancel(_)
        | Message::OrderDelete(_)
        | Message::OrderReplace(_)
        | Message::BrokenTrade(_)
        | Message::Noii(_)
        | Message::RetailPriceImprovement(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use itch_protocol::{
        AddOrder, Header, MatchNumber, OrderReference, Shares, Stock, TrackingNumber, TradeNonCross,
    };

    fn hdr(locate: u16, ts: u64) -> Header {
        Header {
            stock_locate: StockLocate::from_u16(locate),
            tracking_number: TrackingNumber::from_u16(0),
            timestamp: Timestamp::from_u64(ts),
        }
    }

    fn add_msg(locate: u16, order_ref: u64, side: Side, shares: u32, price_ticks: u32) -> Message {
        Message::AddOrder(AddOrder {
            header: hdr(locate, 1_000),
            order_ref: OrderReference::from_u64(order_ref),
            side,
            shares: Shares::from_u32(shares),
            stock: Stock::new("AAPL"),
            price: Price4::from_u32(price_ticks),
        })
    }

    fn trade_msg(locate: u16, ts: u64, shares: u32, price_ticks: u32) -> Message {
        Message::TradeNonCross(TradeNonCross {
            header: hdr(locate, ts),
            order_ref: OrderReference::from_u64(0),
            side: Side::Buy,
            shares: Shares::from_u32(shares),
            stock: Stock::new("AAPL"),
            price: Price4::from_u32(price_ticks),
            match_number: MatchNumber::from_u64(ts),
        })
    }

    #[test]
    fn test_book_metrics_spread_mid_microprice_and_obi() {
        let loc = StockLocate::from_u16(1);
        let mut book = L2Book::new(loc);
        // Best bid: 100.0000 x 300; second bid: 99.9500 x 200
        // Best ask: 100.1000 x 100; second ask: 100.2000 x 400
        book.apply(&add_msg(1, 1, Side::Buy, 300, 1_000_000))
            .expect("add bid 1");
        book.apply(&add_msg(1, 2, Side::Buy, 200, 999_500))
            .expect("add bid 2");
        book.apply(&add_msg(1, 3, Side::Sell, 100, 1_001_000))
            .expect("add ask 1");
        book.apply(&add_msg(1, 4, Side::Sell, 400, 1_002_000))
            .expect("add ask 2");

        let m = BookMetrics::from_book(&book);
        assert!(!m.is_crossed());
        assert_eq!(m.spread_ticks(), Some(1_000));
        assert!((m.spread().expect("spread") - 0.10).abs() < 1e-9);
        assert!((m.mid_price().expect("mid") - 100.05).abs() < 1e-9);
        // microprice = (100.00 * 100 + 100.10 * 300) / 400 = 100.075
        assert!((m.microprice().expect("micro") - 100.075).abs() < 1e-9);
        // top OBI = (300 - 100) / 400 = +0.5
        assert!((m.imbalance_top().expect("obi top") - 0.5).abs() < 1e-9);
        // 2-level OBI = (500 - 500) / 1000 = 0.0
        assert!((imbalance_depth(&book, 2).expect("obi depth") - 0.0).abs() < 1e-9);
        assert_eq!(depth_shares(&book, Side::Buy, 2), 500);
        assert_eq!(depth_shares(&book, Side::Sell, 2), 500);
        assert!(weighted_mid(&book, 2).is_some());
    }

    #[test]
    fn test_vwap_and_twap_accumulator() {
        let loc = StockLocate::from_u16(1);
        let mut acc = VwapAccumulator::new();
        // t=0: 100 sh @ $100.00
        acc.apply(&trade_msg(1, 1_000, 100, 1_000_000));
        // t=+10s: 300 sh @ $102.00
        acc.apply(&trade_msg(1, 11_000, 300, 1_020_000));
        // t=+20s: 100 sh @ $104.00
        acc.apply(&trade_msg(1, 21_000, 100, 1_040_000));

        // VWAP = (100*100 + 300*102 + 100*104) / 500 = 51000 / 500 = 102.0
        assert!((acc.vwap(loc).expect("vwap") - 102.0).abs() < 1e-9);
        // TWAP = (100 * 10_000 + 102 * 10_000) / 20_000 = 101.0
        assert!((acc.twap(loc).expect("twap") - 101.0).abs() < 1e-9);
    }

    #[test]
    fn test_bar_aggregator_time_volume_and_tick() {
        // Time bars (1000 ns buckets)
        let mut time_agg = BarAggregator::new(BarRule::Time { interval_ns: 1_000 });
        assert!(time_agg.apply(&trade_msg(1, 100, 50, 1_000_000)).is_none());
        assert!(time_agg.apply(&trade_msg(1, 500, 50, 1_020_000)).is_none());
        let bar = time_agg
            .apply(&trade_msg(1, 1_100, 25, 1_010_000))
            .expect("bucket rollover emits bar");
        assert_eq!(bar.open, Price4::from_u32(1_000_000));
        assert_eq!(bar.close, Price4::from_u32(1_020_000));
        assert_eq!(bar.volume, 100);
        assert!((bar.vwap - 101.0).abs() < 1e-9);
        assert_eq!(time_agg.flush_all().len(), 1);

        // Volume bars (200 shares)
        let mut vol_agg = BarAggregator::new(BarRule::Volume {
            shares_per_bar: 200,
        });
        assert!(vol_agg.apply(&trade_msg(1, 100, 120, 1_000_000)).is_none());
        let vbar = vol_agg
            .apply(&trade_msg(1, 200, 100, 1_010_000))
            .expect("volume bar");
        assert_eq!(vbar.volume, 220);
        assert_eq!(vbar.trade_count, 2);

        // Tick bars (2 trades)
        let mut tick_agg = BarAggregator::new(BarRule::Tick { trades_per_bar: 2 });
        assert!(tick_agg.apply(&trade_msg(1, 100, 10, 1_000_000)).is_none());
        let tbar = tick_agg
            .apply(&trade_msg(1, 200, 10, 1_005_000))
            .expect("tick bar");
        assert_eq!(tbar.trade_count, 2);
    }
}
