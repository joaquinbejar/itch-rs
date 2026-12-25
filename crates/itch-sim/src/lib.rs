//! Realistic, deterministic multi-symbol NASDAQ TotalView-ITCH 5.0
//! market simulator.
//!
//! [`MarketSimulator`] generates spec-compliant ITCH 5.0 sessions
//! with correlated random-walk mid-prices, resting limit orders
//! clustered around the bid/ask, cancels, deletes, replaces, and
//! executions / printable trade prints.
//!
//! Every emitted order mutation (`E`, `X`, `D`, `U`) references an
//! active resting order tracked internally, so feeding the simulator
//! into `itch-book`'s `BookManager` (`L2Book` and `L3Book`) succeeds
//! with zero book-integrity errors.
//!
//! [`MarketSimulator`] implements both [`Iterator<Item = Message>`]
//! and [`futures::Stream<Item = Result<Message, SourceError>>`],
//! making it a drop-in [`itch_source::MessageSource`] for
//! `itch-tcp`, `itch-soup`, `itch-mold`, `itch-replay`, and `itch-tui`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Stream;
use itch_protocol::{
    AddOrder, AddOrderWithMpid, Authenticity, EventCode, FinancialStatus, Header, LuldTier,
    MarketCategory, MatchNumber, Message, Mpid, OrderCancel, OrderDelete, OrderExecuted,
    OrderReference, OrderReplace, Price4, Shares, Side, Stock, StockDirectory, StockLocate,
    StockTradingAction, SystemEvent, Timestamp, TrackingNumber, TradeNonCross, TradingState, YesNo,
};
use itch_source::SourceError;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Default market open timestamp: 09:30:00.000000000 ET.
pub const DEFAULT_START_TS_NS: u64 = 34_200_000_000_000;

/// Default mean inter-arrival time between simulated messages (250 µs).
pub const DEFAULT_MEAN_INTER_ARRIVAL_NS: u64 = 250_000;

/// Per-symbol simulation parameters.
#[derive(Debug, Clone)]
pub struct SymbolConfig {
    /// Ticker symbol (8-byte space-padded ASCII).
    pub stock: Stock,
    /// Daily `StockLocate` identifier (must be unique per symbol).
    pub stock_locate: StockLocate,
    /// Initial fair mid-price (`Price4`).
    pub initial_price: Price4,
    /// Minimum price increment in `Price4` ticks (default `100` = `$0.01`).
    pub tick_size: u32,
    /// Per-step volatility in ticks.
    pub step_ticks: u32,
    /// Typical resting order size in shares.
    pub mean_order_size: u32,
}

impl SymbolConfig {
    /// Convenience constructor with `$0.01` tick size and sensible
    /// defaults.
    #[must_use]
    pub fn new(symbol: &str, locate: u16, initial_price_dollars: f64) -> Self {
        Self {
            stock: Stock::new(symbol),
            stock_locate: StockLocate::from_u16(locate),
            initial_price: Price4::from_decimal(initial_price_dollars),
            tick_size: 100, // $0.01
            step_ticks: 2,
            mean_order_size: 200,
        }
    }
}

/// Configuration for [`MarketSimulator`].
#[derive(Debug, Clone)]
#[must_use]
pub struct SimConfig {
    /// Universe of simulated symbols.
    pub symbols: Vec<SymbolConfig>,
    /// Deterministic PRNG seed.
    pub seed: u64,
    /// Optional cap on total emitted messages (including session
    /// preamble and epilogue). `None` produces an infinite stream.
    pub max_messages: Option<u64>,
    /// Starting timestamp in nanoseconds since midnight ET.
    pub start_timestamp_ns: u64,
    /// Mean inter-arrival time between events in nanoseconds.
    pub mean_inter_arrival_ns: u64,
}

impl SimConfig {
    /// Preset with 5 liquid NASDAQ mega-cap tickers (`AAPL`, `MSFT`,
    /// `NVDA`, `AMZN`, `GOOGL`).
    pub fn nasdaq_top5(seed: u64, max_messages: Option<u64>) -> Self {
        Self {
            symbols: vec![
                SymbolConfig::new("AAPL", 1, 192.50),
                SymbolConfig::new("MSFT", 2, 425.00),
                SymbolConfig::new("NVDA", 3, 135.25),
                SymbolConfig::new("AMZN", 4, 186.80),
                SymbolConfig::new("GOOGL", 5, 174.10),
            ],
            seed,
            max_messages,
            start_timestamp_ns: DEFAULT_START_TS_NS,
            mean_inter_arrival_ns: DEFAULT_MEAN_INTER_ARRIVAL_NS,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct LiveOrder {
    order_ref: OrderReference,
    side: Side,
    price: Price4,
    shares: u32,
}

#[derive(Debug)]
struct SymbolState {
    cfg: SymbolConfig,
    mid_ticks: u32,
    orders: Vec<LiveOrder>,
}

const MPIDS: [&str; 5] = ["NSDQ", "ARCA", "EDGX", "BATS", "MEMX"];

/// Stochastic multi-symbol ITCH 5.0 market simulator.
#[derive(Debug)]
pub struct MarketSimulator {
    rng: StdRng,
    symbols: Vec<SymbolState>,
    queue: VecDeque<Message>,
    timestamp_ns: u64,
    mean_inter_arrival_ns: u64,
    next_order_ref: u64,
    next_match_num: u64,
    emitted: u64,
    max_messages: Option<u64>,
    epilogue_queued: bool,
    finished: bool,
}

impl MarketSimulator {
    /// Construct a new simulator from `cfg`.
    #[must_use]
    pub fn new(cfg: SimConfig) -> Self {
        let mut symbols: Vec<SymbolState> = cfg
            .symbols
            .into_iter()
            .map(|c| {
                let mid = c.initial_price.as_u32().max(c.tick_size.saturating_mul(20));
                SymbolState {
                    cfg: c,
                    mid_ticks: mid,
                    orders: Vec::with_capacity(64),
                }
            })
            .collect();
        if symbols.is_empty() {
            symbols.push(SymbolState {
                cfg: SymbolConfig::new("AAPL", 1, 192.50),
                mid_ticks: 1_925_000,
                orders: Vec::with_capacity(64),
            });
        }

        let mut sim = Self {
            rng: StdRng::seed_from_u64(cfg.seed),
            symbols,
            queue: VecDeque::with_capacity(64),
            timestamp_ns: cfg.start_timestamp_ns,
            mean_inter_arrival_ns: cfg.mean_inter_arrival_ns.max(1),
            next_order_ref: 1,
            next_match_num: 1,
            emitted: 0,
            max_messages: cfg.max_messages,
            epilogue_queued: false,
            finished: false,
        };
        sim.enqueue_preamble();
        sim
    }

    /// Number of messages emitted so far.
    #[inline]
    #[must_use]
    pub const fn emitted(&self) -> u64 {
        self.emitted
    }

    fn next_ts(&mut self) -> Timestamp {
        let jitter = self.rng.random_range(1..=(self.mean_inter_arrival_ns * 2));
        self.timestamp_ns = self.timestamp_ns.saturating_add(jitter).min(Timestamp::MAX);
        Timestamp::from_u64(self.timestamp_ns)
    }

    fn header(&mut self, locate: StockLocate) -> Header {
        Header {
            stock_locate: locate,
            tracking_number: TrackingNumber::from_u16(0),
            timestamp: self.next_ts(),
        }
    }

    fn enqueue_preamble(&mut self) {
        let session_loc = StockLocate::from_u16(0);
        let hdr = self.header(session_loc);
        self.queue.push_back(Message::SystemEvent(SystemEvent {
            header: hdr,
            event_code: EventCode::StartOfMessages,
        }));
        let hdr = self.header(session_loc);
        self.queue.push_back(Message::SystemEvent(SystemEvent {
            header: hdr,
            event_code: EventCode::StartOfSystemHours,
        }));

        let symbol_meta: Vec<(StockLocate, Stock)> = self
            .symbols
            .iter()
            .map(|s| (s.cfg.stock_locate, s.cfg.stock))
            .collect();

        for (locate, stock) in &symbol_meta {
            let hdr = self.header(*locate);
            self.queue
                .push_back(Message::StockDirectory(StockDirectory {
                    header: hdr,
                    stock: *stock,
                    market_category: MarketCategory::NasdaqGlobalSelect,
                    financial_status: FinancialStatus::Normal,
                    round_lot_size: Shares::from_u32(100),
                    round_lots_only: YesNo::No,
                    issue_classification: b'C',
                    issue_subtype: *b"  ",
                    authenticity: Authenticity::Live,
                    short_sale_threshold: YesNo::No,
                    ipo_flag: YesNo::No,
                    luld_reference_price_tier: LuldTier::Tier1,
                    etp_flag: YesNo::No,
                    etp_leverage_factor: 0,
                    inverse_indicator: YesNo::No,
                }));
            let hdr2 = self.header(*locate);
            self.queue
                .push_back(Message::StockTradingAction(StockTradingAction {
                    header: hdr2,
                    stock: *stock,
                    trading_state: TradingState::Trading,
                    reserved: b' ',
                    reason: *b"    ",
                }));
        }

        let hdr = self.header(session_loc);
        self.queue.push_back(Message::SystemEvent(SystemEvent {
            header: hdr,
            event_code: EventCode::StartOfMarketHours,
        }));

        // Seed initial resting liquidity (5 bid + 5 ask levels per symbol).
        let num_syms = self.symbols.len();
        for idx in 0..num_syms {
            for level in 1u32..=5 {
                self.enqueue_add_at_level(idx, Side::Buy, level);
                self.enqueue_add_at_level(idx, Side::Sell, level);
            }
        }
    }

    fn enqueue_epilogue(&mut self) {
        self.epilogue_queued = true;
        let session_loc = StockLocate::from_u16(0);
        for code in [
            EventCode::EndOfMarketHours,
            EventCode::EndOfSystemHours,
            EventCode::EndOfMessages,
        ] {
            let hdr = self.header(session_loc);
            self.queue.push_back(Message::SystemEvent(SystemEvent {
                header: hdr,
                event_code: code,
            }));
        }
    }

    fn enqueue_add_at_level(&mut self, sym_idx: usize, side: Side, level_offset: u32) {
        let tick = self.symbols[sym_idx].cfg.tick_size.max(1);
        let mid = self.symbols[sym_idx].mid_ticks;
        let locate = self.symbols[sym_idx].cfg.stock_locate;
        let stock = self.symbols[sym_idx].cfg.stock;
        let mean_sz = self.symbols[sym_idx].cfg.mean_order_size.max(100);

        let best_bid = self.symbols[sym_idx]
            .orders
            .iter()
            .filter(|o| o.side == Side::Buy)
            .map(|o| o.price.as_u32())
            .max();
        let best_ask = self.symbols[sym_idx]
            .orders
            .iter()
            .filter(|o| o.side == Side::Sell)
            .map(|o| o.price.as_u32())
            .min();

        let delta = tick.saturating_mul(level_offset);
        let price_ticks = match side {
            Side::Buy => {
                let raw = mid.saturating_sub(delta).max(tick);
                best_ask.map_or(raw, |ask| raw.min(ask.saturating_sub(tick).max(tick)))
            }
            Side::Sell => {
                let raw = mid.saturating_add(delta).min(Price4::MAX_PER_SPEC);
                best_bid.map_or(raw, |bid| {
                    raw.max(bid.saturating_add(tick).min(Price4::MAX_PER_SPEC))
                })
            }
        };
        let lots = self.rng.random_range(1..=((mean_sz / 100).max(1) * 3));
        let shares = lots * 100;
        let order_ref = OrderReference::from_u64(self.next_order_ref);
        self.next_order_ref = self.next_order_ref.saturating_add(1);
        let price = Price4::from_u32(price_ticks);

        self.symbols[sym_idx].orders.push(LiveOrder {
            order_ref,
            side,
            price,
            shares,
        });

        let header = self.header(locate);
        let with_mpid: bool = self.rng.random_bool(0.30);
        if with_mpid {
            let mpid_str = MPIDS[self.rng.random_range(0..MPIDS.len())];
            self.queue
                .push_back(Message::AddOrderWithMpid(AddOrderWithMpid {
                    header,
                    order_ref,
                    side,
                    shares: Shares::from_u32(shares),
                    stock,
                    price,
                    attribution: Mpid::new(mpid_str),
                }));
        } else {
            self.queue.push_back(Message::AddOrder(AddOrder {
                header,
                order_ref,
                side,
                shares: Shares::from_u32(shares),
                stock,
                price,
            }));
        }
    }

    fn generate_next_event(&mut self) {
        // Common market shock (correlated drift across all symbols).
        let market_shock: i32 = self.rng.random_range(-1..=1);
        let sym_idx = self.rng.random_range(0..self.symbols.len());

        // Update mid-price with common + idiosyncratic shock.
        {
            let sym = &mut self.symbols[sym_idx];
            let step = sym.cfg.step_ticks.max(1) as i32;
            let idio: i32 = self.rng.random_range(-step..=step);
            let tick = sym.cfg.tick_size.max(1) as i64;
            let next_mid = i64::from(sym.mid_ticks) + i64::from(market_shock + idio) * tick;
            let floor = tick * 10;
            let ceil = i64::from(Price4::MAX_PER_SPEC) - tick * 10;
            sym.mid_ticks = next_mid.clamp(floor, ceil) as u32;
        }

        let live_count = self.symbols[sym_idx].orders.len();
        let roll: u8 = self.rng.random_range(0..100);

        // Keep book populated between ~10 and ~80 live orders per symbol.
        if live_count < 10 || (live_count < 80 && roll < 45) {
            let side = if self.rng.random_bool(0.5) {
                Side::Buy
            } else {
                Side::Sell
            };
            let level = self.rng.random_range(1..=6);
            self.enqueue_add_at_level(sym_idx, side, level);
            return;
        }

        let order_idx = self.rng.random_range(0..live_count);
        let locate = self.symbols[sym_idx].cfg.stock_locate;
        let stock = self.symbols[sym_idx].cfg.stock;

        if roll < 65 {
            // Execute the FIFO front-of-queue resting order at the chosen
            // (side, price) level + emit paired public TradeNonCross print.
            let target_side = self.symbols[sym_idx].orders[order_idx].side;
            let target_price = self.symbols[sym_idx].orders[order_idx].price;
            let fifo_idx = self.symbols[sym_idx]
                .orders
                .iter()
                .position(|o| o.side == target_side && o.price == target_price)
                .unwrap_or(order_idx);
            let live = self.symbols[sym_idx].orders[fifo_idx];
            let exec_shares = if live.shares <= 100 || self.rng.random_bool(0.55) {
                live.shares
            } else {
                let half = (live.shares / 200).max(1) * 100;
                half.min(live.shares)
            };
            let match_num = MatchNumber::from_u64(self.next_match_num);
            self.next_match_num = self.next_match_num.saturating_add(1);

            if exec_shares >= live.shares {
                self.symbols[sym_idx].orders.remove(fifo_idx);
            } else {
                self.symbols[sym_idx].orders[fifo_idx].shares -= exec_shares;
            }

            let hdr1 = self.header(locate);
            self.queue.push_back(Message::OrderExecuted(OrderExecuted {
                header: hdr1,
                order_ref: live.order_ref,
                executed_shares: Shares::from_u32(exec_shares),
                match_number: match_num,
            }));

            let hdr2 = self.header(locate);
            self.queue.push_back(Message::TradeNonCross(TradeNonCross {
                header: hdr2,
                order_ref: OrderReference::from_u64(0),
                side: Side::Buy,
                shares: Shares::from_u32(exec_shares),
                stock,
                price: live.price,
                match_number: match_num,
            }));
        } else if roll < 78 {
            // Partial cancel (or full delete if small).
            let live = self.symbols[sym_idx].orders[order_idx];
            if live.shares > 100 {
                let cancel_shares = 100;
                self.symbols[sym_idx].orders[order_idx].shares -= cancel_shares;
                let hdr = self.header(locate);
                self.queue.push_back(Message::OrderCancel(OrderCancel {
                    header: hdr,
                    order_ref: live.order_ref,
                    cancelled_shares: Shares::from_u32(cancel_shares),
                }));
            } else {
                self.symbols[sym_idx].orders.remove(order_idx);
                let hdr = self.header(locate);
                self.queue.push_back(Message::OrderDelete(OrderDelete {
                    header: hdr,
                    order_ref: live.order_ref,
                }));
            }
        } else if roll < 90 {
            // Full delete.
            let live = self.symbols[sym_idx].orders.remove(order_idx);
            let hdr = self.header(locate);
            self.queue.push_back(Message::OrderDelete(OrderDelete {
                header: hdr,
                order_ref: live.order_ref,
            }));
        } else {
            // Order replace to a nearby price level (resets FIFO priority to back).
            let live = self.symbols[sym_idx].orders.remove(order_idx);
            let tick = self.symbols[sym_idx].cfg.tick_size.max(1);
            let mid = self.symbols[sym_idx].mid_ticks;
            let level = self.rng.random_range(1..=5);
            let new_price_ticks = match live.side {
                Side::Buy => mid.saturating_sub(tick.saturating_mul(level)).max(tick),
                Side::Sell => mid
                    .saturating_add(tick.saturating_mul(level))
                    .min(Price4::MAX_PER_SPEC),
            };
            let new_price = Price4::from_u32(new_price_ticks);
            let new_shares = self.rng.random_range(1..=4) * 100;
            let new_ref = OrderReference::from_u64(self.next_order_ref);
            self.next_order_ref = self.next_order_ref.saturating_add(1);

            self.symbols[sym_idx].orders.push(LiveOrder {
                order_ref: new_ref,
                side: live.side,
                price: new_price,
                shares: new_shares,
            });

            let hdr = self.header(locate);
            self.queue.push_back(Message::OrderReplace(OrderReplace {
                header: hdr,
                original_order_ref: live.order_ref,
                new_order_ref: new_ref,
                shares: Shares::from_u32(new_shares),
                price: new_price,
            }));
        }
    }
}

impl Iterator for MarketSimulator {
    type Item = Message;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }

        if let Some(limit) = self.max_messages {
            // Reserve the last 3 messages for the clean session epilogue.
            let body_limit = limit.saturating_sub(3);
            if self.emitted >= body_limit && !self.epilogue_queued {
                self.queue.clear();
                self.enqueue_epilogue();
            }
            if self.emitted >= limit {
                self.finished = true;
                return None;
            }
        }

        if self.queue.is_empty() {
            if self.epilogue_queued {
                self.finished = true;
                return None;
            }
            self.generate_next_event();
        }

        let msg = self.queue.pop_front()?;
        self.emitted = self.emitted.saturating_add(1);
        Some(msg)
    }
}

impl Stream for MarketSimulator {
    type Item = Result<Message, SourceError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(Iterator::next(&mut *self).map(Ok))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use itch_book::{BookManager, BookMetrics, VwapAccumulator};

    #[test]
    fn test_simulator_is_deterministic_with_same_seed() {
        let a: Vec<Message> = MarketSimulator::new(SimConfig::nasdaq_top5(42, Some(500))).collect();
        let b: Vec<Message> = MarketSimulator::new(SimConfig::nasdaq_top5(42, Some(500))).collect();
        assert_eq!(a.len(), 500);
        assert_eq!(a, b);
    }

    #[test]
    fn test_simulator_10k_messages_reconstruct_clean_l2_and_l3_books() {
        let mut manager = BookManager::new();
        let mut vwap = VwapAccumulator::new();
        let sim = MarketSimulator::new(SimConfig::nasdaq_top5(7, Some(10_000)));

        let mut count = 0u64;
        for msg in sim {
            manager
                .apply(&msg)
                .expect("simulated message must never violate L2/L3 invariants");
            vwap.apply(&msg);
            count += 1;
        }

        assert_eq!(count, 10_000);
        assert_eq!(manager.directory().len(), 5);
        for loc_u16 in 1..=5 {
            let loc = StockLocate::from_u16(loc_u16);
            let book = manager.l2(loc).expect("L2 book exists");
            let metrics = BookMetrics::from_book(book);
            assert!(metrics.best_bid.is_some());
            assert!(metrics.best_ask.is_some());
            assert!(vwap.vwap(loc).is_some());
        }
    }
}
