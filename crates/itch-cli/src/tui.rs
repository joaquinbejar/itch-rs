//! Live terminal UI (`ratatui`) for real-time NASDAQ TotalView-ITCH 5.0
//! order-book depth, microstructure telemetry, and trade tape.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use futures::StreamExt;
use itch_book::{BookManager, BookMetrics, VwapAccumulator, depth_shares, imbalance_depth};
use itch_protocol::{Message, Price4, Printable, Side, StockLocate};
use itch_replay::{CaptureFormat, open_file};
use itch_sim::{MarketSimulator, SimConfig};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Gauge, Paragraph, Row, Table};
use tokio::sync::mpsc;

use crate::CliError;

/// Data source driving the live TUI dashboard.
#[derive(Debug, Clone)]
pub enum TuiSource {
    /// Built-in stochastic market simulator (`itch-sim`).
    Sim {
        /// Seed for reproducible simulation.
        seed: u64,
        /// Target messages per second.
        rate_msg_per_sec: u64,
    },
    /// Replay an `.itch` / `.itch.gz` / `.itch.zst` capture file.
    File {
        /// Path to the capture file.
        path: PathBuf,
        /// Wire capture framing format.
        format: CaptureFormat,
        /// Target messages per second (0 = unthrottled).
        rate_msg_per_sec: u64,
    },
    /// Live TCP stream via `itch-tcp`.
    Tcp {
        /// Server `host:port`.
        addr: String,
    },
}

#[derive(Debug, Clone)]
struct TapeEntry {
    ts_ns: u64,
    symbol: String,
    price: Price4,
    shares: u64,
}

struct TuiState {
    source_label: String,
    books: BookManager,
    vwap: VwapAccumulator,
    symbols: Vec<(StockLocate, String)>,
    locate_to_name: HashMap<StockLocate, String>,
    selected_idx: usize,
    tape: VecDeque<TapeEntry>,
    total_messages: u64,
    window_messages: u64,
    msg_per_sec: f64,
    last_rate_tick: Instant,
    paused: bool,
    stream_ended: bool,
    depth_levels: usize,
}

impl TuiState {
    fn new(source_label: String, depth_levels: usize) -> Self {
        Self {
            source_label,
            books: BookManager::new(),
            vwap: VwapAccumulator::new(),
            symbols: Vec::new(),
            locate_to_name: HashMap::new(),
            selected_idx: 0,
            tape: VecDeque::with_capacity(64),
            total_messages: 0,
            window_messages: 0,
            msg_per_sec: 0.0,
            last_rate_tick: Instant::now(),
            paused: false,
            stream_ended: false,
            depth_levels: depth_levels.clamp(3, 25),
        }
    }

    fn ingest(&mut self, msg: &Message) {
        self.total_messages = self.total_messages.saturating_add(1);
        self.window_messages = self.window_messages.saturating_add(1);

        if let Message::StockDirectory(dir) = msg {
            let name = dir
                .stock
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|_| format!("LOC#{}", dir.header.stock_locate.as_u16()));
            let loc = dir.header.stock_locate;
            if let std::collections::hash_map::Entry::Vacant(e) = self.locate_to_name.entry(loc) {
                e.insert(name.clone());
                self.symbols.push((loc, name));
                self.symbols.sort_by(|a, b| a.1.cmp(&b.1));
            }
        }

        // Apply to book manager (ignore out-of-order / non-fatal book errors in live UI).
        let _ = self.books.apply(msg);
        self.vwap.apply(msg);

        // Record printable trades on the scrolling tape.
        let trade = match msg {
            Message::TradeNonCross(t) => Some((
                t.header.stock_locate,
                t.header.timestamp.as_u64(),
                t.price,
                u64::from(t.shares.as_u32()),
            )),
            Message::CrossTrade(c) => Some((
                c.header.stock_locate,
                c.header.timestamp.as_u64(),
                c.cross_price,
                c.shares,
            )),
            Message::OrderExecutedWithPrice(e) if e.printable == Printable::Printable => Some((
                e.header.stock_locate,
                e.header.timestamp.as_u64(),
                e.execution_price,
                u64::from(e.executed_shares.as_u32()),
            )),
            Message::OrderExecutedWithPrice(_)
            | Message::SystemEvent(_)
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
        };

        if let Some((loc, ts_ns, price, shares)) = trade {
            let symbol = self
                .locate_to_name
                .get(&loc)
                .cloned()
                .unwrap_or_else(|| format!("LOC#{}", loc.as_u16()));
            self.tape.push_front(TapeEntry {
                ts_ns,
                symbol,
                price,
                shares,
            });
            if self.tape.len() > 50 {
                self.tape.pop_back();
            }
        }
    }

    fn update_rate(&mut self) {
        let elapsed = self.last_rate_tick.elapsed().as_secs_f64();
        if elapsed >= 0.5 {
            self.msg_per_sec = (self.window_messages as f64) / elapsed;
            self.window_messages = 0;
            self.last_rate_tick = Instant::now();
        }
    }

    fn selected_symbol(&self) -> Option<(StockLocate, &str)> {
        self.symbols
            .get(self.selected_idx)
            .map(|(loc, name)| (*loc, name.as_str()))
    }

    fn next_symbol(&mut self) {
        if !self.symbols.is_empty() {
            self.selected_idx = (self.selected_idx + 1) % self.symbols.len();
        }
    }

    fn prev_symbol(&mut self) {
        if !self.symbols.is_empty() {
            self.selected_idx = if self.selected_idx == 0 {
                self.symbols.len() - 1
            } else {
                self.selected_idx - 1
            };
        }
    }
}

/// Launch the interactive terminal UI.
///
/// # Errors
///
/// Returns [`CliError`] if terminal initialization, stream connection,
/// or rendering fails.
pub async fn run_tui(source: TuiSource, depth: usize) -> Result<(), CliError> {
    let label = match &source {
        TuiSource::Sim {
            seed,
            rate_msg_per_sec,
        } => format!("SIM (seed={seed}, {rate_msg_per_sec} msg/s)"),
        TuiSource::File { path, .. } => format!("FILE ({})", path.display()),
        TuiSource::Tcp { addr } => format!("TCP ({addr})"),
    };

    let (tx, mut rx) = mpsc::channel::<Message>(4096);
    let producer = spawn_producer(source, tx);

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut state = TuiState::new(label, depth);
    let res = event_loop(&mut terminal, &mut rx, &mut state).await;

    producer.abort();
    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();

    res
}

fn spawn_producer(source: TuiSource, tx: mpsc::Sender<Message>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        match source {
            TuiSource::Sim {
                seed,
                rate_msg_per_sec,
            } => {
                let mut sim = MarketSimulator::new(SimConfig::nasdaq_top5(seed, None));
                let batch_size = (rate_msg_per_sec / 20).clamp(1, 500);
                let sleep_dur = if rate_msg_per_sec > 0 {
                    Duration::from_millis(50)
                } else {
                    Duration::ZERO
                };
                loop {
                    for _ in 0..batch_size {
                        if let Some(msg) = Iterator::next(&mut sim) {
                            if tx.send(msg).await.is_err() {
                                return;
                            }
                        } else {
                            return;
                        }
                    }
                    if !sleep_dur.is_zero() {
                        tokio::time::sleep(sleep_dur).await;
                    }
                }
            }
            TuiSource::File {
                path,
                format,
                rate_msg_per_sec,
            } => {
                let Ok(iter) = open_file(&path, format) else {
                    return;
                };
                let batch_size = (rate_msg_per_sec / 20).clamp(1, 2000);
                let mut count = 0u64;
                for msg in iter.flatten() {
                    if tx.send(msg).await.is_err() {
                        return;
                    }
                    count += 1;
                    if rate_msg_per_sec > 0 && count.is_multiple_of(batch_size) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            TuiSource::Tcp { addr } => {
                let Ok(mut conn) = itch_tcp::connect(&addr).await else {
                    return;
                };
                while let Some(item) = conn.next().await {
                    if let Ok(msg) = item
                        && tx.send(msg).await.is_err()
                    {
                        return;
                    }
                }
            }
        }
    })
}

async fn event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    rx: &mut mpsc::Receiver<Message>,
    state: &mut TuiState,
) -> Result<(), CliError> {
    loop {
        if !state.paused {
            for _ in 0..512 {
                match rx.try_recv() {
                    Ok(msg) => state.ingest(&msg),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        state.stream_ended = true;
                        break;
                    }
                }
            }
        }
        state.update_rate();
        terminal.draw(|f| draw_ui(f, state))?;

        if event::poll(Duration::from_millis(33))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                KeyCode::Char(' ') => state.paused = !state.paused,
                KeyCode::Right | KeyCode::Tab | KeyCode::Char('l') => state.next_symbol(),
                KeyCode::Left | KeyCode::BackTab | KeyCode::Char('h') => state.prev_symbol(),
                _ => {}
            }
        }
    }
}

fn format_ts_et(ts_ns: u64) -> String {
    let total_secs = ts_ns / 1_000_000_000;
    let hours = (total_secs / 3600) % 24;
    let mins = (total_secs / 60) % 60;
    let secs = total_secs % 60;
    let millis = (ts_ns / 1_000_000) % 1000;
    format!("{hours:02}:{mins:02}:{secs:02}.{millis:03}")
}

fn draw_ui(f: &mut ratatui::Frame<'_>, state: &TuiState) {
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(10),
            Constraint::Length(1),
        ])
        .split(f.area());

    // Header bar
    let status = if state.paused {
        "PAUSED"
    } else if state.stream_ended {
        "ENDED"
    } else {
        "LIVE"
    };
    let status_color = if state.paused {
        Color::Yellow
    } else if state.stream_ended {
        Color::Gray
    } else {
        Color::Green
    };

    let sym_tabs: Vec<Span<'_>> = state
        .symbols
        .iter()
        .enumerate()
        .map(|(i, (_, name))| {
            if i == state.selected_idx {
                Span::styled(
                    format!(" [{name}] "),
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )
            } else {
                Span::styled(format!(" {name} "), Style::default().fg(Color::Gray))
            }
        })
        .collect();

    let mut header_spans = vec![
        Span::styled(
            format!(" {status} "),
            Style::default()
                .fg(Color::Black)
                .bg(status_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            "  {}  |  msgs: {}  |  rate: {:.0} msg/s  |  ",
            state.source_label, state.total_messages, state.msg_per_sec
        )),
    ];
    header_spans.extend(sym_tabs);

    let header = Paragraph::new(Line::from(header_spans)).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" itch-rs Live Market Terminal "),
    );
    f.render_widget(header, root[0]);

    // Main split: left = L2 Order Book, right = Microstructure + Tape
    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(root[1]);

    let right = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(10),
            Constraint::Length(3),
            Constraint::Min(6),
        ])
        .split(body[1]);

    if let Some((loc, sym_name)) = state.selected_symbol()
        && let Some(book) = state.books.l2(loc)
    {
        let bids: Vec<(Price4, u64)> = book.levels(Side::Buy).take(state.depth_levels).collect();
        let asks: Vec<(Price4, u64)> = book.levels(Side::Sell).take(state.depth_levels).collect();
        let max_sz = bids
            .iter()
            .chain(asks.iter())
            .map(|(_, s)| *s)
            .max()
            .unwrap_or(1)
            .max(1);

        let mut rows = Vec::with_capacity(state.depth_levels);
        for i in 0..state.depth_levels {
            let (bid_bar, bid_sz, bid_px) = if let Some((p, sz)) = bids.get(i) {
                let n = ((sz * 10) / max_sz).clamp(1, 10) as usize;
                (
                    "█".repeat(n),
                    format!("{sz:>8}"),
                    format!("{:>10.4}", p.as_decimal()),
                )
            } else {
                (String::new(), String::new(), String::new())
            };

            let (ask_px, ask_sz, ask_bar) = if let Some((p, sz)) = asks.get(i) {
                let n = ((sz * 10) / max_sz).clamp(1, 10) as usize;
                (
                    format!("{:>10.4}", p.as_decimal()),
                    format!("{sz:>8}"),
                    "█".repeat(n),
                )
            } else {
                (String::new(), String::new(), String::new())
            };

            rows.push(Row::new(vec![
                Cell::from(bid_bar).style(Style::default().fg(Color::Green)),
                Cell::from(bid_sz).style(Style::default().fg(Color::Green)),
                Cell::from(bid_px).style(
                    Style::default()
                        .fg(Color::LightGreen)
                        .add_modifier(Modifier::BOLD),
                ),
                Cell::from(ask_px).style(
                    Style::default()
                        .fg(Color::LightRed)
                        .add_modifier(Modifier::BOLD),
                ),
                Cell::from(ask_sz).style(Style::default().fg(Color::Red)),
                Cell::from(ask_bar).style(Style::default().fg(Color::Red)),
            ]));
        }

        let book_table = Table::new(
            rows,
            [
                Constraint::Length(10),
                Constraint::Length(9),
                Constraint::Length(11),
                Constraint::Length(11),
                Constraint::Length(9),
                Constraint::Length(10),
            ],
        )
        .header(
            Row::new(vec![
                "Bid Depth",
                "Bid Qty",
                "Bid Px",
                "Ask Px",
                "Ask Qty",
                "Ask Depth",
            ])
            .style(
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            ),
        )
        .block(Block::default().borders(Borders::ALL).title(format!(
            " L2 Order Book — {sym_name} (orders: {}) ",
            book.order_count()
        )));
        f.render_widget(book_table, body[0]);

        // Microstructure telemetry panel
        let m = BookMetrics::from_book(book);
        let obi5 = imbalance_depth(book, 5).unwrap_or(0.0);
        let bid_depth5 = depth_shares(book, Side::Buy, 5);
        let ask_depth5 = depth_shares(book, Side::Sell, 5);
        let vwap_stats = state.vwap.stats(loc);

        let lines = vec![
            Line::from(format!(
                "Mid Price:    {:>10}    Microprice: {:>10}",
                m.mid_price()
                    .map_or_else(|| "-".to_string(), |v| format!("${v:.4}")),
                m.microprice()
                    .map_or_else(|| "-".to_string(), |v| format!("${v:.4}")),
            )),
            Line::from(format!(
                "Spread:       {:>10}    Ticks:      {:>10}",
                m.spread()
                    .map_or_else(|| "-".to_string(), |v| format!("${v:.4}")),
                m.spread_ticks()
                    .map_or_else(|| "-".to_string(), |v| format!("{v}")),
            )),
            Line::from(format!(
                "Top OBI:      {:>+9.2}%    5-Lvl OBI:  {:>+9.2}%",
                m.imbalance_top().unwrap_or(0.0) * 100.0,
                obi5 * 100.0,
            )),
            Line::from(format!(
                "5-Lvl Depth:  {:>8} B   / {:>8} A",
                bid_depth5, ask_depth5
            )),
            Line::from(format!(
                "VWAP:         {:>10}    TWAP:       {:>10}",
                vwap_stats
                    .and_then(|s| s.vwap())
                    .map_or_else(|| "-".to_string(), |v| format!("${v:.4}")),
                vwap_stats.map_or_else(|| "-".to_string(), |s| format!("${:.4}", s.twap())),
            )),
            Line::from(format!(
                "Volume:       {:>10}    Trades:     {:>10}",
                vwap_stats.map_or(0, |s| s.volume),
                vwap_stats.map_or(0, |s| s.trade_count),
            )),
        ];
        let telemetry = Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!(" Microstructure — {sym_name} ")),
        );
        f.render_widget(telemetry, right[0]);

        // OBI Gauge (maps [-1.0, +1.0] -> [0%, 100%])
        let pct = (((obi5 + 1.0) * 50.0).clamp(0.0, 100.0)) as u16;
        let gauge_color = if obi5 >= 0.05 {
            Color::Green
        } else if obi5 <= -0.05 {
            Color::Red
        } else {
            Color::Yellow
        };
        let gauge = Gauge::default()
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" Order Book Imbalance (5-lvl) "),
            )
            .gauge_style(Style::default().fg(gauge_color))
            .percent(pct)
            .label(format!("Bid {:+.1}% Ask", obi5 * 100.0));
        f.render_widget(gauge, right[1]);
    } else {
        let waiting = Paragraph::new("Waiting for StockDirectory & order messages...").block(
            Block::default()
                .borders(Borders::ALL)
                .title(" L2 Order Book "),
        );
        f.render_widget(waiting, body[0]);
    }

    // Trade Tape
    let tape_rows: Vec<Row<'_>> = state
        .tape
        .iter()
        .take(20)
        .map(|t| {
            Row::new(vec![
                Cell::from(format_ts_et(t.ts_ns)).style(Style::default().fg(Color::DarkGray)),
                Cell::from(t.symbol.as_str()).style(Style::default().fg(Color::Cyan)),
                Cell::from(format!("{:>10.4}", t.price.as_decimal()))
                    .style(Style::default().fg(Color::White)),
                Cell::from(format!("{:>8}", t.shares)).style(Style::default().fg(Color::Yellow)),
            ])
        })
        .collect();
    let tape_table = Table::new(
        tape_rows,
        [
            Constraint::Length(13),
            Constraint::Length(8),
            Constraint::Length(11),
            Constraint::Length(9),
        ],
    )
    .header(
        Row::new(vec!["Time (ET)", "Symbol", "Price", "Shares"]).style(
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Live Trade Tape "),
    );
    f.render_widget(tape_table, right[2]);

    // Footer keybindings
    let footer =
        Paragraph::new(" [←/→ or Tab] Switch symbol   [Space] Pause/Resume   [q/Esc] Quit ")
            .style(Style::default().fg(Color::DarkGray));
    f.render_widget(footer, root[2]);
}
