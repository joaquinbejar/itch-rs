//! JSON serialization / deserialization round-trip tests for all
//! 20 ITCH 5.0 message variants when the `serde` feature is enabled.

#![cfg(feature = "serde")]

use itch_protocol::{
    AddOrder, AddOrderWithMpid, BrokenTrade, CrossTrade, EventCode, Header, IpoQuotingPeriodUpdate,
    MarketParticipantPosition, MatchNumber, Message, Mpid, MwcbDeclineLevel, MwcbStatus, Noii,
    OrderCancel, OrderDelete, OrderExecuted, OrderExecutedWithPrice, OrderReference, OrderReplace,
    Price4, Price8, RegShoRestriction, RetailPriceImprovement, Shares, Side, Stock, StockDirectory,
    StockLocate, StockTradingAction, SystemEvent, Timestamp, TrackingNumber, TradeNonCross,
};

fn sample_header() -> Header {
    Header {
        stock_locate: StockLocate::from_u16(42),
        tracking_number: TrackingNumber::from_u16(7),
        timestamp: Timestamp::from_u64(32_400_000_000_000),
    }
}

#[test]
fn test_serde_json_roundtrip_all_20_variants() {
    let header = sample_header();
    let messages = vec![
        Message::SystemEvent(SystemEvent {
            header,
            event_code: EventCode::StartOfMarketHours,
        }),
        Message::StockDirectory(StockDirectory {
            header,
            stock: Stock::new("AAPL"),
            ..StockDirectory::default()
        }),
        Message::StockTradingAction(StockTradingAction {
            header,
            stock: Stock::new("AAPL"),
            ..StockTradingAction::default()
        }),
        Message::RegShoRestriction(RegShoRestriction {
            header,
            stock: Stock::new("AAPL"),
            ..RegShoRestriction::default()
        }),
        Message::MarketParticipantPosition(MarketParticipantPosition {
            header,
            mpid: Mpid::new("NSDQ"),
            stock: Stock::new("AAPL"),
            ..MarketParticipantPosition::default()
        }),
        Message::MwcbDeclineLevel(MwcbDeclineLevel {
            header,
            level1: Price8::from_u64(100_000_000_000),
            level2: Price8::from_u64(200_000_000_000),
            level3: Price8::from_u64(300_000_000_000),
        }),
        Message::MwcbStatus(MwcbStatus {
            header,
            ..MwcbStatus::default()
        }),
        Message::IpoQuotingPeriodUpdate(IpoQuotingPeriodUpdate {
            header,
            stock: Stock::new("NEWI"),
            ..IpoQuotingPeriodUpdate::default()
        }),
        Message::AddOrder(AddOrder {
            header,
            order_ref: OrderReference::from_u64(1001),
            side: Side::Buy,
            shares: Shares::from_u32(500),
            stock: Stock::new("AAPL"),
            price: Price4::from_u32(1_925_000),
        }),
        Message::AddOrderWithMpid(AddOrderWithMpid {
            header,
            order_ref: OrderReference::from_u64(1002),
            side: Side::Sell,
            shares: Shares::from_u32(300),
            stock: Stock::new("AAPL"),
            price: Price4::from_u32(1_925_500),
            attribution: Mpid::new("NSDQ"),
        }),
        Message::OrderExecuted(OrderExecuted {
            header,
            order_ref: OrderReference::from_u64(1001),
            executed_shares: Shares::from_u32(100),
            match_number: MatchNumber::from_u64(9001),
        }),
        Message::OrderExecutedWithPrice(OrderExecutedWithPrice {
            header,
            order_ref: OrderReference::from_u64(1001),
            executed_shares: Shares::from_u32(100),
            match_number: MatchNumber::from_u64(9002),
            execution_price: Price4::from_u32(1_925_000),
            ..OrderExecutedWithPrice::default()
        }),
        Message::OrderCancel(OrderCancel {
            header,
            order_ref: OrderReference::from_u64(1001),
            cancelled_shares: Shares::from_u32(50),
        }),
        Message::OrderDelete(OrderDelete {
            header,
            order_ref: OrderReference::from_u64(1001),
        }),
        Message::OrderReplace(OrderReplace {
            header,
            original_order_ref: OrderReference::from_u64(1002),
            new_order_ref: OrderReference::from_u64(1003),
            shares: Shares::from_u32(250),
            price: Price4::from_u32(1_926_000),
        }),
        Message::TradeNonCross(TradeNonCross {
            header,
            order_ref: OrderReference::from_u64(0),
            side: Side::Buy,
            shares: Shares::from_u32(200),
            stock: Stock::new("MSFT"),
            price: Price4::from_u32(4_200_000),
            match_number: MatchNumber::from_u64(9003),
        }),
        Message::CrossTrade(CrossTrade {
            header,
            shares: 10_000,
            stock: Stock::new("AAPL"),
            cross_price: Price4::from_u32(1_925_000),
            match_number: MatchNumber::from_u64(9004),
            ..CrossTrade::default()
        }),
        Message::BrokenTrade(BrokenTrade {
            header,
            match_number: MatchNumber::from_u64(9003),
        }),
        Message::Noii(Noii {
            header,
            stock: Stock::new("AAPL"),
            ..Noii::default()
        }),
        Message::RetailPriceImprovement(RetailPriceImprovement {
            header,
            stock: Stock::new("AAPL"),
            ..RetailPriceImprovement::default()
        }),
    ];

    assert_eq!(messages.len(), 20);
    for msg in &messages {
        let json = serde_json::to_string(msg).expect("serialize to json");
        let decoded: Message = serde_json::from_str(&json).expect("deserialize from json");
        assert_eq!(msg, &decoded);
    }
}

#[test]
fn test_serde_json_human_readable_stock_and_tag() {
    let msg = Message::AddOrder(AddOrder {
        header: sample_header(),
        order_ref: OrderReference::from_u64(1001),
        side: Side::Buy,
        shares: Shares::from_u32(500),
        stock: Stock::new("AAPL"),
        price: Price4::from_u32(1_925_000),
    });
    let json = serde_json::to_string(&msg).expect("serialize");
    assert!(json.contains("\"type\":\"add_order\""), "got: {json}");
    assert!(json.contains("\"stock\":\"AAPL\""), "got: {json}");
    assert!(json.contains("\"side\":\"buy\""), "got: {json}");
}
