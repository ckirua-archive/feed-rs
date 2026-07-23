use deribit_feed_ws::{deribit_channel, encode_subscription_request, MockTransport, SessionEvent, SubscriptionSession};
use deribit_types::{FeedChannel, MarketKey, MetadataSymbol, QuoteCurrency, SubscriptionKey, SymbolRegistry};
use serde_json::json;

fn registry(include_extra: bool) -> SymbolRegistry {
    let mut symbols = vec![
        MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 1),
        MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 1),
    ];
    if include_extra {
        symbols.push(MetadataSymbol::future(
            "BTC-25SEP26",
            QuoteCurrency::Usd,
            123,
            0,
            1,
        ));
    }
    SymbolRegistry::from_metadata(symbols).expect("complete test registry")
}

fn response(method: &str, channel: &str) -> String {
    json!({
        "channel": "subscriptionResponse",
        "data": {
            "method": method,
            "subscription": channel,
            "status": "ok"
        }
    })
    .to_string()
}

#[test]
fn session_emits_deribit_book_and_trades_channels() {
    let registry = registry(true);
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let messages = session.transport().messages();
    assert!(messages.iter().any(|message| message.contains("book.BTC-PERPETUAL.none.10.100ms")));
    assert!(messages.iter().any(|message| message.contains("trades.BTC_USDC.100ms")));
    assert!(messages.iter().any(|message| message.contains("ticker.BTC-25SEP26.100ms")));
    assert!(messages
        .iter()
        .any(|message| message.contains("deribit_volatility_index.btc_usd")));
    assert!(messages
        .iter()
        .any(|message| message.contains("deribit_volatility_index.btc_usdc")));
    assert!(messages
        .iter()
        .any(|message| message.contains("perpetual.BTC-PERPETUAL.100ms")));
    assert!(messages
        .iter()
        .any(|message| message.contains("instrument.state.option.BTC")));
    assert!(messages
        .iter()
        .any(|message| message.contains("deribit_price_index.btc_usd")));
    assert!(messages
        .iter()
        .any(|message| message.contains("deribit_price_index.btc_usdt")));
    assert!(messages
        .iter()
        .any(|message| message.contains("estimated_expiration_price.btc_usd")));
}

#[test]
fn acknowledgement_requires_exact_market_and_channel_identity() {
    let registry = registry(true);
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let perp_book = SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book);
    let extra_trades = SubscriptionKey::market(
        MarketKey::future("BTC-25SEP26", QuoteCurrency::Usd),
        FeedChannel::Trades,
    );
    let event = session
        .handle_message(&response("subscribe", "book.BTC-PERPETUAL.none.10.100ms"))
        .expect("handle book acknowledgement");
    assert_eq!(event, SessionEvent::Acknowledged(perp_book.clone()));
    assert!(session.acknowledged().contains(&perp_book));
    assert!(!session.acknowledged().contains(&extra_trades));
}

#[test]
fn disconnect_clears_acknowledgements_but_resubscribe_retains_desired_state() {
    let registry = registry(false);
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");
    let perp_book = SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book);
    session
        .handle_message(&response("subscribe", "book.BTC-PERPETUAL.none.10.100ms"))
        .expect("handle acknowledgement");
    let desired_before = session.desired().clone();
    assert!(session.acknowledged().contains(&perp_book));

    session.prepare_reconnect();
    assert_eq!(session.desired(), &desired_before);
    assert!(session.acknowledged().is_empty());
    assert!(session.pending_subscriptions().contains(&perp_book));

    session.transport_mut().take_messages();
    let report = session.resubscribe().expect("resubscribe after disconnect");
    assert!(report.subscribed.contains(&perp_book));
    assert_eq!(report.unsubscribed.len(), 0);
    assert_eq!(session.desired(), &desired_before);
}

#[test]
fn initial_desired_set_has_three_channels_per_symbol() {
    let registry = registry(true);
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);

    let report = session
        .initial_full_subscribe()
        .expect("initial subscription set should send");
    // 3 instruments × book/trades/ticker + 1 perpetual + 2 DVOL + 4 price + 1 expiry + 5 instrument.state
    assert_eq!(session.desired().len(), 22);
    assert_eq!(report.subscribed.len(), 22);
    assert_eq!(session.pending_subscriptions().len(), 22);
}

#[test]
fn encode_subscription_request_uses_public_subscribe_json_rpc() {
    let key = SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book);
    let request = encode_subscription_request(&key).expect("request should encode");
    let value: serde_json::Value = serde_json::from_str(&request).expect("valid JSON");
    assert_eq!(value["method"], "public/subscribe");
    assert_eq!(
        value["params"]["channels"],
        json!([deribit_channel(&key).expect("channel")])
    );
}
