use kraken_feed_ws::{
    decode_futures_message, decode_spot_v2_message, encode_futures_subscribe,
    encode_futures_unsubscribe, FuturesBookUpdate, FuturesFeed, FuturesSubscription,
    FuturesTickerUpdate, FuturesTradeUpdate, FuturesUpdate, FuturesWsConfig, FuturesWsSession,
    MockTransport, ReconnectConfig, SessionEvent, SpotFeed, SpotSubscription, SpotUpdate,
    SpotWsV2Config, SpotWsV2Session, SubscriptionSession,
};
use futures_util::{SinkExt, StreamExt};
use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use kraken_types::{FeedChannel, MarketKey, MetadataSymbol, SubscriptionKey, SymbolRegistry};
use serde_json::Value;

#[test]
fn futures_subscribe_payloads_are_typed() {
    let subscription = FuturesSubscription::new(FuturesFeed::Book, ["PF_XBTUSD"]).unwrap();
    let subscribe: Value = serde_json::from_str(&encode_futures_subscribe(&subscription).unwrap()).unwrap();
    assert_eq!(subscribe["event"], "subscribe");
    assert_eq!(subscribe["feed"], "book");
    assert_eq!(subscribe["product_ids"][0], "PF_XBTUSD");
    let unsubscribe: Value = serde_json::from_str(&encode_futures_unsubscribe(&subscription).unwrap()).unwrap();
    assert_eq!(unsubscribe["event"], "unsubscribe");
}

#[test]
fn decode_pf_and_pi_common_futures_shapes() {
    let book = decode_futures_message(r#"{"feed":"book_snapshot","product_id":"PF_XBTUSD","seq":7,"bids":[{"price":"100","qty":"2"}],"asks":[["101","3"]]}"#, 10).unwrap();
    assert!(matches!(book, FuturesUpdate::Book(FuturesBookUpdate { ref product_id, snapshot: true, sequence: Some(7), .. }) if product_id == "PF_XBTUSD"));
    let trade = decode_futures_message(r#"{"feed":"trade","product_id":"PI_XBTUSD","price":"100.5","qty":"0.25","side":"buy","time":42}"#, 11).unwrap();
    assert!(matches!(trade, FuturesUpdate::Trade(FuturesTradeUpdate { ref product_id, trades, .. }) if product_id == "PI_XBTUSD" && trades[0].price == 100.5));
    let ticker = decode_futures_message(r#"{"feed":"ticker","product_id":"PF_XBTUSD","bid":"99","ask":101,"last":"100","volume":"4","change_pct":"1.2"}"#, 12).unwrap();
    assert!(matches!(ticker, FuturesUpdate::Ticker(FuturesTickerUpdate { ref product_id, bid: Some(99.0), ask: Some(101.0), .. }) if product_id == "PF_XBTUSD"));
}

#[test]
fn malformed_messages_fail_closed() {
    assert!(decode_futures_message("not-json", 0).is_err());
    assert!(decode_futures_message(r#"{"feed":"book","product_id":"PI_XBTUSD","bids":[{"price":"bad","qty":"1"}]}"#, 0).is_err());
    assert!(decode_futures_message(r#"{"feed":"trade","product_id":"PI_XBTUSD"}"#, 0).is_err());
}

#[test]
fn spot_status_updates_are_control_messages() {
    let update = decode_spot_v2_message(r#"{"channel":"status","type":"update","data":[{"system":"online"}]}"#).unwrap();
    assert!(matches!(update, SpotUpdate::Unknown(_)));
}

#[test]
fn futures_transport_disconnect_is_retryable() {
    let registry = SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.transport_mut().fail_next(kraken_feed_ws::TransportError::Closed);
    assert!(matches!(
        session.refresh(),
        Err(kraken_feed_ws::SessionError::Transport(kraken_feed_ws::TransportError::Closed))
    ));
    assert!(session.transport().messages().is_empty());
    assert_eq!(session.refresh().unwrap().subscribed.len(), 4);
}

#[test]
fn futures_reconnect_clears_acknowledgements_and_resubscribes() {
    let registry = SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.refresh().unwrap();
    for key in session.desired().iter().cloned().collect::<Vec<_>>() {
        let feed = match key.channel {
            FeedChannel::Book => "book",
            FeedChannel::Trades => "trade",
            FeedChannel::Ticker => "ticker",
            FeedChannel::Funding => "funding_rate",
        };
        let ack = format!(r#"{{"event":"subscribed","feed":"{feed}","product_ids":["PF_XBTUSD"]}}"#);
        assert!(matches!(session.handle_message(&ack).unwrap(), SessionEvent::Acknowledged(_)));
    }
    assert!(session.acknowledged().len() == session.desired().len());
    session.prepare_reconnect();
    assert!(session.acknowledged().is_empty());
    assert_eq!(session.refresh().unwrap().subscribed.len(), 4);
}

#[test]
fn subscription_rejection_is_recorded_and_explicitly_retryable() {
    let registry = SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    let key = SubscriptionKey::new(MarketKey::future("PF_XBTUSD"), FeedChannel::Book);
    session.refresh().unwrap();
    let event = session.handle_message(
        r#"{"event":"error","feed":"book","product_ids":["PF_XBTUSD"],"message":"permission denied"}"#,
    ).unwrap();
    assert_eq!(
        event,
        SessionEvent::Rejected { key: key.clone(), reason: "permission denied".into() }
    );
    assert_eq!(session.rejected().get(&key).map(String::as_str), Some("permission denied"));
    assert!(session.refresh().unwrap().is_empty());
    assert!(session.retry_rejected(&key));
    assert_eq!(session.refresh().unwrap().subscribed, vec![key]);
}

#[test]
fn subscription_response_malformed_json_fails_closed() {
    let registry = SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.refresh().unwrap();
    assert!(matches!(session.handle_message("{"), Err(kraken_feed_ws::SessionError::Json(_))));
}

#[tokio::test]
async fn spot_connect_failure_then_reconnect_resubscribes() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        drop(first);
        let (second, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(second).await.unwrap();
        let message = socket.next().await.unwrap().unwrap();
        let Message::Text(text) = message else { panic!("expected spot subscription") };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["method"], "subscribe");
        assert_eq!(value["params"]["channel"], "book");
        assert_eq!(value["params"]["symbol"][0], "XBT/USD");
    });
    let config = SpotWsV2Config::new(format!("ws://ws.kraken.com@{address}")).unwrap();
    let session = kraken_feed_ws::SpotWsV2Session::new(config).unwrap();
    assert!(session.connect().await.is_err());
    let mut connection = session.connect().await.unwrap();
    let subscription = kraken_feed_ws::SpotSubscription::new(
        kraken_feed_ws::SpotFeed::Book,
        ["XBT/USD"],
    ).unwrap();
    connection.send_subscription(&subscription).await.unwrap();
    connection.close().await.unwrap();
    server.await.unwrap();
}

#[test]
fn desired_set_reconciles_and_resubscribes_offline() {
    let first = SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap();
    let second = SymbolRegistry::from_metadata([MetadataSymbol::future("PI_XBTUSD", "futures_inverse")]).unwrap();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &first);
    let report = session.refresh().unwrap();
    assert_eq!(report.subscribed.len(), 4);
    let first_subscribe = session.transport().messages().to_vec();
    assert_eq!(first_subscribe.len(), 4);
    for key in session.desired().iter().cloned().collect::<Vec<_>>() {
        let feed = match key.channel { FeedChannel::Book => "book", FeedChannel::Trades => "trade", FeedChannel::Ticker => "ticker", FeedChannel::Funding => "funding_rate" };
        let ack = format!(r#"{{"event":"subscribed","feed":"{feed}","product_ids":["PF_XBTUSD"]}}"#);
        assert!(matches!(session.handle_message(&ack).unwrap(), SessionEvent::Acknowledged(_)));
    }
    session.reconcile(&second);
    let report = session.refresh().unwrap();
    assert_eq!(report.unsubscribed.len(), 4);
    assert_eq!(report.subscribed.len(), 4);
}

#[test]
fn public_config_defaults_are_explicit_and_spot_is_unauthenticated() {
    assert_eq!(FuturesWsConfig::default().endpoint.as_str(), "wss://futures.kraken.com/ws/v1");
    assert_eq!(SpotWsV2Config::default().endpoint.as_str(), "wss://ws.kraken.com/v2");
    assert!(MarketKey::spot("XBT/USD").is_spot());
}

#[tokio::test]
async fn futures_run_reconnects_after_read_reset_and_resubscribes() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        let mut first = accept_async(first).await.unwrap();
        assert!(matches!(first.next().await.unwrap().unwrap(), Message::Text(_)));
        first.get_mut().set_zero_linger().unwrap();
        drop(first);

        let (second, _) = listener.accept().await.unwrap();
        let mut second = accept_async(second).await.unwrap();
        let Message::Text(text) = second.next().await.unwrap().unwrap() else {
            panic!("expected futures subscription");
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["event"], "subscribe");
        assert_eq!(value["feed"], "book");
        second.send(Message::Text(
            r#"{"feed":"trade","product_id":"PF_XBTUSD","price":"100","qty":"1","side":"buy","time":42}"#.into(),
        )).await.unwrap();
    });

    let config = FuturesWsConfig::new(format!("ws://futures.kraken.com@{address}"))
        .unwrap()
        .with_reconnect(ReconnectConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        }).unwrap();
    let mut session = FuturesWsSession::new(config).unwrap();
    session.set_desired([SubscriptionKey::new(MarketKey::future("PF_XBTUSD"), FeedChannel::Book)]);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let updates = Arc::new(AtomicUsize::new(0));
    let callback_updates = updates.clone();
    let result = session.run(shutdown_rx, move |_update| {
        let shutdown_tx = shutdown_tx.clone();
        let updates = callback_updates.clone();
        async move {
            updates.fetch_add(1, Ordering::SeqCst);
            let _ = shutdown_tx.send(true);
        }
    }).await;

    assert!(result.is_ok());
    assert_eq!(updates.load(Ordering::SeqCst), 1);
    server.await.unwrap();
}

#[tokio::test]
async fn spot_run_reconnects_after_read_reset_and_resubscribes() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        let mut first = accept_async(first).await.unwrap();
        assert!(matches!(first.next().await.unwrap().unwrap(), Message::Text(_)));
        first.get_mut().set_zero_linger().unwrap();
        drop(first);

        let (second, _) = listener.accept().await.unwrap();
        let mut second = accept_async(second).await.unwrap();
        let Message::Text(text) = second.next().await.unwrap().unwrap() else {
            panic!("expected spot subscription");
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["method"], "subscribe");
        assert_eq!(value["params"]["channel"], "book");
        assert_eq!(value["params"]["symbol"][0], "XBT/USD");
        second.send(Message::Text(
            r#"{"channel":"book","type":"snapshot","data":[]}"#.into(),
        )).await.unwrap();
    });

    let config = SpotWsV2Config::new(format!("ws://ws.kraken.com@{address}"))
        .unwrap()
        .with_reconnect(ReconnectConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        }).unwrap();
    let session = SpotWsV2Session::new(config).unwrap();
    let subscriptions = vec![SpotSubscription::new(SpotFeed::Book, ["XBT/USD"]).unwrap()];
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let updates = Arc::new(AtomicUsize::new(0));
    let callback_updates = updates.clone();
    let result = session.run(subscriptions, shutdown_rx, move |_update| {
        let shutdown_tx = shutdown_tx.clone();
        let updates = callback_updates.clone();
        async move {
            updates.fetch_add(1, Ordering::SeqCst);
            let _ = shutdown_tx.send(true);
        }
    }).await;

    assert!(result.is_ok());
    assert_eq!(updates.load(Ordering::SeqCst), 1);
    server.await.unwrap();
}
