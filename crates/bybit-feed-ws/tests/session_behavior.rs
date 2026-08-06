//! Offline subscription-session behavior: batching, req_id acknowledgement,
//! rejection handling, and reconnect resubscription. No network is used.

use bybit_feed_ws::{
    encode_subscribe, encode_unsubscribe, MockTransport, SessionError, SessionEvent,
    SubscriptionSession, TransportError, MAX_TOPICS_PER_REQUEST,
};
use bybit_types::{FeedChannel, MarketKey, SubscriptionKey};

fn key(symbol: &str, channel: FeedChannel) -> SubscriptionKey {
    SubscriptionKey::new(MarketKey::linear(symbol), channel)
}

fn request_json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("requests are valid JSON")
}

#[test]
fn subscribe_requests_are_tagged_and_batched_within_the_arg_cap() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    let desired = (0..12)
        .flat_map(|index| {
            [FeedChannel::Trades, FeedChannel::Ticker]
                .into_iter()
                .map(move |channel| key(&format!("SYM{index}USDT"), channel))
        })
        .collect::<Vec<_>>();
    session.set_desired(desired.clone());
    let report = session.refresh().unwrap();
    assert_eq!(report.subscribed.len(), 24);

    let messages = session.transport_mut().take_messages();
    // 24 topics chunked at the spot-stream cap of 10 args per request.
    assert_eq!(messages.len(), 3);
    for (index, message) in messages.iter().enumerate() {
        let value = request_json(message);
        assert_eq!(value["op"], "subscribe");
        assert_eq!(value["req_id"], format!("req-{index}"));
        let args = value["args"].as_array().unwrap();
        assert!(args.len() <= MAX_TOPICS_PER_REQUEST);
        for arg in args {
            let topic = arg.as_str().unwrap();
            assert!(topic.starts_with("publicTrade.") || topic.starts_with("tickers."));
        }
    }

    // Nothing is re-sent while the requests are in flight.
    assert!(session.refresh().unwrap().is_empty());
    assert!(session.transport().messages().is_empty());
}

#[test]
fn acknowledgements_match_requests_by_req_id() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    session.set_desired([
        key("BTCUSDT", FeedChannel::Trades),
        key("BTCUSDT", FeedChannel::Ticker),
    ]);
    session.refresh().unwrap();

    // An ack for an unknown req_id is ignored.
    let event = session
        .handle_message(r#"{"op":"subscribe","success":true,"req_id":"mystery"}"#)
        .unwrap();
    assert_eq!(event, SessionEvent::Ignored);
    assert!(session.acknowledged().is_empty());

    let event = session
        .handle_message(r#"{"op":"subscribe","success":true,"req_id":"req-0","conn_id":"c"}"#)
        .unwrap();
    let SessionEvent::Acknowledged(keys) = event else {
        panic!("expected acknowledgement")
    };
    assert_eq!(keys.len(), 2);
    assert_eq!(session.acknowledged().len(), 2);
    assert!(session.state().pending_subscribe().is_empty());

    // Data frames and pongs are not subscription control traffic.
    assert_eq!(
        session
            .handle_message(r#"{"topic":"publicTrade.BTCUSDT","data":[{"p":"1","v":"1"}]}"#)
            .unwrap(),
        SessionEvent::Ignored
    );
    assert_eq!(
        session.handle_message(r#"{"op":"pong"}"#).unwrap(),
        SessionEvent::Ignored
    );
}

#[test]
fn rejections_are_recorded_and_not_retried_until_cleared() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    let trades = key("BTCUSDT", FeedChannel::Trades);
    session.set_desired([trades.clone()]);
    session.refresh().unwrap();
    let event = session
        .handle_message(
            r#"{"op":"subscribe","success":false,"req_id":"req-0","ret_msg":"error:handler not found"}"#,
        )
        .unwrap();
    assert_eq!(
        event,
        SessionEvent::Rejected {
            keys: vec![trades.clone()],
            reason: "error:handler not found".to_owned()
        }
    );
    assert_eq!(session.rejected().len(), 1);

    // The rejected key is quarantined from automatic retry...
    session.transport_mut().take_messages();
    assert!(session.refresh().unwrap().is_empty());
    assert!(session.transport().messages().is_empty());

    // ...until explicitly retried.
    assert!(session.retry_rejected(&trades));
    let report = session.refresh().unwrap();
    assert_eq!(report.subscribed, vec![trades]);
}

#[test]
fn reconnect_clears_transport_state_and_resubscribes_everything() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    session.set_desired([
        key("BTCUSDT", FeedChannel::Trades),
        key("ETHUSDT", FeedChannel::Ticker),
    ]);
    session.refresh().unwrap();
    session
        .handle_message(r#"{"op":"subscribe","success":true,"req_id":"req-0"}"#)
        .unwrap();
    assert_eq!(session.acknowledged().len(), 2);
    session.transport_mut().take_messages();

    session.on_disconnect();
    assert!(session.acknowledged().is_empty());
    let report = session.resubscribe().unwrap();
    assert_eq!(report.subscribed.len(), 2);
    let messages = session.transport_mut().take_messages();
    assert_eq!(messages.len(), 1);
    // Fresh connections restart request tagging from a clean in-flight map.
    assert_eq!(request_json(&messages[0])["op"], "subscribe");
}

#[test]
fn unsubscribe_is_sent_for_markets_leaving_the_universe() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    let stay = key("BTCUSDT", FeedChannel::Trades);
    let leave = key("DOOMEDUSDT", FeedChannel::Trades);
    session.set_desired([stay.clone(), leave.clone()]);
    session.refresh().unwrap();
    session
        .handle_message(r#"{"op":"subscribe","success":true,"req_id":"req-0"}"#)
        .unwrap();
    session.transport_mut().take_messages();

    session.set_desired([stay.clone()]);
    let report = session.refresh().unwrap();
    assert_eq!(report.unsubscribed, vec![leave.clone()]);
    let messages = session.transport_mut().take_messages();
    assert_eq!(messages.len(), 1);
    let value = request_json(&messages[0]);
    assert_eq!(value["op"], "unsubscribe");
    assert_eq!(value["args"][0], "publicTrade.DOOMEDUSDT");
    session
        .handle_message(r#"{"op":"unsubscribe","success":true,"req_id":"req-1"}"#)
        .unwrap();
    assert_eq!(
        session.acknowledged().iter().collect::<Vec<_>>(),
        vec![&stay]
    );
}

#[test]
fn transport_failures_and_empty_requests_are_errors() {
    let mut session = SubscriptionSession::new(MockTransport::new());
    session.set_desired([key("BTCUSDT", FeedChannel::Trades)]);
    session
        .transport_mut()
        .fail_next(TransportError::Failed("socket reset".into()));
    assert!(matches!(
        session.refresh().unwrap_err(),
        SessionError::Transport(TransportError::Failed(_))
    ));

    assert!(encode_subscribe(Some("req-0"), &[]).is_err());
    assert!(encode_unsubscribe(Some("req-0"), &[" ".to_owned()]).is_err());
    let encoded = encode_subscribe(None, &["publicTrade.BTCUSDT".to_owned()]).unwrap();
    let value = request_json(&encoded);
    assert_eq!(value["op"], "subscribe");
    assert!(value.get("req_id").is_none());
}
