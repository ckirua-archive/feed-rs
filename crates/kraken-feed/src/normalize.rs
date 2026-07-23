use kraken_feed_ws::FuturesUpdate;
use kraken_types::{BookLevel, BookUpdate, FeedEvent, FixedPoint, MarketKey, TradeRecord, TradeUpdate};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum NormalizeError { #[error("update is not an object")] NotObject, #[error("missing {0}")] Missing(String), #[error("invalid {0}")] Invalid(&'static str), #[error("unsupported channel {0}")] Unsupported(String) }

pub fn normalize_json(value: &Value, received_at_ms: u64) -> Result<FeedEvent, NormalizeError> {
    let object=value.as_object().ok_or(NormalizeError::NotObject)?;
    let channel=object.get("channel").and_then(Value::as_str).or_else(||object.get("type").and_then(Value::as_str)).unwrap_or("").to_ascii_lowercase();
    let data=object.get("data").or_else(||object.get("result")).unwrap_or(value);
    let symbol=object.get("symbol").and_then(Value::as_str).or_else(||object.get("product_id").and_then(Value::as_str)).or_else(||data.get("symbol").and_then(Value::as_str)).or_else(||data.get("instrument").and_then(Value::as_str)).or_else(||data.get("product_id").and_then(Value::as_str)).or_else(||data.get("pair").and_then(Value::as_str));
    let symbol=symbol.ok_or_else(||NormalizeError::Missing("symbol".into()))?.to_owned();
    let kind=if channel.contains("trade") { "trade" } else if channel.contains("book") || channel.contains("depth") { "book" } else if channel.contains("ticker") || channel.contains("quote") { "ticker" } else if channel.contains("fund") { "funding" } else { channel.as_str() };
    match kind { "trade" => normalize_trade(&symbol,data,received_at_ms), "book" => normalize_book(&symbol,data,received_at_ms), "ticker" => normalize_ticker(&symbol,data,received_at_ms), "funding" => normalize_funding(&symbol,data,received_at_ms), _ => Err(NormalizeError::Unsupported(channel)) }
}
pub fn normalize_futures(value:&Value, received_at_ms:u64)->Result<FeedEvent,NormalizeError>{normalize_json(value,received_at_ms)}
pub fn normalize_spot(value:&Value, received_at_ms:u64)->Result<FeedEvent,NormalizeError>{normalize_json(value,received_at_ms)}
/// Converts a decoded futures websocket update into the feed's typed event model.
/// Protocol acknowledgements, heartbeats, and unknown feeds are control traffic.
pub fn normalize_futures_update(update: &FuturesUpdate) -> Result<Option<FeedEvent>, NormalizeError> {
    let event = match update {
        FuturesUpdate::Book(v) => FeedEvent::BookUpdate(BookUpdate {
            market: MarketKey::future(v.product_id.clone()),
            bids: typed_levels(&v.bids)?,
            asks: typed_levels(&v.asks)?,
            sequence: v.sequence,
            exchange_ts_ms: v.timestamp_ms,
            received_at_ms: v.received_at_ms,
        }),
        FuturesUpdate::Trade(v) => FeedEvent::Trades(TradeUpdate {
            market: MarketKey::future(v.product_id.clone()),
            trades: v.trades.iter().map(|trade| {
                Ok(TradeRecord {
                    trade_id: trade.trade_id.clone(),
                    price: fp(trade.price)?,
                    quantity: fp(trade.quantity)?,
                    side: trade.side.clone(),
                    exchange_ts_ms: trade.timestamp_ms,
                })
            }).collect::<Result<Vec<_>, NormalizeError>>()?,
            exchange_ts_ms: v.trades.iter().find_map(|trade| trade.timestamp_ms),
            received_at_ms: v.received_at_ms,
        }),
        FuturesUpdate::Ticker(v) => FeedEvent::Book {
            symbol: v.product_id.clone(),
            bids: v.bid.iter().copied().map(|value| (value, 0.0)).collect(),
            asks: v.ask.iter().copied().map(|value| (value, 0.0)).collect(),
            timestamp_ms: v.timestamp_ms.unwrap_or(v.received_at_ms),
        },
        FuturesUpdate::Funding(v) => FeedEvent::Trade {
            symbol: v.product_id.clone(),
            price: v.funding_rate.ok_or(NormalizeError::Missing("funding_rate".into()))?,
            quantity: 0.0,
            timestamp_ms: v.timestamp_ms.unwrap_or(v.received_at_ms),
        },
        FuturesUpdate::MarkPrice(v) => FeedEvent::Trade {
            symbol: v.product_id.clone(),
            price: v.mark_price,
            quantity: 0.0,
            timestamp_ms: v.timestamp_ms.unwrap_or(v.received_at_ms),
        },
        FuturesUpdate::Subscription(_) | FuturesUpdate::Heartbeat | FuturesUpdate::Unknown { .. } => return Ok(None),
    };
    Ok(Some(event))
}

fn typed_levels(levels: &[kraken_feed_ws::FuturesBookLevel]) -> Result<Vec<BookLevel>, NormalizeError> {
    levels.iter().map(|level| Ok(BookLevel { price: fp(level.price)?, quantity: fp(level.quantity)? })).collect()
}
fn fp(v:f64)->Result<FixedPoint,NormalizeError>{FixedPoint::parse(&v.to_string()).map_err(|_|NormalizeError::Invalid("number"))}
fn normalize_trade(symbol:&str,data:&Value,received:u64)->Result<FeedEvent,NormalizeError>{ let rows=data.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(data)); let mut trades=Vec::with_capacity(rows.len()); let mut exchange=None; for row in rows { let o=row.as_object().ok_or(NormalizeError::Invalid("trade"))?; let price=num(o,&["price","p"])?; let quantity=num(o,&["qty","quantity","volume","q"])?; let side=strv(o,&["side","s"]); let trade_id=strv(o,&["trade_id","tradeId","id"]); exchange=exchange.or_else(||timestamp(o)); trades.push(TradeRecord{trade_id,price:fp(price)?,quantity:fp(quantity)?,side,exchange_ts_ms:timestamp(o)}); } Ok(FeedEvent::Trades(TradeUpdate{market:market_key(symbol),trades,exchange_ts_ms:exchange,received_at_ms:received})) }
fn normalize_book(symbol:&str,data:&Value,received:u64)->Result<FeedEvent,NormalizeError>{ let o=data.as_object().ok_or(NormalizeError::Invalid("book"))?; let bids=levels(o.get("bids").or_else(||o.get("bid")).unwrap_or(&Value::Null))?; let asks=levels(o.get("asks").or_else(||o.get("ask")).unwrap_or(&Value::Null))?; Ok(FeedEvent::BookUpdate(BookUpdate{market:market_key(symbol),bids,asks,sequence:uint(o,&["sequence","seq","lastUpdateId"]),exchange_ts_ms:timestamp(o),received_at_ms:received})) }
fn market_key(symbol:&str)->MarketKey { if symbol.contains('/') || symbol.contains('-') && !symbol.starts_with("PF_") && !symbol.starts_with("PI_") { MarketKey::spot(symbol) } else { MarketKey::future(symbol) } }
fn normalize_ticker(symbol:&str,data:&Value,received:u64)->Result<FeedEvent,NormalizeError>{ let o=data.as_object().ok_or(NormalizeError::Invalid("ticker"))?; let bid=num(o,&["bid","best_bid","b"]).ok(); let ask=num(o,&["ask","best_ask","a"]).ok(); Ok(FeedEvent::Book{symbol:symbol.into(),bids:bid.map(|v|vec![(v,0.0)]).unwrap_or_default(),asks:ask.map(|v|vec![(v,0.0)]).unwrap_or_default(),timestamp_ms:received}) }
fn normalize_funding(symbol:&str,data:&Value,received:u64)->Result<FeedEvent,NormalizeError>{ let o=data.as_object().ok_or(NormalizeError::Invalid("funding"))?; let rate=num(o,&["fundingRate","funding_rate","rate","f"])?; Ok(FeedEvent::Trade{symbol:symbol.into(),price:rate,quantity:0.0,timestamp_ms:timestamp(o).unwrap_or(received)}) }
fn levels(v:&Value)->Result<Vec<BookLevel>,NormalizeError>{ let rows=v.as_array().ok_or(NormalizeError::Invalid("book levels"))?; rows.iter().map(|r| { if let Some(a)=r.as_array(){ if a.len()<2{return Err(NormalizeError::Invalid("book level"))}; Ok(BookLevel{price:fp(num_value(&a[0])?)?,quantity:fp(num_value(&a[1])?)?}) } else { let o=r.as_object().ok_or(NormalizeError::Invalid("book level"))?; Ok(BookLevel{price:fp(num(o,&["price","p"])?)?,quantity:fp(num(o,&["qty","quantity","q","volume"])?)?}) } }).collect() }
fn num(o:&serde_json::Map<String,Value>,keys:&[&str])->Result<f64,NormalizeError>{ keys.iter().find_map(|k|o.get(*k)).map(num_value).transpose()?.ok_or_else(||NormalizeError::Missing(keys[0].into())) }
fn num_value(v:&Value)->Result<f64,NormalizeError>{v.as_f64().or_else(||v.as_str().and_then(|s|s.parse().ok())).ok_or(NormalizeError::Invalid("number"))}
fn uint(o:&serde_json::Map<String,Value>,keys:&[&str])->Option<u64>{keys.iter().find_map(|k|o.get(*k)).and_then(|v|v.as_u64().or_else(||v.as_str().and_then(|s|s.parse().ok())))}
fn timestamp(o:&serde_json::Map<String,Value>)->Option<u64>{uint(o,&["timestamp_ms","timestamp","time","ts"]).map(|v|if v<10_000_000_000{v.saturating_mul(1000)}else{v})}
fn strv(o:&serde_json::Map<String,Value>,keys:&[&str])->Option<String>{keys.iter().find_map(|k|o.get(*k).and_then(Value::as_str).map(str::to_owned))}
