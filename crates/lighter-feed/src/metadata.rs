//! Market discovery from the documented `GET /api/v1/orderBooks` endpoint
//! (https://apidocs.lighter.xyz/reference/orderbooks). Tests use fixture
//! transports; the live client is only constructed behind `LIGHTER_FEED_LIVE`.

use lighter_types::{MarketId, MarketKey, MarketKind, MetadataSymbol, SymbolRegistry};
use serde_json::{Map, Value};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use thiserror::Error;

pub type BoxRestFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, DiscoveryError>> + Send + 'a>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestRequest { OrderBooks }

#[derive(Debug, Error, Clone, PartialEq)]
pub enum DiscoveryError {
    #[error("REST transport failed: {0}")] Transport(String),
    #[error("invalid response: {0}")] Malformed(String),
    #[error("HTTP status {status}: {body}")] HttpStatus { status: u16, body: String },
    #[error("registry error: {0}")] Registry(String),
    #[error("missing fixture response for {0:?}")] MissingFixture(RestRequest),
}

pub trait RestTransport: Send + Sync + 'static {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a>;
}

#[derive(Clone)]
pub struct LighterRestClient { url: Arc<str>, client: reqwest::Client }

impl LighterRestClient {
    pub fn new(url: impl Into<String>) -> Result<Self, DiscoveryError> {
        let url = url.into();
        reqwest::Url::parse(&url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        Ok(Self { url: Arc::from(url), client })
    }
}

impl RestTransport for LighterRestClient {
    fn request<'a>(&'a self, _request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            let response = self
                .client
                .get(self.url.to_string())
                .send()
                .await
                .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
            let status = response.status();
            let body = response.text().await.map_err(|e| DiscoveryError::Transport(e.to_string()))?;
            if !status.is_success() {
                return Err(DiscoveryError::HttpStatus {
                    status: status.as_u16(),
                    body: body.chars().take(512).collect(),
                });
            }
            serde_json::from_str(&body).map_err(|e| DiscoveryError::Malformed(e.to_string()))
        })
    }
}

#[derive(Clone, Debug)]
pub struct DiscoveryFixtures { pub order_books: Value }
impl DiscoveryFixtures {
    pub fn new(order_books: Value) -> Self { Self { order_books } }
    pub fn transport(self) -> FixtureTransport { FixtureTransport { fixtures: Arc::new(self) } }
}

#[derive(Clone)]
pub struct FixtureTransport { fixtures: Arc<DiscoveryFixtures> }
impl RestTransport for FixtureTransport {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            match request { RestRequest::OrderBooks => Ok(self.fixtures.order_books.clone()) }
        })
    }
}

pub struct MetadataDiscovery<T> {
    transport: T,
    /// Hard launch cap applied after deterministic market-index ordering.
    pub max_symbols: usize,
}

impl MetadataDiscovery<FixtureTransport> {
    pub fn from_fixtures(fixtures: DiscoveryFixtures) -> Self { Self::from_transport(fixtures.transport()) }
}

impl<T: RestTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self {
        Self { transport, max_symbols: crate::config::DEFAULT_MAX_SYMBOLS }
    }
    pub fn with_max_symbols(mut self, max_symbols: usize) -> Self {
        self.max_symbols = max_symbols;
        self
    }

    pub async fn discover(&self) -> Result<SymbolRegistry, DiscoveryError> {
        let value = self.transport.request(RestRequest::OrderBooks).await?;
        let markets = parse_order_books(&value)?;
        let capped = cap_markets(markets, self.max_symbols);
        SymbolRegistry::from_metadata(capped).map_err(|e| DiscoveryError::Registry(e.to_string()))
    }

    pub async fn refresh(
        &self,
        previous: Option<&SymbolRegistry>,
    ) -> Result<(SymbolRegistry, lighter_types::FeedEvent), DiscoveryError> {
        let value = self.transport.request(RestRequest::OrderBooks).await?;
        let markets = parse_order_books(&value)?;
        let capped = cap_markets(markets, self.max_symbols);
        let registry = SymbolRegistry::from_metadata_with_previous(capped, previous)
            .map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        let received_at_ms = now_ms();
        let event = match previous {
            Some(old) => lighter_types::FeedEvent::SymbolsDiff {
                diff: SymbolRegistry::diff(old, &registry),
                received_at_ms,
            },
            None => lighter_types::FeedEvent::SymbolsSnapshot { snapshot: registry.snapshot(), received_at_ms },
        };
        Ok((registry, event))
    }
}

/// Deterministic launch selection: sort by market index, keep the first
/// `max_symbols` active markets.
pub fn cap_markets(mut markets: Vec<MetadataSymbol>, max_symbols: usize) -> Vec<MetadataSymbol> {
    markets.retain(|market| market.active);
    markets.sort_by_key(|market| market.market_id);
    markets.truncate(max_symbols);
    markets
}

/// Parse the documented `orderBooks` response: `{"code":200,"order_books":[...]}`
/// with rows carrying `symbol`, `market_id`, `market_type`, `status`, and
/// decimal precision metadata. Inactive markets are kept (flagged inactive)
/// so callers can observe status flips; `cap_markets` drops them.
pub fn parse_order_books(value: &Value) -> Result<Vec<MetadataSymbol>, DiscoveryError> {
    let rows = value
        .get("order_books")
        .and_then(Value::as_array)
        .ok_or_else(|| DiscoveryError::Malformed("orderBooks response must contain order_books array".into()))?;
    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            let object = row
                .as_object()
                .ok_or_else(|| DiscoveryError::Malformed(format!("order_books[{index}] must be an object")))?;
            parse_order_book_row(object)
                .map_err(|reason| DiscoveryError::Malformed(format!("order_books[{index}]: {reason}")))
        })
        .collect()
}

fn parse_order_book_row(object: &Map<String, Value>) -> Result<MetadataSymbol, String> {
    let symbol = object
        .get("symbol")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or("missing symbol")?;
    let market_id = object
        .get("market_id")
        .and_then(Value::as_u64)
        .and_then(|id| MarketId::try_from(id).ok())
        .ok_or("missing or invalid market_id")?;
    let kind = object
        .get("market_type")
        .and_then(Value::as_str)
        .and_then(MarketKind::parse)
        .unwrap_or(MarketKind::Perp);
    let active = match object.get("status").and_then(Value::as_str) {
        Some("active") | None => true,
        Some(_) => false,
    };
    Ok(MetadataSymbol {
        key: MarketKey::new(kind, symbol),
        market_id,
        size_decimals: small_uint(object.get("supported_size_decimals")),
        price_decimals: small_uint(object.get("supported_price_decimals")),
        min_base_amount: object.get("min_base_amount").and_then(Value::as_str).map(str::to_owned),
        min_quote_amount: object.get("min_quote_amount").and_then(Value::as_str).map(str::to_owned),
        active,
    })
}

fn small_uint(value: Option<&Value>) -> u8 {
    value
        .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .and_then(|v| u8::try_from(v).ok())
        .unwrap_or(0)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
