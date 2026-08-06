//! REST `exchangeInfo` discovery for spot and USD-M futures. Live HTTP is used
//! only by the live runtime; tests use deterministic [`FixtureTransport`]s.

use binance_types::{
    filter_futures, filter_spot, FuturesFilter, FuturesSymbolInfo, MarketKey, MetadataSymbol,
    SpotFilter, SpotSymbolInfo, SymbolRegistry,
};
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use thiserror::Error;

pub type BoxRestFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Value, DiscoveryError>> + Send + 'a>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestRequest {
    FuturesExchangeInfo,
    SpotExchangeInfo,
}
impl RestRequest {
    pub fn endpoint(&self) -> &'static str {
        match self {
            Self::FuturesExchangeInfo => "fapi/v1/exchangeInfo",
            Self::SpotExchangeInfo => "api/v3/exchangeInfo",
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq)]
pub enum DiscoveryError {
    #[error("REST transport failed: {0}")]
    Transport(String),
    #[error("invalid response: {0}")]
    Malformed(String),
    #[error("HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("registry error: {0}")]
    Registry(String),
    #[error("missing fixture response for {0:?}")]
    MissingFixture(RestRequest),
    #[error("response exceeds {0} bytes")]
    ResponseTooLarge(usize),
}

pub trait RestTransport: Send + Sync + 'static {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a>;
}

#[derive(Clone)]
pub struct BinanceRestClient {
    futures_url: Arc<str>,
    spot_url: Arc<str>,
    client: reqwest::Client,
}
impl BinanceRestClient {
    pub fn new(
        futures_url: impl Into<String>,
        spot_url: impl Into<String>,
    ) -> Result<Self, DiscoveryError> {
        let futures_url = futures_url.into();
        let spot_url = spot_url.into();
        reqwest::Url::parse(&futures_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        reqwest::Url::parse(&spot_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        Ok(Self { futures_url: Arc::from(futures_url), spot_url: Arc::from(spot_url), client })
    }
    pub fn with_client(
        futures_url: impl Into<String>,
        spot_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, DiscoveryError> {
        let mut out = Self::new(futures_url, spot_url)?;
        out.client = client;
        Ok(out)
    }
}
impl RestTransport for BinanceRestClient {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            let url = match request {
                RestRequest::FuturesExchangeInfo => self.futures_url.to_string(),
                RestRequest::SpotExchangeInfo => self.spot_url.to_string(),
            };
            let response = self
                .client
                .get(url)
                .send()
                .await
                .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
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
pub struct DiscoveryFixtures {
    pub futures_exchange_info: Value,
    pub spot_exchange_info: Option<Value>,
}
impl DiscoveryFixtures {
    pub fn new(futures_exchange_info: Value) -> Self {
        Self { futures_exchange_info, spot_exchange_info: None }
    }
    pub fn with_spot(mut self, value: Value) -> Self {
        self.spot_exchange_info = Some(value);
        self
    }
    pub fn transport(self) -> FixtureTransport {
        FixtureTransport { fixtures: Arc::new(self) }
    }
}
#[derive(Clone)]
pub struct FixtureTransport {
    fixtures: Arc<DiscoveryFixtures>,
}
impl RestTransport for FixtureTransport {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            match request {
                RestRequest::FuturesExchangeInfo => Ok(self.fixtures.futures_exchange_info.clone()),
                RestRequest::SpotExchangeInfo => self
                    .fixtures
                    .spot_exchange_info
                    .clone()
                    .ok_or(DiscoveryError::MissingFixture(RestRequest::SpotExchangeInfo)),
            }
        })
    }
}

#[derive(Clone, Debug)]
pub struct DiscoverySnapshot {
    pub registry: SymbolRegistry,
    pub futures: Vec<FuturesSymbolInfo>,
    pub spots: Vec<SpotSymbolInfo>,
}

/// USD-M perpetuals first, spot as a bounded fill, one total symbol cap.
pub struct MetadataDiscovery<T> {
    transport: T,
    pub futures_filter: FuturesFilter,
    pub spot_filter: Option<SpotFilter>,
    pub max_symbols: Option<usize>,
}
impl MetadataDiscovery<FixtureTransport> {
    pub fn from_fixtures(fixtures: DiscoveryFixtures) -> Self {
        Self::from_transport(fixtures.transport())
    }
}
impl<T: RestTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self {
        Self { transport, futures_filter: FuturesFilter::default(), spot_filter: None, max_symbols: None }
    }
    pub fn with_futures_filter(mut self, filter: FuturesFilter) -> Self {
        self.futures_filter = filter;
        self
    }
    pub fn with_spot_filter(mut self, filter: SpotFilter) -> Self {
        self.spot_filter = Some(filter);
        self
    }
    pub fn with_max_symbols(mut self, max: usize) -> Self {
        self.max_symbols = Some(max);
        self
    }
    pub async fn discover(&self) -> Result<DiscoverySnapshot, DiscoveryError> {
        let futures_value = self.transport.request(RestRequest::FuturesExchangeInfo).await?;
        let futures = parse_futures_exchange_info(&futures_value)?;
        let mut futures_filter = self.futures_filter.clone();
        if let Some(max) = self.max_symbols {
            futures_filter.max_symbols =
                Some(futures_filter.max_symbols.map_or(max, |own| own.min(max)));
        }
        let accepted_futures = filter_futures(&futures, &futures_filter);
        let mut metadata = accepted_futures
            .iter()
            .map(|a| MetadataSymbol {
                key: MarketKey::future(a.symbol.clone()),
                instrument_type: a.contract_type.clone(),
                category: None,
                base: Some(a.base.clone()),
                quote: Some(a.quote),
                wsname: None,
                tradeable: true,
                is_expired: false,
                online: true,
            })
            .collect::<Vec<_>>();
        let mut spots = Vec::new();
        if let Some(filter) = &self.spot_filter {
            let value = self.transport.request(RestRequest::SpotExchangeInfo).await?;
            spots = parse_spot_exchange_info(&value)?;
            let mut filter = filter.clone();
            if let Some(max) = self.max_symbols {
                let remaining = max.saturating_sub(metadata.len());
                filter.max_symbols = filter.max_symbols.min(remaining);
            }
            for a in filter_spot(&spots, &filter) {
                metadata.push(MetadataSymbol {
                    key: MarketKey::spot(a.symbol.clone()),
                    instrument_type: "spot".into(),
                    category: None,
                    base: Some(a.base),
                    quote: Some(a.quote),
                    wsname: None,
                    tradeable: true,
                    is_expired: false,
                    online: true,
                });
            }
        }
        metadata.sort_by(|a, b| a.key.cmp(&b.key));
        let registry = SymbolRegistry::from_metadata(metadata)
            .map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        Ok(DiscoverySnapshot { registry, futures, spots })
    }
    pub async fn refresh(
        &self,
        previous: Option<&SymbolRegistry>,
    ) -> Result<(SymbolRegistry, binance_types::FeedEvent), DiscoveryError> {
        let current = self.discover().await?;
        let entries = current
            .registry
            .symbols()
            .iter()
            .map(|s| MetadataSymbol {
                key: s.key.clone(),
                instrument_type: s.instrument_type.clone(),
                category: s.category.clone(),
                base: s.base.clone(),
                quote: s.quote,
                wsname: s.wsname.clone(),
                tradeable: s.tradeable,
                is_expired: s.is_expired,
                online: s.online,
            })
            .collect::<Vec<_>>();
        let registry = SymbolRegistry::from_metadata_with_previous(entries, previous)
            .map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        let received_at_ms = now_ms();
        let event = match previous {
            Some(old) => binance_types::FeedEvent::SymbolsDiff {
                diff: SymbolRegistry::diff(old, &registry),
                received_at_ms,
            },
            None => binance_types::FeedEvent::SymbolsSnapshot {
                snapshot: registry.snapshot(),
                received_at_ms,
            },
        };
        Ok((registry, event))
    }
}

pub fn parse_futures_exchange_info(value: &Value) -> Result<Vec<FuturesSymbolInfo>, DiscoveryError> {
    parse_symbols(value, "futures exchangeInfo")
}

pub fn parse_spot_exchange_info(value: &Value) -> Result<Vec<SpotSymbolInfo>, DiscoveryError> {
    parse_symbols(value, "spot exchangeInfo")
}

fn parse_symbols<T: serde::de::DeserializeOwned>(
    value: &Value,
    label: &str,
) -> Result<Vec<T>, DiscoveryError> {
    let rows = value
        .get("symbols")
        .unwrap_or(value)
        .as_array()
        .ok_or_else(|| {
            DiscoveryError::Malformed(format!("{label} must be an array or {{symbols:[...]}}"))
        })?;
    rows.iter()
        .enumerate()
        .map(|(i, row)| {
            serde_json::from_value(row.clone())
                .map_err(|e| DiscoveryError::Malformed(format!("{label} symbols[{i}]: {e}")))
        })
        .collect()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
