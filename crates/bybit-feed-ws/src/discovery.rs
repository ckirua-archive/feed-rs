use bybit_types::{
    filter_universe, AcceptedInstrument, FeedEvent, InstrumentInfo, MarketKey, MarketKind,
    MetadataSymbol, SymbolRegistry, UniverseFilter,
};
use serde_json::{Map, Value};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use thiserror::Error;

pub type BoxRestFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Value, DiscoveryError>> + Send + 'a>>;

/// One `GET /v5/market/instruments-info` page for a category.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestRequest {
    pub kind: MarketKind,
    pub cursor: Option<String>,
}
impl RestRequest {
    pub fn spot() -> Self {
        Self {
            kind: MarketKind::Spot,
            cursor: None,
        }
    }
    pub fn linear() -> Self {
        Self {
            kind: MarketKind::Linear,
            cursor: None,
        }
    }
}

/// Hard bound on pagination so a broken cursor can never loop forever.
pub const MAX_DISCOVERY_PAGES: usize = 20;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum DiscoveryError {
    #[error("REST transport failed: {0}")]
    Transport(String),
    #[error("invalid response: {0}")]
    Malformed(String),
    #[error("HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("Bybit retCode {code}: {message}")]
    RetCode { code: i64, message: String },
    #[error("registry error: {0}")]
    Registry(String),
    #[error("missing fixture response for {0:?} category")]
    MissingFixture(MarketKind),
    #[error("pagination exceeded {0} pages")]
    TooManyPages(usize),
}

pub trait RestTransport: Send + Sync + 'static {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a>;
}

/// Live REST client for `api.bybit.com`.
#[derive(Clone)]
pub struct BybitRestClient {
    spot_url: Arc<str>,
    linear_url: Arc<str>,
    client: reqwest::Client,
}
impl BybitRestClient {
    pub fn new(
        spot_url: impl Into<String>,
        linear_url: impl Into<String>,
    ) -> Result<Self, DiscoveryError> {
        let spot_url = spot_url.into();
        let linear_url = linear_url.into();
        reqwest::Url::parse(&spot_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        reqwest::Url::parse(&linear_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        Ok(Self {
            spot_url: Arc::from(spot_url),
            linear_url: Arc::from(linear_url),
            client,
        })
    }
    pub fn default_endpoints() -> Result<Self, DiscoveryError> {
        Self::new(crate::SPOT_INSTRUMENTS_URL, crate::LINEAR_INSTRUMENTS_URL)
    }
    pub fn with_client(
        spot_url: impl Into<String>,
        linear_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, DiscoveryError> {
        let mut out = Self::new(spot_url, linear_url)?;
        out.client = client;
        Ok(out)
    }
}
impl RestTransport for BybitRestClient {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            let base = match request.kind {
                MarketKind::Spot => self.spot_url.as_ref(),
                MarketKind::Linear => self.linear_url.as_ref(),
            };
            let url = match &request.cursor {
                Some(cursor) if !cursor.is_empty() => {
                    let sep = if base.contains('?') { '&' } else { '?' };
                    format!("{base}{sep}cursor={cursor}")
                }
                _ => base.to_owned(),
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

/// Deterministic offline responses; one page per category.
#[derive(Clone, Debug, Default)]
pub struct DiscoveryFixtures {
    pub spot: Option<Value>,
    pub linear: Option<Value>,
}
impl DiscoveryFixtures {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_spot(mut self, value: Value) -> Self {
        self.spot = Some(value);
        self
    }
    pub fn with_linear(mut self, value: Value) -> Self {
        self.linear = Some(value);
        self
    }
    pub fn transport(self) -> FixtureTransport {
        FixtureTransport {
            fixtures: Arc::new(self),
        }
    }
}
#[derive(Clone)]
pub struct FixtureTransport {
    fixtures: Arc<DiscoveryFixtures>,
}
impl RestTransport for FixtureTransport {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> {
        Box::pin(async move {
            let fixture = match request.kind {
                MarketKind::Spot => self.fixtures.spot.clone(),
                MarketKind::Linear => self.fixtures.linear.clone(),
            };
            fixture.ok_or(DiscoveryError::MissingFixture(request.kind))
        })
    }
}

#[derive(Clone, Debug)]
pub struct DiscoverySnapshot {
    pub registry: SymbolRegistry,
    /// Every parsed instrument row before filtering.
    pub instruments: Vec<InstrumentInfo>,
    /// Launch-capped accepted markets, in deterministic priority order.
    pub accepted: Vec<AcceptedInstrument>,
}

/// Discovers the launch universe from `instruments-info` for both categories.
pub struct MetadataDiscovery<T> {
    transport: T,
    pub filter: UniverseFilter,
}

impl MetadataDiscovery<FixtureTransport> {
    pub fn from_fixtures(fixtures: DiscoveryFixtures) -> Self {
        Self::from_transport(fixtures.transport())
    }
}

impl<T: RestTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self {
        Self {
            transport,
            filter: UniverseFilter::default(),
        }
    }
    pub fn with_filter(mut self, filter: UniverseFilter) -> Self {
        self.filter = filter;
        self
    }

    async fn fetch_category(
        &self,
        kind: MarketKind,
    ) -> Result<Vec<InstrumentInfo>, DiscoveryError> {
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_DISCOVERY_PAGES {
            let value = self
                .transport
                .request(RestRequest {
                    kind,
                    cursor: cursor.clone(),
                })
                .await?;
            let (page, next) = parse_instruments_info(kind, &value)?;
            rows.extend(page);
            match next {
                // Fixtures echo one page regardless of cursor; a repeated
                // cursor means we're done, not that pagination is broken.
                Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
                _ => return Ok(rows),
            }
        }
        Err(DiscoveryError::TooManyPages(MAX_DISCOVERY_PAGES))
    }

    pub async fn discover(&self) -> Result<DiscoverySnapshot, DiscoveryError> {
        let mut instruments = self.fetch_category(MarketKind::Linear).await?;
        instruments.extend(self.fetch_category(MarketKind::Spot).await?);
        let accepted = filter_universe(instruments.iter(), &self.filter);
        let metadata = accepted
            .iter()
            .map(|a| MetadataSymbol {
                key: MarketKey::new(a.kind, a.symbol.clone()),
                instrument_type: a.kind.category().to_owned(),
                base: Some(a.base.clone()),
                quote: Some(a.quote.clone()),
                tradeable: true,
                is_expired: false,
                online: true,
            })
            .collect::<Vec<_>>();
        let registry = SymbolRegistry::from_metadata(metadata)
            .map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        Ok(DiscoverySnapshot {
            registry,
            instruments,
            accepted,
        })
    }

    /// Re-discover, keeping stable symbol IDs from `previous`, and emit the
    /// matching snapshot/diff journal event.
    pub async fn refresh(
        &self,
        previous: Option<&SymbolRegistry>,
    ) -> Result<(SymbolRegistry, FeedEvent), DiscoveryError> {
        let current = self.discover().await?;
        let entries = current
            .registry
            .symbols()
            .iter()
            .map(|s| MetadataSymbol {
                key: s.key.clone(),
                instrument_type: s.instrument_type.clone(),
                base: s.base.clone(),
                quote: s.quote.clone(),
                tradeable: s.tradeable,
                is_expired: s.is_expired,
                online: s.online,
            })
            .collect::<Vec<_>>();
        let registry = SymbolRegistry::from_metadata_with_previous(entries, previous)
            .map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        let received_at_ms = now_ms();
        let event = match previous {
            Some(old) => FeedEvent::SymbolsDiff {
                diff: SymbolRegistry::diff(old, &registry),
                received_at_ms,
            },
            None => FeedEvent::SymbolsSnapshot {
                snapshot: registry.snapshot(),
                received_at_ms,
            },
        };
        Ok((registry, event))
    }
}

/// Parse one `instruments-info` page: `(rows, next_page_cursor)`.
pub fn parse_instruments_info(
    kind: MarketKind,
    value: &Value,
) -> Result<(Vec<InstrumentInfo>, Option<String>), DiscoveryError> {
    if let Some(code) = value.get("retCode").and_then(Value::as_i64) {
        if code != 0 {
            let message = value
                .get("retMsg")
                .and_then(Value::as_str)
                .unwrap_or("unknown error")
                .to_owned();
            return Err(DiscoveryError::RetCode { code, message });
        }
    }
    let result = value.get("result").unwrap_or(value);
    let list = result
        .get("list")
        .or_else(|| result.get("instruments"))
        .unwrap_or(result)
        .as_array()
        .ok_or_else(|| {
            DiscoveryError::Malformed("instruments-info result.list must be an array".into())
        })?;
    let rows = list
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let object = row.as_object().ok_or_else(|| {
                DiscoveryError::Malformed(format!("result.list[{i}] must be an object"))
            })?;
            Ok(InstrumentInfo {
                symbol: string(object, "symbol", i)?,
                kind,
                status: optional_string(object, "status").unwrap_or_else(|| "Trading".to_owned()),
                base_coin: optional_string(object, "baseCoin"),
                quote_coin: optional_string(object, "quoteCoin"),
                contract_type: optional_string(object, "contractType"),
            })
        })
        .collect::<Result<Vec<_>, DiscoveryError>>()?;
    let cursor = result
        .get("nextPageCursor")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .map(str::to_owned);
    Ok((rows, cursor))
}

fn string(object: &Map<String, Value>, key: &str, index: usize) -> Result<String, DiscoveryError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| {
            DiscoveryError::Malformed(format!("result.list[{index}] missing field {key}"))
        })
}
fn optional_string(object: &Map<String, Value>, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .filter(|v| !v.trim().is_empty())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
