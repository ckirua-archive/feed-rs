//! Deribit REST metadata discovery via `public/get_instruments`.

use crate::error::MetadataError;
use crate::http_body::{
    preview_error_body, read_bounded_text, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES,
};
use crate::security::http_max_response_bytes;
use deribit_types::{DeribitInstrument, MetadataSymbol, SymbolRegistry};
use serde_json::{json, Value};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

const METADATA_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

pub type BoxInfoFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Value, MetadataError>> + Send + 'a>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InfoRequest {
    BtcFutures,
    UsdcFutures,
    BtcSpots,
}

impl InfoRequest {
    pub fn method(&self) -> &'static str {
        "public/get_instruments"
    }

    pub fn currency(&self) -> &'static str {
        match self {
            Self::BtcFutures | Self::BtcSpots => "BTC",
            Self::UsdcFutures => "USDC",
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::BtcFutures | Self::UsdcFutures => "future",
            Self::BtcSpots => "spot",
        }
    }

    pub fn path_and_query(&self) -> String {
        format!(
            "/public/get_instruments?currency={}&kind={}&expired=false",
            self.currency(),
            self.kind()
        )
    }
}

pub trait InfoTransport: Send + Sync + 'static {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a>;
}

#[derive(Clone)]
pub struct DeribitRestClient {
    base_url: Arc<str>,
    client: reqwest::Client,
}

impl DeribitRestClient {
    pub fn new(base_url: impl Into<String>) -> Result<Self, MetadataError> {
        let base_url = base_url.into();
        let parsed = reqwest::Url::parse(&base_url)
            .map_err(|e| MetadataError::InvalidBaseUrl(e.to_string()))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err(MetadataError::InvalidBaseUrl(
                "URL must use HTTP or HTTPS".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(METADATA_HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| MetadataError::Transport(e.to_string()))?;
        Ok(Self {
            base_url: Arc::from(base_url.trim_end_matches('/')),
            client,
        })
    }

    pub fn with_client(
        base_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, MetadataError> {
        let mut result = Self::new(base_url)?;
        result.client = client;
        Ok(result)
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }
}

impl InfoTransport for DeribitRestClient {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a> {
        Box::pin(async move {
            let url = format!("{}{}", self.base_url.as_ref(), request.path_and_query());
            let response = self
                .client
                .get(&url)
                .timeout(METADATA_HTTP_TIMEOUT)
                .send()
                .await
                .map_err(|e| MetadataError::Transport(e.to_string()))?;
            let status = response.status();
            let body = read_bounded_text(response, http_max_response_bytes())
                .await
                .map_err(|e| MetadataError::Transport(e.to_string()))?;
            if !status.is_success() {
                return Err(MetadataError::HttpStatus {
                    status: status.as_u16(),
                    body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
                });
            }
            serde_json::from_str(&body).map_err(|e| MetadataError::Json {
                context: request.method().into(),
                source: e,
            })
        })
    }
}

#[derive(Clone, Debug)]
pub struct MetadataFixtures {
    pub btc_futures: Value,
    pub usdc_futures: Value,
    pub btc_spots: Value,
}

impl MetadataFixtures {
    pub fn new(btc_futures: Value, usdc_futures: Value, btc_spots: Value) -> Self {
        Self {
            btc_futures,
            usdc_futures,
            btc_spots,
        }
    }

    pub fn transport(self) -> FixtureTransport {
        FixtureTransport {
            fixtures: Arc::new(self),
        }
    }
}

#[derive(Clone)]
pub struct FixtureTransport {
    fixtures: Arc<MetadataFixtures>,
}

impl InfoTransport for FixtureTransport {
    fn request<'a>(&'a self, request: InfoRequest) -> BoxInfoFuture<'a> {
        Box::pin(async move {
            let value = match request {
                InfoRequest::BtcFutures => self.fixtures.btc_futures.clone(),
                InfoRequest::UsdcFutures => self.fixtures.usdc_futures.clone(),
                InfoRequest::BtcSpots => self.fixtures.btc_spots.clone(),
            };
            Ok(value)
        })
    }
}

#[derive(Clone, Debug)]
pub struct MetadataSource {
    pub btc_futures: Value,
    pub usdc_futures: Value,
    pub btc_spots: Value,
}

#[derive(Clone, Debug)]
pub struct MetadataSnapshot {
    pub registry: SymbolRegistry,
    pub symbols: Vec<MetadataSymbol>,
    pub database_symbols: Vec<MetadataSymbol>,
    pub source: MetadataSource,
}

pub struct MetadataDiscovery<T> {
    transport: T,
}

impl MetadataDiscovery<DeribitRestClient> {
    pub fn new(base_url: impl Into<String>) -> Result<Self, MetadataError> {
        Ok(Self {
            transport: DeribitRestClient::new(base_url)?,
        })
    }
    pub fn with_client(
        base_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, MetadataError> {
        Ok(Self {
            transport: DeribitRestClient::with_client(base_url, client)?,
        })
    }
}

impl MetadataDiscovery<FixtureTransport> {
    pub fn from_fixtures(fixtures: MetadataFixtures) -> Self {
        Self {
            transport: fixtures.transport(),
        }
    }
}

pub type MetadataClient<T> = MetadataDiscovery<T>;

impl<T: InfoTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self {
        Self { transport }
    }

    pub async fn discover(&self) -> Result<MetadataSnapshot, MetadataError> {
        let btc_futures = self.transport.request(InfoRequest::BtcFutures).await?;
        let usdc_futures = self.transport.request(InfoRequest::UsdcFutures).await?;
        let btc_spots = self.transport.request(InfoRequest::BtcSpots).await?;

        let mut instruments = Vec::new();
        instruments.extend(parse_instruments_result(&btc_futures, "BTC futures")?);
        instruments.extend(parse_instruments_result(&usdc_futures, "USDC futures")?);
        instruments.extend(parse_instruments_result(&btc_spots, "BTC spots")?);

        if instruments.is_empty() {
            return Err(MetadataError::IncompleteSnapshot(
                "get_instruments returned no rows".into(),
            ));
        }

        let registry = SymbolRegistry::from_instruments(instruments.clone())
            .map_err(MetadataError::Registry)?;
        if registry.is_empty() {
            return Err(MetadataError::IncompleteSnapshot(
                "filtered metadata contained no supported BTC non-option symbols".into(),
            ));
        }

        let symbols: Vec<MetadataSymbol> = registry
            .symbols()
            .iter()
            .map(|symbol| MetadataSymbol {
                key: symbol.key.clone(),
                instrument_id: Some(symbol.instrument_id),
                size_decimals: Some(symbol.size_decimals),
                price_decimals: symbol.price_decimals,
                tradeable: symbol.tradeable,
                delisted: symbol.delisted,
            })
            .collect();

        Ok(MetadataSnapshot {
            registry,
            database_symbols: symbols.clone(),
            symbols,
            source: MetadataSource {
                btc_futures,
                usdc_futures,
                btc_spots,
            },
        })
    }
}

/// Parse a Deribit JSON-RPC `get_instruments` response body into instrument rows.
pub fn parse_instruments_result(
    value: &Value,
    context: &str,
) -> Result<Vec<DeribitInstrument>, MetadataError> {
    let result = value
        .get("result")
        .ok_or_else(|| MetadataError::Malformed(format!("{context}: missing result")))?;
    let rows = result.as_array().ok_or_else(|| {
        MetadataError::Malformed(format!("{context}: result must be an array"))
    })?;
    let mut out = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let instrument: DeribitInstrument =
            serde_json::from_value(row.clone()).map_err(|e| MetadataError::Malformed(format!(
                "{context}[{index}]: {e}"
            )))?;
        out.push(instrument);
    }
    Ok(out)
}

/// Compatibility helper used by older tests/callers: parse one instruments payload
/// into metadata symbols after universe filtering.
pub fn parse_instruments_symbols(value: &Value) -> Result<Vec<MetadataSymbol>, MetadataError> {
    let instruments = parse_instruments_result(value, "instruments")?;
    let registry =
        SymbolRegistry::from_instruments(instruments).map_err(MetadataError::Registry)?;
    Ok(registry
        .symbols()
        .iter()
        .map(|symbol| MetadataSymbol {
            key: symbol.key.clone(),
            instrument_id: Some(symbol.instrument_id),
            size_decimals: Some(symbol.size_decimals),
            price_decimals: symbol.price_decimals,
            tradeable: symbol.tradeable,
            delisted: symbol.delisted,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use deribit_types::MarketKey;

    fn instrument(
        name: &str,
        kind: &str,
        base: &str,
        quote: &str,
        id: u32,
        active: bool,
    ) -> Value {
        json!({
            "instrument_name": name,
            "kind": kind,
            "base_currency": base,
            "quote_currency": quote,
            "settlement_currency": quote,
            "is_active": active,
            "instrument_id": id,
            "tick_size": 0.5,
            "min_trade_amount": 10.0,
            "contract_size": 10.0
        })
    }

    #[tokio::test]
    async fn discover_filters_to_btc_non_option_universe() {
        let fixtures = MetadataFixtures::new(
            json!({ "result": [
                instrument("BTC-PERPETUAL", "future", "BTC", "USD", 210838, true),
                instrument("BTC-25SEP26", "future", "BTC", "USD", 1, true),
                instrument("BTC-25SEP26-100000-C", "option", "BTC", "USD", 2, true),
            ]}),
            json!({ "result": [
                instrument("BTC_USDC-PERPETUAL", "future", "BTC", "USDC", 211704, true),
                instrument("ETH_USDC-PERPETUAL", "future", "ETH", "USDC", 3, true),
            ]}),
            json!({ "result": [
                instrument("BTC_USDC", "spot", "BTC", "USDC", 1001, true),
                instrument("BTC_USDT", "spot", "BTC", "USDT", 1002, true),
                instrument("BTC_USDE", "spot", "BTC", "USDE", 1003, true),
                instrument("ETH_BTC", "spot", "ETH", "BTC", 1004, true),
            ]}),
        );
        let snapshot = MetadataDiscovery::from_fixtures(fixtures)
            .discover()
            .await
            .expect("discover");
        assert!(snapshot.registry.lookup(&MarketKey::btc_perpetual()).is_some());
        assert!(snapshot
            .registry
            .lookup_instrument("BTC_USDC-PERPETUAL")
            .is_some());
        assert!(snapshot.registry.lookup_instrument("BTC_USDC").is_some());
        assert!(snapshot.registry.lookup_instrument("ETH_BTC").is_none());
        assert!(snapshot
            .registry
            .lookup_instrument("BTC-25SEP26-100000-C")
            .is_none());
        assert_eq!(snapshot.registry.len(), 6);
    }
}
