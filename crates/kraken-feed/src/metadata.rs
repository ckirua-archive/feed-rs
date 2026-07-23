use kraken_types::{filter_futures, filter_spot, FuturesFilter, FuturesInstrument, MetadataSymbol, SpotFilter, SpotPair, SymbolRegistry};
use serde_json::{Map, Value};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use thiserror::Error;

pub type BoxRestFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, DiscoveryError>> + Send + 'a>>;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestRequest { FuturesInstruments, SpotAssetPairs }
impl RestRequest { pub fn endpoint(&self) -> &'static str { match self { Self::FuturesInstruments => "futures/instruments", Self::SpotAssetPairs => "AssetPairs" } } }
#[derive(Debug, Error, Clone, PartialEq)]
pub enum DiscoveryError {
    #[error("REST transport failed: {0}")] Transport(String),
    #[error("invalid response: {0}")] Malformed(String),
    #[error("HTTP status {status}: {body}")] HttpStatus { status: u16, body: String },
    #[error("registry error: {0}")] Registry(String),
    #[error("missing fixture response for {0:?}")] MissingFixture(RestRequest),
    #[error("response exceeds {0} bytes")] ResponseTooLarge(usize),
}

pub trait RestTransport: Send + Sync + 'static { fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a>; }
#[derive(Clone)]
pub struct KrakenRestClient { futures_url: Arc<str>, spot_url: Arc<str>, client: reqwest::Client }
impl KrakenRestClient {
    pub fn new(futures_url: impl Into<String>, spot_url: impl Into<String>) -> Result<Self, DiscoveryError> {
        let futures_url = futures_url.into(); let spot_url = spot_url.into();
        reqwest::Url::parse(&futures_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        reqwest::Url::parse(&spot_url).map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        Ok(Self { futures_url: Arc::from(futures_url), spot_url: Arc::from(spot_url), client })
    }
    pub fn with_client(futures_url: impl Into<String>, spot_url: impl Into<String>, client: reqwest::Client) -> Result<Self, DiscoveryError> { let mut out = Self::new(futures_url, spot_url)?; out.client = client; Ok(out) }
}
impl RestTransport for KrakenRestClient {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> { Box::pin(async move {
        let url = match request {
            RestRequest::FuturesInstruments => self.futures_url.to_string(),
            RestRequest::SpotAssetPairs => {
                if self.spot_url.contains('?') { self.spot_url.to_string() } else { format!("{}?country_code=ES", self.spot_url) }
            }
        };
        let response = self.client.get(url).send().await.map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        let status = response.status(); let body = response.text().await.map_err(|e| DiscoveryError::Transport(e.to_string()))?;
        if !status.is_success() { return Err(DiscoveryError::HttpStatus { status: status.as_u16(), body: body.chars().take(512).collect() }); }
        serde_json::from_str(&body).map_err(|e| DiscoveryError::Malformed(e.to_string()))
    }) }
}

#[derive(Clone, Debug)]
pub struct DiscoveryFixtures { pub futures_instruments: Value, pub spot_asset_pairs: Option<Value> }
impl DiscoveryFixtures { pub fn new(futures_instruments: Value) -> Self { Self { futures_instruments, spot_asset_pairs: None } } pub fn with_spot(mut self, value: Value) -> Self { self.spot_asset_pairs = Some(value); self } pub fn with_spot_asset_pairs(self,value:Value)->Self{self.with_spot(value)} pub fn transport(self) -> FixtureTransport { FixtureTransport { fixtures: Arc::new(self) } } }
#[derive(Clone)]
pub struct FixtureTransport { fixtures: Arc<DiscoveryFixtures> }
impl RestTransport for FixtureTransport {
    fn request<'a>(&'a self, request: RestRequest) -> BoxRestFuture<'a> { Box::pin(async move { match request { RestRequest::FuturesInstruments => Ok(self.fixtures.futures_instruments.clone()), RestRequest::SpotAssetPairs => self.fixtures.spot_asset_pairs.clone().ok_or(DiscoveryError::MissingFixture(RestRequest::SpotAssetPairs)), } }) }
}

#[derive(Clone, Debug)]
pub struct DiscoverySnapshot { pub registry: SymbolRegistry, pub futures: Vec<FuturesInstrument>, pub spots: Vec<SpotPair> }
pub struct MetadataDiscovery<T> { transport: T, pub futures_filter: FuturesFilter, pub spot_filter: Option<SpotFilter> }
impl MetadataDiscovery<FixtureTransport> { pub fn from_fixtures(fixtures: DiscoveryFixtures) -> Self { Self::from_transport(fixtures.transport()) } }
impl<T: RestTransport> MetadataDiscovery<T> {
    pub fn from_transport(transport: T) -> Self { Self { transport, futures_filter: FuturesFilter::default(), spot_filter: None } }
    pub fn with_futures_filter(mut self, filter: FuturesFilter) -> Self { self.futures_filter = filter; self }
    pub fn with_spot_filter(mut self, filter: SpotFilter) -> Self { self.spot_filter = Some(filter); self }
    pub async fn discover(&self) -> Result<DiscoverySnapshot, DiscoveryError> {
        let futures_value = self.transport.request(RestRequest::FuturesInstruments).await?;
        let futures = parse_futures_instruments(&futures_value)?;
        let accepted = filter_futures(&futures, &self.futures_filter);
        let mut metadata = accepted.into_iter().map(|a| MetadataSymbol { key: kraken_types::MarketKey::future(a.symbol), instrument_type: a.instrument_type, category: a.category, base: None, quote: None, wsname: None, tradeable: true, is_expired: false, online: true }).collect::<Vec<_>>();
        let mut spots = Vec::new();
        if let Some(filter) = &self.spot_filter {
            if let Ok(value) = self.transport.request(RestRequest::SpotAssetPairs).await {
                spots = parse_spot_asset_pairs(&value)?;
                for pair in &mut spots {
                    if pair.country_code.is_none() {
                        pair.country_code = Some(filter.country_code.clone());
                    }
                }
                for a in filter_spot(&spots, filter) {
                    metadata.push(MetadataSymbol {
                        key: kraken_types::MarketKey::spot(a.wsname.clone()),
                        instrument_type: "spot".into(),
                        category: None,
                        base: Some(a.base),
                        quote: Some(a.quote),
                        wsname: Some(a.wsname),
                        tradeable: true,
                        is_expired: false,
                        online: true,
                    });
                }
            }
        }
        metadata.sort_by(|a,b| a.key.cmp(&b.key));
        let registry = SymbolRegistry::from_metadata(metadata).map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        Ok(DiscoverySnapshot { registry, futures, spots })
    }
    pub async fn refresh(&self, previous: Option<&SymbolRegistry>) -> Result<(SymbolRegistry, kraken_types::FeedEvent), DiscoveryError> {
        let current = self.discover().await?; let entries = current.registry.symbols().iter().map(|s| MetadataSymbol { key: s.key.clone(), instrument_type: s.instrument_type.clone(), category: s.category.clone(), base: s.base.clone(), quote: s.quote, wsname: s.wsname.clone(), tradeable: s.tradeable, is_expired: s.is_expired, online: s.online }).collect::<Vec<_>>();
        let registry = SymbolRegistry::from_metadata_with_previous(entries, previous).map_err(|e| DiscoveryError::Registry(e.to_string()))?;
        let received_at_ms = now_ms(); let event = match previous { Some(old) => kraken_types::FeedEvent::SymbolsDiff { diff: SymbolRegistry::diff(old, &registry), received_at_ms }, None => kraken_types::FeedEvent::SymbolsSnapshot { snapshot: registry.snapshot(), received_at_ms } }; Ok((registry,event))
    }
}

pub fn parse_futures_instruments(value: &Value) -> Result<Vec<FuturesInstrument>, DiscoveryError> {
    let rows = value.get("instruments").or_else(|| value.get("result")).unwrap_or(value).as_array().ok_or_else(|| DiscoveryError::Malformed("futures instruments must be an array or {instruments:[...] }".into()))?;
    rows.iter().enumerate().map(|(i,row)| { let o=row.as_object().ok_or_else(|| DiscoveryError::Malformed(format!("instruments[{i}] must be object")))?; let symbol=string(o,&["symbol","instrumentName","name"])?; let instrument_type=string(o,&["type","instrument_type","instrumentType"])?; Ok(FuturesInstrument { symbol, instrument_type, tradeable: bool_field(o,&["tradeable","tradeableInstrument"], true), is_expired: bool_field(o,&["isExpired","is_expired","expired"], false), category: optional_string(o,&["category","underlying"] ) }) }).collect()
}
pub fn parse_spot_asset_pairs(value: &Value) -> Result<Vec<SpotPair>, DiscoveryError> {
    let result=value.get("result").unwrap_or(value).as_object().ok_or_else(|| DiscoveryError::Malformed("AssetPairs result must be object".into()))?; result.iter().map(|(key,row)| { let o=row.as_object().ok_or_else(|| DiscoveryError::Malformed(format!("AssetPairs.{key} must be object")))?; let symbol=optional_string(o,&["symbol","altname"]).unwrap_or_else(|| key.clone()); let base=optional_string(o,&["base","base_currency"]); let quote=optional_string(o,&["quote","quote_currency"]); Ok(SpotPair { symbol, wsname: optional_string(o,&["wsname"]), altname: optional_string(o,&["altname"]), base, quote, status: optional_string(o,&["status"]).unwrap_or_else(|| "online".into()), country_code: optional_string(o,&["country_code","countryCode"]), volume_24h: o.get("volume_24h").and_then(Value::as_f64) }) }).collect()
}
fn string(o:&Map<String,Value>, keys:&[&str])->Result<String,DiscoveryError>{ keys.iter().find_map(|k|o.get(*k).and_then(Value::as_str).map(str::to_owned)).filter(|v|!v.trim().is_empty()).ok_or_else(||DiscoveryError::Malformed(format!("missing field {}",keys[0]))) }
fn optional_string(o:&Map<String,Value>,keys:&[&str])->Option<String>{keys.iter().find_map(|k|o.get(*k).and_then(Value::as_str).map(str::to_owned))}
fn bool_field(o:&Map<String,Value>,keys:&[&str],default:bool)->bool{keys.iter().find_map(|k|o.get(*k)).map(|v|v.as_bool().or_else(||v.as_str().and_then(|s|s.parse().ok())).unwrap_or(default)).unwrap_or(default)}
fn now_ms()->u64{std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64}
