#![forbid(unsafe_code)]

//! Shared ClickHouse HTTP helpers: endpoint parsing, bounded bodies, JSONEachRow
//! insert/retry. Venue crates keep schema.sql and row projection.

mod http_body;

pub use http_body::{
    http_max_response_bytes_from_env, preview_error_body, read_bounded_bytes, read_bounded_text,
    BoundedBodyError, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES, DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};

use reqwest::{Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use std::env;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use thiserror::Error;

pub const DEFAULT_BATCH_SIZE: usize = 256;
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
pub const CLICKHOUSE_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_REPLAY_MAX_ATTEMPTS: usize = 3;
pub const DEFAULT_REPLAY_RETRY_DELAY: Duration = Duration::from_millis(25);

/// Durable position recorded for a journal stream.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplayCheckpoint {
    pub stream: String,
    pub day: u32,
    pub offset: u64,
    pub event_id: String,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReplayBatchOutcome {
    pub accepted: usize,
    pub rejected: usize,
    pub checkpoint_advanced: bool,
}

#[derive(Debug, Error)]
pub enum ClickHouseConfigError {
    #[error("invalid CLICKHOUSE_PORT: {0}")]
    InvalidPort(#[source] std::num::ParseIntError),
    #[error("invalid ClickHouse setting {0}: {1}")]
    InvalidSetting(&'static str, &'static str),
}

#[derive(Debug, Error)]
pub enum ClickHouseHttpError {
    #[error("ClickHouse HTTP transport failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("ClickHouse HTTP {status}: {body}")]
    Server { status: StatusCode, body: String },
    #[error("ClickHouse response body error: {0}")]
    Body(String),
}

impl From<BoundedBodyError> for ClickHouseHttpError {
    fn from(error: BoundedBodyError) -> Self {
        Self::Body(error.to_string())
    }
}

/// Parse a ClickHouse HTTP endpoint from a host, host:port, or full URL.
pub fn parse_clickhouse_endpoint(
    host: &str,
    port: u16,
    allow_private_egress_env: &str,
) -> Result<String, ClickHouseConfigError> {
    let host = host.trim();
    if host.is_empty() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not be empty",
        ));
    }
    let candidate = if host.starts_with("http://") || host.starts_with("https://") {
        host.to_owned()
    } else {
        format!("http://{host}")
    };
    let mut endpoint = Url::parse(&candidate).map_err(|_| {
        ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must be a host, host:port, or HTTP(S) URL",
        )
    })?;
    if (endpoint.scheme() != "http" && endpoint.scheme() != "https") || endpoint.host_str().is_none()
    {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must use HTTP or HTTPS and include a host",
        ));
    }
    if endpoint.query().is_some() || endpoint.fragment().is_some() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not contain a query or fragment",
        ));
    }
    if endpoint.port().is_none() {
        endpoint.set_port(Some(port)).map_err(|_| {
            ClickHouseConfigError::InvalidSetting("CLICKHOUSE_PORT", "is not valid for this host")
        })?;
    }
    if endpoint.path().is_empty() {
        endpoint.set_path("/");
    }
    validate_clickhouse_endpoint(&endpoint, allow_private_egress_env)?;
    Ok(endpoint.to_string())
}

fn allow_private_egress(env_name: &str) -> bool {
    env::var(env_name)
        .ok()
        .is_some_and(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

fn validate_clickhouse_endpoint(
    endpoint: &Url,
    allow_private_egress_env: &str,
) -> Result<(), ClickHouseConfigError> {
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not contain embedded credentials",
        ));
    }
    if allow_private_egress(allow_private_egress_env) {
        return Ok(());
    }
    if let Some(host) = endpoint.host_str() {
        if let Ok(ip) = host.parse::<IpAddr>() {
            if is_restricted_egress_ip(ip) {
                return Err(ClickHouseConfigError::InvalidSetting(
                    "CLICKHOUSE_HOST",
                    "must not target a private or link-local address unless private egress is explicitly allowed",
                ));
            }
        }
    }
    Ok(())
}

pub fn is_restricted_egress_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_loopback() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || (v6.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetryOutcome {
    Retry,
    Exhausted,
    Permanent,
}

pub fn retryable_http(error: &ClickHouseHttpError) -> bool {
    match error {
        ClickHouseHttpError::Http(_) => true,
        ClickHouseHttpError::Server { status, .. } => {
            status.is_server_error() || *status == StatusCode::TOO_MANY_REQUESTS
        }
        ClickHouseHttpError::Body(_) => false,
    }
}

pub fn retry_outcome_http(
    error: &ClickHouseHttpError,
    attempt: usize,
    max_attempts: usize,
) -> RetryOutcome {
    if !retryable_http(error) {
        RetryOutcome::Permanent
    } else if attempt < max_attempts.max(1) {
        RetryOutcome::Retry
    } else {
        RetryOutcome::Exhausted
    }
}

/// Auth + endpoint needed for JSONEachRow inserts.
pub struct InsertTarget<'a> {
    pub base_url: &'a str,
    pub database: &'a str,
    pub user: &'a str,
    pub password: &'a str,
}

pub async fn insert_json_each_rows(
    client: &Client,
    target: &InsertTarget<'_>,
    table: &str,
    rows: &[String],
    max_response_bytes: usize,
) -> Result<(), ClickHouseHttpError> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut body = rows.join("\n");
    body.push('\n');
    let query = format!("INSERT INTO `{}`.`{}` FORMAT JSONEachRow", target.database, table);
    let response = client
        .post(target.base_url)
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .query(&[("query", query)])
        .basic_auth(target.user, Some(target.password))
        .body(body)
        .send()
        .await?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        let body = read_bounded_text(response, max_response_bytes).await?;
        Err(ClickHouseHttpError::Server {
            status,
            body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
        })
    }
}

pub async fn insert_json_each_rows_with_retry(
    client: &Client,
    target: &InsertTarget<'_>,
    table: &str,
    rows: &[String],
    max_response_bytes: usize,
    max_attempts: usize,
    retry_delay: Duration,
    retried: Option<&AtomicU64>,
) -> Result<(), ClickHouseHttpError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match insert_json_each_rows(client, target, table, rows, max_response_bytes).await {
            Ok(()) => return Ok(()),
            Err(error) => match retry_outcome_http(&error, attempt, max_attempts) {
                RetryOutcome::Retry => {
                    if let Some(counter) = retried {
                        counter.fetch_add(rows.len() as u64, Ordering::Relaxed);
                    }
                    tokio::time::sleep(retry_delay).await;
                }
                RetryOutcome::Exhausted | RetryOutcome::Permanent => return Err(error),
            },
        }
    }
}

pub async fn bounded_response_text(
    response: Response,
    max_response_bytes: usize,
) -> Result<String, ClickHouseHttpError> {
    Ok(read_bounded_text(response, max_response_bytes).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_parsing_rejects_credentials_and_accepts_urls() {
        assert!(parse_clickhouse_endpoint("http://user:pass@127.0.0.1:8123", 8123, "X").is_err());
        assert_eq!(
            parse_clickhouse_endpoint("localhost", 8123, "FEED_ALLOW_PRIVATE_EGRESS_TEST").unwrap(),
            "http://localhost:8123/"
        );
    }
}
