//! The JSON-RPC endpoint the loop polls.

use std::{
    convert::Infallible,
    fmt,
    str::FromStr,
    time::Duration,
};

use alloy::{
    providers::RootProvider,
    rpc::client::ClientBuilder,
};
use url::{
    Position,
    Url,
};

use super::{
    deadline::Deadline,
    retry::Retry,
    OneLine,
};

/// The `RPC_URL` setting as given. Reading it never fails, since a parser's
/// error quotes the value it refused and an endpoint's URL often holds its
/// API key; [`RpcUrlSetting::url`] checks it, and its `Debug` names the
/// setting alone.
#[derive(Clone)]
pub struct RpcUrlSetting(String);

impl RpcUrlSetting {
    /// The endpoint this setting names, once it is an `http` or `https` URL.
    pub fn url(&self) -> Result<RpcUrl, RpcUrlError> {
        self.0.parse()
    }
}

impl FromStr for RpcUrlSetting {
    type Err = Infallible;

    fn from_str(url: &str) -> Result<Self, Infallible> {
        Ok(Self(url.to_string()))
    }
}

impl fmt::Debug for RpcUrlSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<RPC_URL>")
    }
}

/// An `http` or `https` JSON-RPC endpoint: the loop polls over HTTP. Its
/// URL leaves it only for the HTTP client and [`RpcUrl::redact`], and its
/// `Debug` names the setting alone.
#[derive(Clone, PartialEq, Eq)]
pub struct RpcUrl(Url);

/// An RPC URL the loop cannot poll.
#[derive(Debug, thiserror::Error)]
pub enum RpcUrlError {
    /// Not a URL at all.
    #[error(transparent)]
    Url(#[from] url::ParseError),
    /// A URL of another scheme.
    #[error("has to be http or https, not {0}")]
    Scheme(String),
}

impl RpcUrl {
    /// A client for this endpoint, each call failing once unanswered for
    /// `patience` and sent again after a transient error ([`Retry`]).
    pub fn provider(&self, patience: Duration) -> RootProvider {
        RootProvider::new(
            ClientBuilder::default()
                .layer(Retry(self.clone()))
                .layer(Deadline(patience))
                .http(self.0.clone()),
        )
    }

    /// `error` and its causes as one line, with this endpoint named by its
    /// setting. An HTTP client's error carries the URL it called, without
    /// its `user:password@` but with any key its path or query holds, and
    /// both the process's exit error and `/v1/status` show the line.
    pub fn redact(&self, error: &anyhow::Error) -> String {
        let without_userinfo =
            format!("{}://{}", self.0.scheme(), &self.0[Position::BeforeHost..]);
        error
            .one_line()
            .replace(self.0.as_str(), "<RPC_URL>")
            .replace(&without_userinfo, "<RPC_URL>")
    }
}

impl TryFrom<Url> for RpcUrl {
    type Error = RpcUrlError;

    fn try_from(url: Url) -> Result<Self, RpcUrlError> {
        match url.scheme() {
            "http" | "https" => Ok(Self(url)),
            other => Err(RpcUrlError::Scheme(other.to_string())),
        }
    }
}

impl FromStr for RpcUrl {
    type Err = RpcUrlError;

    fn from_str(url: &str) -> Result<Self, RpcUrlError> {
        Url::parse(url)?.try_into()
    }
}

impl fmt::Debug for RpcUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<RPC_URL>")
    }
}
