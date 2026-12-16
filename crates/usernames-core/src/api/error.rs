//! How the API refuses: one envelope for every refusal, its extractors'
//! included.

use std::fmt;

use axum::{
    extract::{
        rejection::{
            BytesRejection,
            PathRejection,
            QueryRejection,
        },
        FromRequestParts,
        Path,
        Query,
    },
    http::{
        request::Parts,
        StatusCode,
    },
    response::{
        IntoResponse,
        Response,
    },
    Json,
};
use libid_identity::HandleError;
use serde::de::DeserializeOwned;

use super::model::{
    ErrorBody,
    ErrorCode,
    ErrorDetail,
};
use crate::{
    db::{
        campaign::{
            ActivityError,
            QUERY_CANCELED,
        },
        InvalidCursor,
    },
    lag::Staleness,
    referral::InvalidCode,
};
/// A refusal: its status, and the code and prose of the [`ErrorBody`] it
/// renders as.
pub struct ApiError {
    status: StatusCode,
    code: ErrorCode,
    message: String,
    /// The operator-facing cause, logged when the response renders and never
    /// serialized to the client.
    source: Option<sqlx::Error>,
}

impl ApiError {
    /// A final read with no final binding that withheld a chain: its newest
    /// write is not final, or its index is behind its final block.
    pub(crate) fn handle_not_final() -> Self {
        Self::not_found(
            ErrorCode::HandleNotFinal,
            "a chain in scope is not final for this node yet",
        )
    }

    pub(crate) fn not_found(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code,
            message: message.into(),
            source: None,
        }
    }

    pub(crate) fn bad_request(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            message: message.into(),
            source: None,
        }
    }

    /// A stored value this build cannot read back. Logged with `what` where
    /// it is found; the client gets the same opaque 500 as a database error.
    pub fn internal(what: impl fmt::Display) -> Self {
        tracing::error!(%what, "unreadable stored value");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: ErrorCode::Internal,
            message: "internal error".into(),
            source: None,
        }
    }

    /// A request without a key the route answers. No detail: which half
    /// failed is nothing a caller without the key should learn.
    pub(crate) fn unauthorized() -> Self {
        Self::refusal(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "unauthorized",
        )
    }

    /// A body the route could not read: over its size, or cut off.
    pub(crate) fn body_unreadable(rejection: BytesRejection) -> Self {
        match rejection.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Self::refusal(
                StatusCode::PAYLOAD_TOO_LARGE,
                ErrorCode::InvalidArgument,
                "the body is larger than the route reads",
            ),
            _ => Self::campaign_body(),
        }
    }

    /// A body that is not a campaign request. Fixed text: a parser's message
    /// can quote the value it refused.
    pub(crate) fn campaign_body() -> Self {
        Self::bad_request(
            ErrorCode::InvalidArgument,
            "the body is not a campaign request: one identifier list, `from` and `to`",
        )
    }

    /// More identifiers than one request may carry.
    pub(crate) fn too_many_identifiers() -> Self {
        Self::bad_request(
            ErrorCode::InvalidArgument,
            "a request carries at most 1000 identifiers",
        )
    }

    /// Every campaign batch slot stayed taken for the route's wait.
    pub(crate) fn campaign_busy() -> Self {
        Self::refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Busy,
            "the route is answering other batches; send one or two at a time and retry",
        )
    }

    /// A campaign batch whose read ran past its deadline.
    pub(crate) fn campaign_deadline() -> Self {
        Self::refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Busy,
            "the batch took longer than the route allows; retry it, or send fewer identifiers",
        )
    }

    /// A request still unanswered when the API's request timeout ran out.
    pub fn timed_out() -> Self {
        Self::refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Busy,
            "the request took longer than the API allows; retry it",
        )
    }

    /// A period that holds no time.
    pub(crate) fn empty_period() -> Self {
        Self::bad_request(ErrorCode::InvalidArgument, "`from` must be before `to`")
    }

    /// A Telegram id with a leading zero.
    pub(crate) fn padded_telegram_id() -> Self {
        Self::bad_request(
            ErrorCode::InvalidArgument,
            "a Telegram id is its decimal digits, with no leading zero",
        )
    }

    fn refusal(status: StatusCode, code: ErrorCode, message: &str) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            source: None,
        }
    }

    /// A referral code no bound handle node starts.
    pub(crate) fn code_not_issued() -> Self {
        Self::not_found(
            ErrorCode::CodeNotIssued,
            "no chain has bound a handle this code names",
        )
    }

    /// A referral code two or more bound handle nodes start: it names none.
    pub(crate) fn code_ambiguous() -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: ErrorCode::CodeAmbiguous,
            message: "more than one bound handle starts with this code; ask for its longer code".into(),
            source: None,
        }
    }

    /// The stats computation failed moments ago and is not run again yet.
    pub(crate) fn stats_backing_off() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::StatsBackingOff,
            message: "the stats computation failed moments ago and runs again shortly"
                .into(),
            source: None,
        }
    }

    /// `chain`'s index may not answer by the ENS gateway's rule: too far
    /// behind, its indexer's report expired, or unable to say.
    pub(crate) fn stale(chain: i64, why: &Staleness) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::Stale,
            message: format!("chain {chain}: {}", why.message()),
            source: None,
        }
    }

    pub(crate) fn not_synced(chain: Option<i64>) -> Self {
        let message = match chain {
            Some(chain) => {
                format!("no indexer has finished a first window on chain {chain}")
            }
            None => "no indexer has finished a first window on any chain".to_string(),
        };
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::NotSynced,
            message,
            source: None,
        }
    }
}

impl fmt::Display for ApiError {
    /// The status and message, and the database's cause when there is one.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.status, self.message)?;
        match &self.source {
            Some(source) => write!(f, ": {source}"),
            None => Ok(()),
        }
    }
}

/// Text the platform could never hold, refused the way the contract's
/// `resolveHandle` answers it — the zero address, so a 404 and not a 400:
/// "nobody holds this", not "you asked wrong".
impl From<HandleError> for ApiError {
    fn from(e: HandleError) -> Self {
        Self::not_found(
            ErrorCode::HandleImpossible,
            format!("no handle can exist on this platform for this text: {e}"),
        )
    }
}

/// A path segment axum could not take apart, such as invalid UTF-8: a 400 in
/// the envelope, or the 500 of a route that names no such segment.
impl From<PathRejection> for ApiError {
    fn from(rejection: PathRejection) -> Self {
        if rejection.status().is_server_error() {
            Self::internal(rejection.body_text())
        } else {
            Self::bad_request(ErrorCode::InvalidPath, rejection.body_text())
        }
    }
}

/// A query string axum could not take apart, such as a repeated key.
impl From<QueryRejection> for ApiError {
    fn from(rejection: QueryRejection) -> Self {
        Self::bad_request(ErrorCode::InvalidQuery, rejection.body_text())
    }
}

impl From<InvalidCursor> for ApiError {
    fn from(e: InvalidCursor) -> Self {
        Self::bad_request(ErrorCode::InvalidCursor, e.to_string())
    }
}

impl From<InvalidCode> for ApiError {
    fn from(e: InvalidCode) -> Self {
        Self::bad_request(ErrorCode::InvalidCode, e.to_string())
    }
}

impl From<ActivityError> for ApiError {
    fn from(error: ActivityError) -> Self {
        match error {
            ActivityError::Deadline => Self::campaign_deadline(),
            ActivityError::Database(error) => error.into(),
        }
    }
}

impl From<sqlx::Error> for ApiError {
    // A pure conversion: the logging happens where the error is handled
    // (IntoResponse), not as a side effect of the type change.
    fn from(e: sqlx::Error) -> Self {
        let canceled = e
            .as_database_error()
            .and_then(|error| error.code())
            .is_some_and(|code| code == QUERY_CANCELED);
        let (status, code, message) = if canceled {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::Busy,
                "a read took longer than the API allows; retry it",
            )
        } else {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::Internal,
                "internal error",
            )
        };
        Self {
            status,
            code,
            message: message.into(),
            source: Some(e),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // A statement stopped at its deadline is load, not a fault.
        match (&self.source, self.code) {
            (Some(error), ErrorCode::Busy) => {
                tracing::warn!(%error, "query stopped at its deadline")
            }
            (Some(error), _) => tracing::error!(%error, "query failed"),
            (None, _) => {}
        }
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.code,
                message: self.message,
            },
        };
        (self.status, Json(body)).into_response()
    }
}

/// `Path`, refused in the API's envelope instead of axum's plain text.
pub struct ApiPath<T>(pub T);

impl<T, S> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        let Path(value) = Path::<T>::from_request_parts(parts, state).await?;
        Ok(Self(value))
    }
}

/// `Query`, refused in the API's envelope instead of axum's plain text.
pub struct ApiQuery<T>(pub T);

impl<T, S> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        let Query(value) = Query::<T>::from_request_parts(parts, state).await?;
        Ok(Self(value))
    }
}
