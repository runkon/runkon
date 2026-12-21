//! [`ErrorBody`], and which status each refusal, denial and failure gets.

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::http::header::WWW_AUTHENTICATE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use runkon_ops::{Refusal, RefusalKind, RefusedId};
use serde::{Deserialize, Serialize};

use crate::auth::{Denied, Reason};

/// The body of every error the routes answer with, except axum's own 404 and 405.
///
/// Programs decide by `code`, which is stable. The wording of `message` may change in any
/// release.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct ErrorBody {
    /// What went wrong, such as `unknown_pool`. A release may add codes.
    pub code: String,
    /// What went wrong, for a person.
    pub message: String,
    /// The ids the error is about, as the caller gave them. Empty for an error that isn't an
    /// operation's refusal.
    pub ids: Vec<RefusedId>,
    /// The status of what a refusal is about, when that is its reason: a gate's status for
    /// `gate_not_waiting`, a run's for `run_ended`. Left out otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

/// The errors that aren't an operation's refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApiCode {
    ForeignHost,
    ForeignOrigin,
    Unauthenticated,
    Forbidden,
    MalformedBody,
    BodyTooLarge,
    UnsupportedMediaType,
    InvalidBody,
    InvalidQuery,
    Failed,
}

impl ApiCode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ForeignHost => "foreign_host",
            Self::ForeignOrigin => "foreign_origin",
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::MalformedBody => "malformed_body",
            Self::BodyTooLarge => "body_too_large",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::InvalidBody => "invalid_body",
            Self::InvalidQuery => "invalid_query",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::ForeignHost | Self::ForeignOrigin | Self::Forbidden => StatusCode::FORBIDDEN,
            Self::Unauthenticated => StatusCode::UNAUTHORIZED,
            Self::MalformedBody => StatusCode::BAD_REQUEST,
            Self::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::InvalidBody | Self::InvalidQuery => StatusCode::UNPROCESSABLE_ENTITY,
            Self::Failed => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// The message, where nothing says it more precisely.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::ForeignHost => "this server doesn't answer for that host",
            Self::ForeignOrigin => "a page of that origin may not make changes here",
            Self::Unauthenticated => "log in first",
            Self::Forbidden => "you may not do this",
            Self::MalformedBody => "the body isn't valid JSON",
            Self::BodyTooLarge => "the body is too large",
            Self::UnsupportedMediaType => "the body must be application/json",
            Self::InvalidBody => "the body doesn't have the right fields",
            Self::InvalidQuery => "the query string has a wrong value",
            Self::Failed => "something went wrong on the server; its log says what",
        }
    }
}

/// The status for a kind of refusal.
pub(crate) fn refusal_status(kind: RefusalKind) -> StatusCode {
    match kind {
        RefusalKind::NotFound => StatusCode::NOT_FOUND,
        RefusalKind::Conflict => StatusCode::CONFLICT,
        RefusalKind::Invalid => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

/// An error on its way to the caller.
#[derive(Debug)]
pub(crate) struct ApiError {
    status: StatusCode,
    /// Boxed to keep the `Err` of a handler's `Result` small.
    body: Box<ErrorBody>,
    challenge: Option<HeaderValue>,
}

impl ApiError {
    pub(crate) fn new(code: ApiCode) -> Self {
        Self::with_message(code, code.message())
    }

    /// `invalid_query`, saying what is wrong.
    pub(crate) fn invalid_query(message: impl Into<String>) -> Self {
        Self::with_message(ApiCode::InvalidQuery, message)
    }

    fn with_message(code: ApiCode, message: impl Into<String>) -> Self {
        Self {
            status: code.status(),
            body: Box::new(ErrorBody {
                code: code.as_str().to_string(),
                message: message.into(),
                ids: Vec::new(),
                status: None,
            }),
            challenge: None,
        }
    }
}

impl From<Refusal> for ApiError {
    fn from(refusal: Refusal) -> Self {
        Self {
            status: refusal_status(refusal.code.kind()),
            body: Box::new(ErrorBody {
                code: refusal.code.as_str().to_string(),
                message: refusal.message,
                ids: refusal.ids,
                status: refusal.status,
            }),
            challenge: None,
        }
    }
}

impl From<Denied> for ApiError {
    fn from(denied: Denied) -> Self {
        match denied.reason {
            Reason::Unauthenticated { challenge } => Self {
                challenge: Some(challenge),
                ..Self::with_message(ApiCode::Unauthenticated, denied.message)
            },
            Reason::Forbidden => Self::with_message(ApiCode::Forbidden, denied.message),
        }
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        match &rejection {
            JsonRejection::JsonDataError(_) => {
                Self::with_message(ApiCode::InvalidBody, rejection.body_text())
            }
            JsonRejection::JsonSyntaxError(_) => {
                Self::with_message(ApiCode::MalformedBody, rejection.body_text())
            }
            JsonRejection::MissingJsonContentType(_) => Self::new(ApiCode::UnsupportedMediaType),
            _ if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                Self::new(ApiCode::BodyTooLarge)
            }
            _ => Self::with_message(ApiCode::MalformedBody, "the body couldn't be read"),
        }
    }
}

impl From<QueryRejection> for ApiError {
    fn from(rejection: QueryRejection) -> Self {
        Self::with_message(ApiCode::InvalidQuery, rejection.body_text())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(*self.body)).into_response();
        if let Some(challenge) = self.challenge {
            response.headers_mut().insert(WWW_AUTHENTICATE, challenge);
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_of_refusal_has_its_status() {
        assert_eq!(refusal_status(RefusalKind::NotFound), 404);
        assert_eq!(refusal_status(RefusalKind::Conflict), 409);
        assert_eq!(refusal_status(RefusalKind::Invalid), 422);
    }

    #[test]
    fn a_refusal_keeps_its_status() {
        let refusal = Refusal::new(runkon_ops::RefusalCode::GateNotWaiting, "answered")
            .with_status("completed");
        let error = ApiError::from(refusal);
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert_eq!(error.body.status.as_deref(), Some("completed"));
        let json = serde_json::to_value(&error.body).unwrap();
        assert_eq!(json["status"], "completed");

        let plain = ApiError::new(ApiCode::Forbidden);
        let json = serde_json::to_value(&plain.body).unwrap();
        assert!(json.get("status").is_none(), "{json}");
    }

    #[test]
    fn a_denial_sends_the_hosts_challenge_with_a_401_only() {
        let basic = HeaderValue::from_static("Basic realm=\"runkon\"");
        let challenge = |denied: Denied| {
            let response = ApiError::from(denied).into_response();
            (
                response.status().as_u16(),
                response.headers().get(WWW_AUTHENTICATE).cloned(),
            )
        };
        assert_eq!(
            challenge(Denied::unauthenticated("no")),
            (401, Some(HeaderValue::from_static("Bearer")))
        );
        assert_eq!(
            challenge(Denied::unauthenticated("no").with_challenge(basic.clone())),
            (401, Some(basic.clone()))
        );
        assert_eq!(
            challenge(Denied::forbidden("no").with_challenge(basic)),
            (403, None)
        );
    }
}
