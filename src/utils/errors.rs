// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde::{Deserialize, Serialize};

/// Provider-independent classification of a pipeline failure.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    #[default]
    Unknown,
    Authentication,
    Authorization,
    InvalidRequest,
    RateLimit,
    Quota,
    Connectivity,
    Server,
    Application,
    ContentFiltered,
}

impl ErrorCategory {
    /// Permanent failures require a change to credentials or request settings.
    pub fn is_permanent(self) -> bool {
        matches!(
            self,
            Self::Authentication | Self::Authorization | Self::InvalidRequest
        )
    }

    pub fn from_http_status(status: u16) -> Self {
        match status {
            400 | 404 | 422 => Self::InvalidRequest,
            401 => Self::Authentication,
            402 => Self::Quota,
            403 => Self::Authorization,
            429 => Self::RateLimit,
            500..=599 => Self::Server,
            _ => Self::Unknown,
        }
    }

    pub(crate) fn from_request_error(error: &reqwest::Error) -> Self {
        if let Some(status) = error.status() {
            Self::from_http_status(status.as_u16())
        } else if error.is_connect() || error.is_timeout() {
            Self::Connectivity
        } else {
            Self::Unknown
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_errors_match_upstream_categories() {
        assert!(ErrorCategory::from_http_status(403).is_permanent());
        assert_eq!(ErrorCategory::from_http_status(402), ErrorCategory::Quota);
        assert_eq!(
            ErrorCategory::from_http_status(429),
            ErrorCategory::RateLimit
        );
        assert_eq!(ErrorCategory::from_http_status(503), ErrorCategory::Server);
        assert_eq!(ErrorCategory::from_http_status(307), ErrorCategory::Unknown);
    }
}
