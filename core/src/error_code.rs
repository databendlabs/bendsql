// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::sql_state::{find_server_sql_state, gateway_sql_state, is_valid, GATEWAY_NOT_FORWARDED};
use serde::Deserialize;
use std::fmt::{Display, Formatter};

/// Who produced an error body.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ErrorOrigin {
    /// A Databend query node, possibly relayed by a gateway.
    #[default]
    Databend,
    /// The Databend Cloud gateway itself.
    Gateway,
}

/// An error reported in a response body.
///
/// Databend sends `{"code", "message", "detail", "sql_state"}`. The Databend
/// Cloud gateway sends `{"kind", "message"}` for its own errors, and a
/// `code` of its own numbering for management SQL; see [`ErrorOrigin`].
#[derive(Deserialize, Debug, Clone)]
#[non_exhaustive]
pub struct ErrorCode {
    #[serde(default)]
    pub code: Option<u16>,
    /// The gateway's error kind, such as `WarehouseNotFound`.
    #[serde(default)]
    pub kind: Option<String>,
    pub message: String,
    #[serde(default)]
    pub detail: Option<String>,
    /// Sent by servers since databendlabs/databend#21349.
    #[serde(default)]
    pub sql_state: Option<String>,
    #[serde(skip)]
    pub origin: ErrorOrigin,
}

impl ErrorCode {
    /// Mark this error as produced by the gateway when `from_gateway`, or
    /// when it has a gateway `kind`.
    pub(crate) fn with_origin(mut self, from_gateway: bool) -> Self {
        if from_gateway || self.kind.is_some() {
            self.origin = ErrorOrigin::Gateway;
        }
        self
    }

    /// A gateway error raised before forwarding the request to a warehouse.
    pub(crate) fn proves_not_forwarded(&self) -> bool {
        self.origin == ErrorOrigin::Gateway
            && self
                .kind
                .as_deref()
                .is_some_and(|kind| GATEWAY_NOT_FORWARDED.contains(&kind))
    }

    /// The SQLSTATE the sender gave, or the one of its code or kind. `None`
    /// if none is known: gateway codes are not Databend codes.
    pub fn sql_state(&self) -> Option<&str> {
        if let Some(state) = self.sql_state.as_deref().filter(|s| is_valid(s)) {
            return Some(state);
        }
        match self.origin {
            ErrorOrigin::Databend => self.code.and_then(find_server_sql_state),
            ErrorOrigin::Gateway => self.kind.as_deref().and_then(gateway_sql_state),
        }
    }
}

/// try to decode to this when status code is not 200.
/// so the error field is expect to exist.
#[derive(Deserialize, Debug)]
pub struct ResponseWithErrorCode {
    pub error: ErrorCode,
}

impl Display for ErrorCode {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if let Some(code) = self.code {
            write!(f, "[{code}]")?;
        } else if let Some(kind) = &self.kind {
            write!(f, "[{kind}]")?;
        }
        write!(f, "{}", self.message)?;
        match &self.detail {
            Some(d) if !d.is_empty() => write!(f, "\n{d}"),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ErrorCode;

    #[test]
    fn sql_state_prefers_the_server_value() {
        let decode = |json: &str| serde_json::from_str::<ErrorCode>(json).unwrap();
        // Older servers send no SQLSTATE: map it from the code.
        let old = decode(r#"{"code": 1025, "message": "Unknown table"}"#);
        assert_eq!(old.sql_state(), Some("42P01"));
        let new = decode(r#"{"code": 1025, "message": "Unknown table", "sql_state": "XXXXX"}"#);
        assert_eq!(new.sql_state(), Some("XXXXX"));
        // Gateway management SQL numbers its codes on its own.
        let gateway = decode(r#"{"code": 1004, "message": "Syntax error"}"#).with_origin(true);
        assert_eq!(gateway.sql_state(), None);
        let gateway =
            decode(r#"{"kind": "WarehouseNotFound", "message": "no"}"#).with_origin(false);
        assert_eq!(gateway.origin, super::ErrorOrigin::Gateway);
        assert_eq!(gateway.sql_state(), Some("42704"));
        assert_eq!(gateway.to_string(), "[WarehouseNotFound]no");
    }
}
