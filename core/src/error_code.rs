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

use crate::sql_state::server_sql_state;
use serde::Deserialize;
use std::fmt::{Display, Formatter};

#[derive(Deserialize, Debug, Clone)]
pub struct ErrorCode {
    pub code: u16,
    pub message: String,
    pub detail: Option<String>,
    /// Sent by servers since databendlabs/databend#21349.
    #[serde(default)]
    pub sql_state: Option<String>,
}

impl ErrorCode {
    /// The SQLSTATE sent by the server, or the one of `code` for older
    /// servers.
    pub fn sql_state(&self) -> &str {
        match &self.sql_state {
            Some(state) if state.len() == 5 => state,
            _ => server_sql_state(self.code),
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
        match &self.detail {
            Some(d) if !d.is_empty() => {
                write!(f, "[{}]{}\n{}", self.code, self.message, d)
            }
            _ => write!(f, "[{}]{}", self.code, self.message,),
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
        assert_eq!(old.sql_state(), "42P01");
        let new = decode(r#"{"code": 1025, "message": "Unknown table", "sql_state": "XXXXX"}"#);
        assert_eq!(new.sql_state(), "XXXXX");
    }
}
