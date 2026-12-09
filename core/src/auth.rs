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

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use databend_common_ast::ast::{AuthType, Statement};
use databend_common_ast::parser::statement::{statement, statement_body};
use databend_common_ast::parser::token::{is_ident_continue, TokenKind};
use databend_common_ast::parser::{run_parser, tokenize_sql, Dialect, ParseMode};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use parking_lot::RwLock;
use reqwest::RequestBuilder;
use serde::Serialize;

use crate::error::{Error, Result};

pub trait Auth: Sync + Send {
    fn wrap(&self, builder: RequestBuilder) -> Result<RequestBuilder>;
    /// Remove credentials from a text the server sent back.
    fn redact(&self, _value: &mut String) {}
    /// Remove credentials from every text of an error, including its
    /// metadata. Apply it after the error is complete.
    fn sanitize_error(&self, mut error: Error) -> Error {
        error.map_text(&|text| self.redact(text));
        error
    }
    fn can_reload(&self) -> bool {
        false
    }
    fn username(&self) -> String;
    fn as_basic(&self) -> Option<&BasicAuth> {
        None
    }
}

/// Cheap filter before reading session settings or invoking the SQL parser.
pub(crate) fn looks_like_alter_user(sql: &str) -> bool {
    skip_sql_trivia(sql)
        .and_then(|sql| strip_keyword(sql, "ALTER"))
        .and_then(skip_sql_trivia)
        .and_then(|sql| strip_keyword(sql, "USER"))
        .is_some()
}

fn skip_sql_trivia(mut sql: &str) -> Option<&str> {
    loop {
        // Match the whitespace and comment boundaries in the Databend lexer.
        sql = sql.trim_start_matches([' ', '\t', '\r', '\n', '\x0c']);
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment
                .find(['\n', '\x0c'])
                .map_or("", |end| &comment[end..]);
        } else if sql.starts_with("/*+") {
            // Hints are not ordinary comments. Let the server handle this SQL.
            return None;
        } else if let Some(comment) = sql.strip_prefix("/*") {
            sql = comment.split_once("*/")?.1;
        } else {
            return Some(sql);
        }
    }
}

fn strip_keyword<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    if !sql.get(..keyword.len())?.eq_ignore_ascii_case(keyword) {
        return None;
    }
    let rest = &sql[keyword.len()..];
    if rest.chars().next().is_some_and(is_ident_continue) {
        return None;
    }
    Some(rest)
}

pub struct BasicAuth {
    username: String,
    password: RwLock<SensitiveString>,
}

impl BasicAuth {
    pub fn new(username: impl ToString, password: impl ToString) -> Self {
        Self {
            username: username.to_string(),
            password: RwLock::new(SensitiveString(password.to_string())),
        }
    }

    pub fn set_password(&self, password: SensitiveString) {
        *self.password.write() = password;
    }

    pub fn wrap_with_password(
        &self,
        builder: RequestBuilder,
        password: &SensitiveString,
    ) -> RequestBuilder {
        builder.basic_auth(&self.username, Some(password.inner()))
    }

    pub fn password_change(&self, sql: &str, sql_dialect: Option<&str>) -> Option<SensitiveString> {
        let dialect = match sql_dialect {
            Some(dialect) if dialect.eq_ignore_ascii_case("mysql") => Dialect::MySQL,
            Some(dialect) if dialect.eq_ignore_ascii_case("hive") => Dialect::Hive,
            _ => Dialect::PostgreSQL,
        };
        let tokens = tokenize_sql(sql).ok()?;
        // parse_sql's debug round-trip formats the AST, which is lossy for escaped passwords.
        let stmt = run_parser(&tokens, dialect, ParseMode::Default, false, |input| {
            let (rest, stmt) = statement_body(input)?;
            let rest = match rest[0].kind {
                TokenKind::SemiColon => rest.slice(1..),
                TokenKind::FORMAT => statement(input)?.0,
                _ => rest,
            };
            Ok((rest, stmt))
        })
        .ok()?;
        let Statement::AlterUser(stmt) = stmt else {
            return None;
        };
        if stmt.user.is_some_and(|user| user.username != self.username) {
            return None;
        }
        let auth = stmt.auth_option?;
        if !matches!(
            auth.auth_type,
            None | Some(AuthType::Sha256Password | AuthType::DoubleSha1Password)
        ) {
            return None;
        }
        auth.password.map(SensitiveString::from)
    }
}

impl Auth for BasicAuth {
    fn wrap(&self, builder: RequestBuilder) -> Result<RequestBuilder> {
        Ok(self.wrap_with_password(builder, &self.password.read()))
    }

    fn username(&self) -> String {
        self.username.clone()
    }

    fn as_basic(&self) -> Option<&BasicAuth> {
        Some(self)
    }
}

#[derive(Clone)]
pub struct AccessTokenAuth {
    token: SensitiveString,
}

impl AccessTokenAuth {
    pub fn new(token: impl ToString) -> Self {
        Self {
            token: SensitiveString::from(token.to_string()),
        }
    }
}

impl Auth for AccessTokenAuth {
    fn wrap(&self, builder: RequestBuilder) -> Result<RequestBuilder> {
        Ok(builder.bearer_auth(self.token.inner()))
    }

    fn username(&self) -> String {
        "token".to_string()
    }
}

#[derive(Clone)]
pub struct AccessTokenFileAuth {
    token_file: String,
}

impl AccessTokenFileAuth {
    pub fn new(token_file: impl ToString) -> Self {
        let token_file = token_file.to_string();
        Self { token_file }
    }
}

impl Auth for AccessTokenFileAuth {
    fn wrap(&self, builder: RequestBuilder) -> Result<RequestBuilder> {
        let token = std::fs::read_to_string(&self.token_file).map_err(|e| {
            Error::io(format!(
                "cannot read access token from file {}: {}",
                self.token_file, e
            ))
        })?;
        Ok(builder.bearer_auth(token.trim()))
    }

    fn can_reload(&self) -> bool {
        true
    }

    fn username(&self) -> String {
        "token".to_string()
    }
}

const HEADER_AUTH_METHOD: &str = "X-DATABEND-AUTH-METHOD";
const KEYPAIR_TOKEN_TTL_SECS: u64 = 60;

#[derive(Serialize)]
struct KeyPairClaims {
    sub: String,
    iat: u64,
    exp: u64,
}

#[derive(Clone)]
pub struct KeyPairAuth {
    username: String,
    encoding_key: Arc<EncodingKey>,
    algorithm: Algorithm,
}

impl KeyPairAuth {
    pub fn new(
        username: impl ToString,
        private_key_file: &str,
        passphrase_file: Option<&str>,
    ) -> Result<Self> {
        let pem_data = std::fs::read(private_key_file).map_err(|e| {
            Error::io(format!(
                "cannot read private key from file {}: {}",
                private_key_file, e
            ))
        })?;

        let passphrase = match passphrase_file {
            Some(path) => {
                let p = std::fs::read_to_string(path).map_err(|e| {
                    Error::io(format!("cannot read passphrase from file {}: {}", path, e))
                })?;
                Some(Self::strip_line_ending(p))
            }
            None => None,
        };

        let (encoding_key, algorithm) = Self::parse_private_key(&pem_data, passphrase.as_deref())?;

        Ok(Self {
            username: username.to_string(),
            encoding_key: Arc::new(encoding_key),
            algorithm,
        })
    }

    fn strip_line_ending(mut value: String) -> String {
        if value.ends_with('\n') {
            value.pop();
            if value.ends_with('\r') {
                value.pop();
            }
        }
        value
    }

    fn parse_private_key(
        pem_data: &[u8],
        passphrase: Option<&str>,
    ) -> Result<(EncodingKey, Algorithm)> {
        let pem_str = std::str::from_utf8(pem_data)
            .map_err(|e| Error::io(format!("private key is not valid UTF-8: {e}")))?;

        if let Some(passphrase) = passphrase {
            let pem = Self::parse_pem_block(pem_data, "ENCRYPTED PRIVATE KEY").map_err(|_| {
                Error::io(
                    "encrypted private keys with passphrase must use PKCS#8 PEM (BEGIN ENCRYPTED PRIVATE KEY)".to_string(),
                )
            })?;
            // Encrypted PKCS#8 key — decrypt using pkcs8 crate to get DER.
            Self::parse_encrypted_key(pem.contents(), passphrase)
        } else {
            // Unencrypted key — detect type and use jsonwebtoken's PEM methods
            Self::parse_unencrypted_key(pem_data, pem_str)
        }
    }

    fn parse_encrypted_key(
        encrypted_der: &[u8],
        passphrase: &str,
    ) -> Result<(EncodingKey, Algorithm)> {
        let doc = pkcs8::EncryptedPrivateKeyInfoRef::try_from(encrypted_der)
            .and_then(|encrypted| encrypted.decrypt(passphrase.as_bytes()))
            .map_err(|e| Error::io(format!("failed to decrypt private key: {e}")))?;

        let der_bytes = doc.as_bytes();

        // Try each key type with DER
        // from_*_der returns EncodingKey directly (infallible for the struct construction),
        // but the underlying parsing may still fail at sign time.
        // We try RSA first, then EC, then Ed25519 by attempting to parse the key info.
        // Since from_*_der doesn't validate, we use the OID from the PKCS#8 structure.
        let private_key_info = pkcs8::PrivateKeyInfoRef::try_from(der_bytes)
            .map_err(|e| Error::io(format!("failed to parse PKCS#8 DER: {e}")))?;

        let algorithm_oid = private_key_info.algorithm.oid;

        // RSA: 1.2.840.113549.1.1.1
        const RSA_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
        // EC: 1.2.840.10045.2.1
        const EC_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
        // Ed25519: 1.3.101.112
        const ED25519_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.3.101.112");

        if algorithm_oid == RSA_OID {
            // Ring's from_der expects PKCS#1 RSAPrivateKey DER, not full PKCS#8.
            // Extract the inner private key bytes from PKCS#8 PrivateKeyInfo.
            let rsa_der = private_key_info.private_key.as_bytes();
            Ok((EncodingKey::from_rsa_der(rsa_der), Algorithm::RS256))
        } else if algorithm_oid == EC_OID {
            let (ec_der, algorithm) = Self::rebuild_ec_pkcs8_named_curve(private_key_info)?;
            Ok((EncodingKey::from_ec_der(&ec_der), algorithm))
        } else if algorithm_oid == ED25519_OID {
            Ok((EncodingKey::from_ed_der(der_bytes), Algorithm::EdDSA))
        } else {
            Err(Error::io(format!(
                "unsupported key algorithm OID: {algorithm_oid}"
            )))
        }
    }

    /// Rebuild a named-curve PKCS#8 DER for supported EC keys.
    ///
    /// jsonwebtoken/ring supports ES256 and ES384. Reject explicit parameters or
    /// unsupported curves instead of silently relabeling them with the wrong JWT alg.
    fn rebuild_ec_pkcs8_named_curve(pki: pkcs8::PrivateKeyInfoRef) -> Result<(Vec<u8>, Algorithm)> {
        use pkcs8::der::Encode;

        let (curve_oid, algorithm) = Self::ec_curve_oid_to_algorithm(
            pki.algorithm
                .parameters
                .and_then(|params| params.decode_as::<pkcs8::ObjectIdentifier>().ok()),
        )?;

        let alg_id = pkcs8::AlgorithmIdentifierRef {
            oid: pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1"),
            parameters: Some(pkcs8::der::asn1::AnyRef::from(&curve_oid)),
        };

        let new_pki = pkcs8::PrivateKeyInfo {
            algorithm: alg_id,
            private_key: pki.private_key,
            public_key: pki.public_key,
        };

        let der = new_pki
            .to_der()
            .map_err(|e| Error::io(format!("failed to re-encode EC PKCS#8: {e}")))?;
        Ok((der, algorithm))
    }

    fn ec_curve_oid_to_algorithm(
        curve_oid: Option<pkcs8::ObjectIdentifier>,
    ) -> Result<(pkcs8::ObjectIdentifier, Algorithm)> {
        const P256_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7");
        const P384_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.34");

        match curve_oid {
            Some(P256_OID) => Ok((P256_OID, Algorithm::ES256)),
            Some(P384_OID) => Ok((P384_OID, Algorithm::ES384)),
            Some(curve_oid) => Err(Error::io(format!(
                "unsupported EC private key curve OID: {curve_oid}; supported curves are P-256 and P-384"
            ))),
            None => Err(Error::io(
                "unsupported EC private key parameters: expected named P-256 or P-384 curve"
                    .to_string(),
            )),
        }
    }

    fn parse_sec1_ec_pem(pem_data: &[u8]) -> Result<(Vec<u8>, Algorithm)> {
        use sec1::der::Decode;

        let pem = Self::parse_pem_block(pem_data, "EC PRIVATE KEY")?;
        let ec_key = sec1::EcPrivateKey::from_der(pem.contents())
            .map_err(|e| Error::io(format!("failed to parse EC private key: {e}")))?;

        let curve_oid = ec_key
            .parameters
            .and_then(|params| params.named_curve())
            .ok_or_else(|| {
                Error::io(
                    "unsupported EC private key parameters: expected named P-256 or P-384 curve"
                        .to_string(),
                )
            })?;

        let algorithm = match curve_oid.to_string().as_str() {
            "1.2.840.10045.3.1.7" => Ok(Algorithm::ES256),
            "1.3.132.0.34" => Ok(Algorithm::ES384),
            _ => Err(Error::io(format!(
                "unsupported EC private key curve OID: {curve_oid}; supported curves are P-256 and P-384"
            ))),
        }?;

        Ok((pem.contents().to_vec(), algorithm))
    }

    fn parse_pem_block(pem_data: &[u8], tag: &str) -> Result<pem::Pem> {
        pem::parse_many(pem_data)
            .map_err(|e| Error::io(format!("failed to parse PEM: {e}")))?
            .into_iter()
            .find(|pem| pem.tag() == tag)
            .ok_or_else(|| Error::io(format!("failed to find {tag} PEM block")))
    }

    fn parse_unencrypted_key(pem_data: &[u8], pem_str: &str) -> Result<(EncodingKey, Algorithm)> {
        if pem_str.contains("RSA PRIVATE KEY") {
            // PKCS#1 RSA key. Select the key block when PEM bundles include
            // another block before the private key.
            let pem = Self::parse_pem_block(pem_data, "RSA PRIVATE KEY")?;
            let key_pem = pem::encode(&pem);
            let key = EncodingKey::from_rsa_pem(key_pem.as_bytes())
                .map_err(|e| Error::io(format!("failed to parse RSA private key: {e}")))?;
            return Ok((key, Algorithm::RS256));
        }

        if pem_str.contains("EC PRIVATE KEY") {
            use pkcs8::der::Encode;

            // SEC1 EC key. Choose the JWT alg from the curve instead of
            // advertising the wrong alg for non-P-256 keys.
            let (ec_private_key_der, algorithm) = Self::parse_sec1_ec_pem(pem_data)?;
            let pkcs8_der = pkcs8::PrivateKeyInfo {
                algorithm: pkcs8::AlgorithmIdentifierRef {
                    oid: pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1"),
                    parameters: Some(pkcs8::der::asn1::AnyRef::from(&match algorithm {
                        Algorithm::ES256 => {
                            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7")
                        }
                        Algorithm::ES384 => pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.34"),
                        _ => unreachable!(),
                    })),
                },
                private_key: pkcs8::der::asn1::OctetStringRef::new(&ec_private_key_der)
                    .map_err(|e| Error::io(format!("failed to wrap EC private key: {e}")))?,
                public_key: None::<pkcs8::der::asn1::BitStringRef<'_>>,
            }
            .to_der()
            .map_err(|e| Error::io(format!("failed to re-encode EC PKCS#8: {e}")))?;
            return Ok((EncodingKey::from_ec_der(&pkcs8_der), algorithm));
        }

        // PKCS#8 "BEGIN PRIVATE KEY" — parse OID to determine key type,
        // then use from_*_der with full PKCS#8 DER (from_ec_pem has issues with PKCS#8 EC keys)
        let pem_parsed = Self::parse_pem_block(pem_data, "PRIVATE KEY")?;
        let der_bytes = pem_parsed.contents();

        let private_key_info = pkcs8::PrivateKeyInfoRef::try_from(der_bytes)
            .map_err(|e| Error::io(format!("failed to parse PKCS#8 DER: {e}")))?;

        let algorithm_oid = private_key_info.algorithm.oid;

        const RSA_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
        const EC_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
        const ED25519_OID: pkcs8::ObjectIdentifier =
            pkcs8::ObjectIdentifier::new_unwrap("1.3.101.112");

        if algorithm_oid == RSA_OID {
            // Ring's from_der expects PKCS#1 RSAPrivateKey DER, not full PKCS#8.
            // Extract the inner private key bytes from PKCS#8 PrivateKeyInfo.
            let rsa_der = private_key_info.private_key.as_bytes();
            Ok((EncodingKey::from_rsa_der(rsa_der), Algorithm::RS256))
        } else if algorithm_oid == EC_OID {
            let (ec_der, algorithm) = Self::rebuild_ec_pkcs8_named_curve(private_key_info)?;
            Ok((EncodingKey::from_ec_der(&ec_der), algorithm))
        } else if algorithm_oid == ED25519_OID {
            Ok((EncodingKey::from_ed_der(der_bytes), Algorithm::EdDSA))
        } else {
            Err(Error::io(format!(
                "unsupported key algorithm OID: {algorithm_oid}"
            )))
        }
    }

    fn generate_jwt(&self) -> Result<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::io(format!("system time error: {e}")))?
            .as_secs();

        let claims = KeyPairClaims {
            sub: self.username.clone(),
            iat: now,
            exp: now + KEYPAIR_TOKEN_TTL_SECS,
        };

        let header = Header::new(self.algorithm);
        encode(&header, &claims, &self.encoding_key)
            .map_err(|e| Error::io(format!("failed to sign JWT: {e}")))
    }
}

impl Auth for KeyPairAuth {
    fn wrap(&self, builder: RequestBuilder) -> Result<RequestBuilder> {
        let token = self.generate_jwt()?;
        Ok(builder
            .bearer_auth(token)
            .header(HEADER_AUTH_METHOD, "keypair"))
    }

    fn can_reload(&self) -> bool {
        true
    }

    fn username(&self) -> String {
        self.username.clone()
    }
}

#[derive(::serde::Deserialize, ::serde::Serialize)]
#[serde(from = "String", into = "String")]
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SensitiveString(String);

impl From<String> for SensitiveString {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for SensitiveString {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl From<SensitiveString> for String {
    fn from(value: SensitiveString) -> Self {
        value.0
    }
}

impl std::fmt::Display for SensitiveString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "**REDACTED**")
    }
}

impl std::fmt::Debug for SensitiveString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // we keep the double quotes here to keep the String behavior
        write!(f, "\"**REDACTED**\"")
    }
}

impl SensitiveString {
    #[must_use]
    pub fn inner(&self) -> &str {
        self.0.as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialization() {
        let json_value = "\"foo\"";
        let value: SensitiveString = serde_json::from_str(json_value).unwrap();
        let result: String = serde_json::to_string(&value).unwrap();
        assert_eq!(result, json_value);
    }

    #[test]
    fn detects_alter_user_prefix_without_parsing_sql() {
        for sql in [
            "ALTER USER alice",
            " \t/* comment */ aLtEr/* inner */uSeR USER()",
            "-- leading comment\nalter -- inner comment\x0cuser 'alice'",
        ] {
            assert!(looks_like_alter_user(sql), "{sql}");
        }
        let many_comments = format!("{}ALTER USER alice", "/* comment */".repeat(4096));
        assert!(looks_like_alter_user(&many_comments));

        for sql in [
            "SELECT 'ALTER USER'",
            "ALTER TABLE users",
            "ALTERATION USER alice",
            "ALTER USER_NAME alice",
            "ALTER USER$1 alice",
            "ALTER USER名 alice",
            "abéc ALTER USER alice",
            "ALTER abéc",
            "/* unterminated ALTER USER alice",
            "ALTER /* unterminated USER alice",
            "-- ALTER USER alice",
            "/*+ hint */ ALTER USER alice",
            "ALTER /*+ hint */ USER alice",
        ] {
            assert!(!looks_like_alter_user(sql), "{sql}");
        }
    }

    #[test]
    fn parse_current_user_password_change() {
        let auth = BasicAuth::new("alice", "old");
        for (sql, dialect, expected) in [
            (
                r"/* comment */ aLtEr/* inner */USER USER() IDENTIFIED BY 'p''ass\\word';",
                None,
                r"p'ass\word",
            ),
            (
                "ALTER USER 'alice'@'%' IDENTIFIED WITH sha256_password BY 'new'",
                None,
                "new",
            ),
            (
                r#"ALTER USER alice IDENTIFIED WITH double_sha1_password BY "new""#,
                Some("MySQL"),
                "new",
            ),
        ] {
            assert!(looks_like_alter_user(sql));
            assert_eq!(auth.password_change(sql, dialect), Some(expected.into()));
        }
    }

    #[test]
    fn ignore_sql_that_does_not_change_current_password() {
        let auth = BasicAuth::new("alice", "old");
        for sql in [
            "ALTER USER bob IDENTIFIED BY 'new'",
            "ALTER USER 'ALICE' IDENTIFIED BY 'new'",
            "ALTER USER alice WITH MUST_CHANGE_PASSWORD = TRUE",
            "ALTER USER alice IDENTIFIED WITH no_password",
            "ALTER USER alice IDENTIFIED WITH jwt BY 'token'",
            "ALTER USER alice IDENTIFIED BY ?",
            "ALTER USER alice IDENTIFIED BY 'new'; SELECT 1",
            "SELECT 'ALTER USER alice IDENTIFIED BY ''new'''",
        ] {
            assert_eq!(auth.password_change(sql, None), None, "{sql}");
        }
    }

    #[test]
    fn hide_content() {
        let value = SensitiveString("hello world".to_string());
        let display = format!("{value}");
        assert_eq!(display, "**REDACTED**");
        let debug = format!("{value:?}");
        assert_eq!(debug, "\"**REDACTED**\"");
    }

    #[test]
    fn keypair_auth_rsa() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        // Generate a test RSA private key in PKCS#8 format using openssl command
        // Note: `openssl genrsa` outputs PKCS#1 which may have compatibility issues
        // with some versions of ring. Using genpkey ensures PKCS#8 format.
        let output = std::process::Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
            ])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => {
                // Skip test if openssl is not available
                return;
            }
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&output.stdout).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.username(), "testuser");
        assert!(auth.can_reload());
        assert_eq!(auth.algorithm, Algorithm::RS256);

        // Verify JWT can be generated
        let token = auth.generate_jwt().unwrap();
        assert!(!token.is_empty());

        // Verify JWT structure (header.payload.signature)
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_rsa_pkcs1_bundle_selects_private_key_block() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let output = std::process::Command::new("openssl")
            .args(["genrsa", "2048"])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return,
        };

        let pem_str = String::from_utf8_lossy(&output.stdout);
        if !pem_str.contains("RSA PRIVATE KEY") {
            return;
        }

        let key = prepend_dummy_public_key_pem(&output.stdout);
        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::RS256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_rsa_pkcs1() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        // Generate a PKCS#1 RSA key (BEGIN RSA PRIVATE KEY)
        let output = std::process::Command::new("openssl")
            .args(["genrsa", "2048"])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return,
        };

        let pem_str = String::from_utf8_lossy(&output.stdout);
        if !pem_str.contains("RSA PRIVATE KEY") {
            // Skip if openssl outputs PKCS#8 format instead
            return;
        }

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&output.stdout).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::RS256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    fn prepend_dummy_public_key_pem(key: &[u8]) -> Vec<u8> {
        let mut bundle = pem::encode(&pem::Pem::new("PUBLIC KEY", vec![1, 2, 3])).into_bytes();
        bundle.extend_from_slice(key);
        bundle
    }

    fn gen_sec1_ec_private_key(curve: &str) -> Option<Vec<u8>> {
        gen_sec1_ec_private_key_with_params(curve, false)
    }

    fn gen_sec1_ec_private_key_with_params(curve: &str, include_params: bool) -> Option<Vec<u8>> {
        let mut args = vec!["ecparam", "-name", curve, "-genkey"];
        if !include_params {
            args.push("-noout");
        }
        let output = std::process::Command::new("openssl")
            .args(args)
            .output()
            .ok()?;
        output.status.success().then_some(output.stdout)
    }

    fn gen_ec_private_key(curve: &str, encrypted: bool) -> Option<Vec<u8>> {
        let mut args = vec![
            "genpkey",
            "-algorithm",
            "EC",
            "-pkeyopt",
            curve,
            "-pkeyopt",
            "ec_param_enc:named_curve",
        ];
        if encrypted {
            args.extend([
                "-aes-256-cbc",
                "-pass",
                "pass:testpass",
                "-v2prf",
                "hmacWithSHA256",
            ]);
        }

        let output = std::process::Command::new("openssl")
            .args(args)
            .output()
            .ok()?;
        output.status.success().then_some(output.stdout)
    }

    #[test]
    fn keypair_auth_pkcs8_bundle_selects_private_key_block() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_ec_private_key("ec_paramgen_curve:P-256", false) else {
            return;
        };
        let key = prepend_dummy_public_key_pem(&key);

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_ec() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_ec_private_key("ec_paramgen_curve:P-256", false) else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_ec_p384() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_ec_private_key("ec_paramgen_curve:P-384", false) else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES384);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_sec1_ec_with_parameters_block() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_sec1_ec_private_key_with_params("prime256v1", true) else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_sec1_ec_p384() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_sec1_ec_private_key("secp384r1") else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES384);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_encrypted_ec_p384() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_ec_private_key("ec_paramgen_curve:P-384", true) else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let mut pass_file = NamedTempFile::new().unwrap();
        pass_file.write_all(b"testpass\n").unwrap();

        let auth = KeyPairAuth::new(
            "testuser",
            key_file.path().to_str().unwrap(),
            Some(pass_file.path().to_str().unwrap()),
        )
        .unwrap();
        assert_eq!(auth.algorithm, Algorithm::ES384);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_rejects_unsupported_ec_curves() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let Some(key) = gen_ec_private_key("ec_paramgen_curve:P-521", false) else {
            return;
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let err = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None)
            .err()
            .expect("unsupported EC curve should be rejected");
        assert!(
            err.to_string()
                .contains("unsupported EC private key curve OID"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn keypair_auth_ed25519() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        // Generate a test Ed25519 private key
        let output = std::process::Command::new("openssl")
            .args(["genpkey", "-algorithm", "ed25519"])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return,
        };

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&output.stdout).unwrap();

        let auth = KeyPairAuth::new("testuser", key_file.path().to_str().unwrap(), None).unwrap();
        assert_eq!(auth.algorithm, Algorithm::EdDSA);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_encrypted_pkcs8_bundle_selects_private_key_block() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let output = std::process::Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
                "-aes-256-cbc",
                "-pass",
                "pass: testpass ",
                "-v2prf",
                "hmacWithSHA256",
            ])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return,
        };

        let key = prepend_dummy_public_key_pem(&output.stdout);
        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&key).unwrap();

        let mut pass_file = NamedTempFile::new().unwrap();
        pass_file.write_all(b" testpass \n").unwrap();

        let auth = KeyPairAuth::new(
            "testuser",
            key_file.path().to_str().unwrap(),
            Some(pass_file.path().to_str().unwrap()),
        )
        .unwrap();
        assert_eq!(auth.algorithm, Algorithm::RS256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn keypair_auth_encrypted_key() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        // Generate an encrypted RSA private key with scrypt KDF (supported by pkcs8 crate)
        let output = std::process::Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
                "-aes-256-cbc",
                "-pass",
                "pass:testpass",
                "-v2prf",
                "hmacWithSHA256",
            ])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return,
        };

        // Check if the generated key is actually encrypted
        let pem_str = String::from_utf8_lossy(&output.stdout);
        if !pem_str.contains("ENCRYPTED") {
            return;
        }

        let mut key_file = NamedTempFile::new().unwrap();
        key_file.write_all(&output.stdout).unwrap();

        let mut pass_file = NamedTempFile::new().unwrap();
        pass_file.write_all(b"testpass\n").unwrap();

        let auth = KeyPairAuth::new(
            "testuser",
            key_file.path().to_str().unwrap(),
            Some(pass_file.path().to_str().unwrap()),
        )
        .unwrap();
        assert_eq!(auth.algorithm, Algorithm::RS256);

        let token = auth.generate_jwt().unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
    }
}
