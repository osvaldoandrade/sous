//! The signature of a publish: the payload a signing key signs, and the
//! `X-CS-Signature` header that carries the signature.
//!
//! The server verifies a publish against the configuration the version is
//! stored with: the `config` of the request with the manifest's defaults
//! filled in. [`Functions::deploy`](crate::services::Functions::deploy)
//! sends that configuration whole, so what is signed and what is stored are
//! the same. The layout is the one of `wiki/Managing-Functions-Signing-and-SBOM.md`:
//!
//! ```text
//! "cs.bundle.signature.v2\0"
//! u32 big-endian length | kid
//! u32 big-endian length | bundle sha256 (32 raw bytes)
//! u32 big-endian length | tenant
//! u32 big-endian length | namespace
//! u32 big-endian length | function
//! u32 big-endian length | sha256 of the canonical configuration (32 raw bytes)
//! ```
//!
//! The canonical configuration is the JSON object of every member of
//! [`VersionConfig`], with a list or an object it leaves out written as `[]`
//! or `{}`, the durability there only when it is not the default, `sync`, and
//! the logs only when they are not the default, `end`, and the sampling only
//! when there is a policy, with every member of it, serialized with the JSON
//! Canonicalization Scheme of RFC 8785.
//!
//! With the feature `ed25519`, `Ed25519Signer` signs with a key of
//! [`SigningKeys::rotate`](crate::services::SigningKeys::rotate).

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::types::{Durability, Logs, SamplingPolicy, VersionConfig};

/// The magic that starts every payload of this layout.
const MAGIC: &[u8] = b"cs.bundle.signature.v2\0";

/// What a signature of a publish covers, besides the id of the key.
#[derive(Clone, PartialEq)]
pub struct SignRequest {
    /// The SHA-256 of the canonical bundle the version is published with.
    pub bundle_sha256: [u8; 32],
    /// The tenant of the function.
    pub tenant: String,
    /// Its namespace.
    pub namespace: String,
    /// Its name.
    pub function: String,
    /// The configuration of the publish, whole: the one the version is
    /// stored with.
    pub config: VersionConfig,
}

impl fmt::Debug for SignRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignRequest")
            .field("bundle_sha256", &hex(&self.bundle_sha256))
            .field("tenant", &self.tenant)
            .field("namespace", &self.namespace)
            .field("function", &self.function)
            .field("config", &self.config)
            .finish()
    }
}

impl SignRequest {
    /// A request for a bundle named by its SHA-256 in hex, as
    /// [`DraftUploaded::sha256`](crate::types::DraftUploaded::sha256) gives it.
    pub fn new(
        bundle_sha256_hex: &str,
        tenant: impl Into<String>,
        namespace: impl Into<String>,
        function: impl Into<String>,
        config: VersionConfig,
    ) -> Result<Self> {
        Ok(SignRequest {
            bundle_sha256: sha256_from_hex(bundle_sha256_hex)?,
            tenant: tenant.into(),
            namespace: namespace.into(),
            function: function.into(),
            config,
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A SHA-256 written as 64 hex digits.
fn sha256_from_hex(text: &str) -> Result<[u8; 32]> {
    let invalid = || Error::InvalidArgument(format!("{text:?} is not a sha256 of 64 hex digits"));
    let bytes = text.as_bytes();
    if bytes.len() != 64 {
        return Err(invalid());
    }
    let mut out = [0u8; 32];
    for (i, pair) in bytes.chunks(2).enumerate() {
        let digits = std::str::from_utf8(pair).map_err(|_| invalid())?;
        out[i] = u8::from_str_radix(digits, 16).map_err(|_| invalid())?;
    }
    Ok(out)
}

/// The canonical form of a configuration: every member present, a list or
/// an object it leaves out empty, the durability only when it is not `sync`,
/// the logs only when they are not `end`, the sampling only when there is a
/// policy, with every member of it, serialized by RFC 8785.
pub fn canonical_config(config: &VersionConfig) -> Vec<u8> {
    let list = |l: Option<&Vec<String>>| Value::from(l.cloned().unwrap_or_default());
    let authz = config.authz.as_ref();
    let mut tree = json!({
        "authz": {
            "invoke_cadence_roles": list(authz.and_then(|a| a.invoke_cadence_roles.as_ref())),
            "invoke_http_roles": list(authz.and_then(|a| a.invoke_http_roles.as_ref())),
            "invoke_schedule_roles": list(authz.and_then(|a| a.invoke_schedule_roles.as_ref())),
        },
        "capabilities": Value::Object(config.capabilities.clone().unwrap_or_default()),
        "env": config.env.clone().unwrap_or_default(),
        "max_concurrency": config.max_concurrency.unwrap_or(0),
        "memory_mb": config.memory_mb.unwrap_or(0),
        "secrets": list(config.secrets.as_ref()),
        "timeout_ms": config.timeout_ms.unwrap_or(0),
    });
    match &config.durability {
        None | Some(Durability::Sync) => {}
        Some(durability) => {
            tree["durability"] = Value::from(durability.as_str());
        }
    }
    if let Some(sampling) = &config.sampling {
        tree["sampling"] = canonical_sampling(sampling);
    }
    match &config.logs {
        None | Some(Logs::End) => {}
        Some(logs) => {
            tree["logs"] = Value::from(logs.as_str());
        }
    }
    let mut out = Vec::new();
    write_canonical(&mut out, &tree);
    out
}

/// A sampling policy as the canonical form has it: every member present.
fn canonical_sampling(policy: &SamplingPolicy) -> Value {
    json!({
        "head_per_minute": policy.head_per_minute.unwrap_or(0),
        "mode": policy.mode.clone().unwrap_or_default(),
        "probability": policy.probability.unwrap_or(0.0),
        "tail_on_error": policy.tail_on_error.unwrap_or(false),
        "tail_on_slow_ms": policy.tail_on_slow_ms.unwrap_or(0),
    })
}

/// The SHA-256 of [`canonical_config`].
pub fn config_digest(config: &VersionConfig) -> [u8; 32] {
    Sha256::digest(canonical_config(config)).into()
}

/// The bytes a signing key signs for a publish.
pub fn signing_payload(kid: &str, request: &SignRequest) -> Vec<u8> {
    let digest = config_digest(&request.config);
    let fields: [&[u8]; 6] = [
        kid.as_bytes(),
        &request.bundle_sha256,
        request.tenant.as_bytes(),
        request.namespace.as_bytes(),
        request.function.as_bytes(),
        &digest,
    ];
    let mut out =
        Vec::with_capacity(MAGIC.len() + fields.iter().map(|f| 4 + f.len()).sum::<usize>());
    out.extend_from_slice(MAGIC);
    for field in fields {
        let len = u32::try_from(field.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(field);
    }
    out
}

/// The value of `X-CS-Signature`: the id of the key, a colon, and the
/// signature in standard base64.
pub fn signature_header(kid: &str, signature: &[u8]) -> String {
    format!("{kid}:{}", STANDARD.encode(signature))
}

/// Writes a JSON value by RFC 8785: no whitespace, the members of objects in
/// the order of their names in UTF-16 code units, strings escaped as
/// ECMAScript escapes them, and numbers as ECMAScript writes a double.
fn write_canonical(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Number(n) => write_number(out, n.as_f64().unwrap_or(0.0)),
        Value::String(s) => write_string(out, s),
        Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_canonical(out, item);
            }
            out.push(b']');
        }
        Value::Object(map) => write_object(out, map),
    }
}

fn write_object(out: &mut Vec<u8>, map: &Map<String, Value>) {
    let mut members: Vec<(&String, &Value)> = map.iter().collect();
    members.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
    out.push(b'{');
    for (i, (name, value)) in members.into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_string(out, name);
        out.push(b':');
        write_canonical(out, value);
    }
    out.push(b'}');
}

fn write_string(out: &mut Vec<u8>, text: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &c in text.as_bytes() {
        match c {
            b'"' | b'\\' => out.extend_from_slice(&[b'\\', c]),
            0x08 => out.extend_from_slice(b"\\b"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            0x0c => out.extend_from_slice(b"\\f"),
            b'\r' => out.extend_from_slice(b"\\r"),
            c if c < 0x20 => out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[usize::from(c >> 4)],
                HEX[usize::from(c & 0xf)],
            ]),
            c => out.push(c),
        }
    }
    out.push(b'"');
}

/// A double as ECMAScript's `Number.prototype.toString` writes it.
fn write_number(out: &mut Vec<u8>, value: f64) {
    if value == 0.0 || !value.is_finite() {
        out.push(b'0');
        return;
    }
    if value < 0.0 {
        out.push(b'-');
    }
    // The shortest digits that read back as the double, and its exponent:
    // value = 0.digits × 10^n.
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i64;
    let n = exponent.parse::<i64>().unwrap_or(0) + 1;
    let text = if k <= n && n <= 21 {
        format!("{digits}{}", "0".repeat((n - k) as usize))
    } else if 0 < n && n <= 21 {
        format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
    } else if -6 < n && n <= 0 {
        format!("0.{}{digits}", "0".repeat((-n) as usize))
    } else {
        let sign = if n > 0 { "+" } else { "" };
        if k > 1 {
            format!("{}.{}e{sign}{}", &digits[..1], &digits[1..], n - 1)
        } else {
            format!("{digits}e{sign}{}", n - 1)
        }
    };
    out.extend_from_slice(text.as_bytes());
}

/// Signs publishes with an Ed25519 key of the tenant.
#[cfg(feature = "ed25519")]
#[cfg_attr(docsrs, doc(cfg(feature = "ed25519")))]
#[derive(Clone)]
pub struct Ed25519Signer {
    kid: String,
    key: ed25519_dalek::SigningKey,
}

#[cfg(feature = "ed25519")]
impl fmt::Debug for Ed25519Signer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ed25519Signer")
            .field("kid", &self.kid)
            .field("key", &"<redacted>")
            .finish()
    }
}

#[cfg(feature = "ed25519")]
impl Ed25519Signer {
    /// The signer of key `kid`, from its private key: the 64 bytes that
    /// [`SigningKeys::rotate`](crate::services::SigningKeys::rotate) answers
    /// in `private_key` (the seed and the public key), or the 32-byte seed
    /// alone.
    pub fn new(kid: impl Into<String>, private_key: &[u8]) -> Result<Self> {
        let invalid = |why: &str| Error::InvalidArgument(format!("the Ed25519 private key {why}"));
        let key = match private_key.len() {
            32 => {
                let seed: [u8; 32] = private_key
                    .try_into()
                    .map_err(|_| invalid("is not 32 bytes"))?;
                ed25519_dalek::SigningKey::from_bytes(&seed)
            }
            64 => {
                let pair: [u8; 64] = private_key
                    .try_into()
                    .map_err(|_| invalid("is not 64 bytes"))?;
                ed25519_dalek::SigningKey::from_keypair_bytes(&pair)
                    .map_err(|_| invalid("holds a public half that is not the seed's"))?
            }
            n => {
                return Err(invalid(&format!(
                    "has {n} bytes; it takes a 32-byte seed or 64 bytes"
                )));
            }
        };
        Ok(Ed25519Signer {
            kid: kid.into(),
            key,
        })
    }

    /// The signer of a key a rotation made.
    pub fn from_rotated(key: &crate::types::RotatedSigningKey) -> Result<Self> {
        Ed25519Signer::new(key.kid.as_str(), &key.private_key)
    }

    /// The id of the key.
    pub fn kid(&self) -> &str {
        &self.kid
    }

    /// The public half of the key.
    pub fn public_key(&self) -> [u8; 32] {
        self.key.verifying_key().to_bytes()
    }

    /// The signature of a payload.
    pub fn sign_payload(&self, payload: &[u8]) -> [u8; 64] {
        use ed25519_dalek::Signer as _;
        self.key.sign(payload).to_bytes()
    }

    /// The `X-CS-Signature` header of a publish.
    pub fn sign(&self, request: &SignRequest) -> String {
        let payload = signing_payload(&self.kid, request);
        signature_header(&self.kid, &self.sign_payload(&payload))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::types::VersionAuthz;

    /// The configuration of the example of the wiki, which `internal/signing`
    /// pins too.
    fn wiki_config() -> VersionConfig {
        let capabilities = json!({
            "kv": {"prefixes": ["ctr:"], "ops": ["get", "set"]},
            "codeq": {"publish_topics": ["jobs.*"]},
            "http": {"allow_hosts": ["api.example.com"], "timeout_ms": 2500}
        });
        VersionConfig {
            timeout_ms: Some(5000),
            memory_mb: Some(128),
            max_concurrency: Some(4),
            env: Some(BTreeMap::from([
                ("MODE".to_owned(), "prod".to_owned()),
                ("GREETING".to_owned(), "olá <world>".to_owned()),
            ])),
            capabilities: capabilities.as_object().cloned(),
            authz: Some(VersionAuthz {
                invoke_http_roles: Some(vec!["cs:function:invoke:http".into()]),
                ..Default::default()
            }),
            secrets: Some(vec!["DB_URL=vault/payments#url".into()]),
            // The default durability, named, leaves the canonical form as
            // it was before versions had one.
            durability: Some(Durability::Sync),
            sampling: None,
            // So do the default logs.
            logs: Some(Logs::End),
        }
    }

    const WIKI_CANONICAL: &str = concat!(
        r#"{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},"#,
        r#""capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},"#,
        r#""env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}"#
    );

    fn wiki_request() -> SignRequest {
        SignRequest::new(
            "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec",
            "acme-dev",
            "payments",
            "reconcile",
            wiki_config(),
        )
        .expect("request")
    }

    #[test]
    fn the_example_of_the_wiki_has_its_canonical_form_and_digest() {
        assert_eq!(
            String::from_utf8(canonical_config(&wiki_config())).expect("utf-8"),
            WIKI_CANONICAL
        );
        assert_eq!(
            hex(&config_digest(&wiki_config())),
            "acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177"
        );
        assert_eq!(
            hex(&Sha256::digest(b"example bundle")),
            "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec"
        );
    }

    #[test]
    fn the_payload_of_the_example_has_the_sha256_of_the_wiki() {
        let payload = signing_payload("kid_0123456789ab", &wiki_request());
        assert!(payload.starts_with(MAGIC));
        assert_eq!(
            hex(&Sha256::digest(&payload)),
            "2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16"
        );
    }

    #[cfg(feature = "ed25519")]
    #[test]
    fn the_signer_gives_the_header_of_the_wiki_from_a_seed_or_a_pair() {
        const HEADER: &str = "kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==";
        let seed = Ed25519Signer::new("kid_0123456789ab", &[1u8; 32]).expect("seed");
        assert_eq!(seed.sign(&wiki_request()), HEADER);
        // The 64 bytes a rotation answers: the seed, then the public key.
        let mut pair = vec![1u8; 32];
        pair.extend_from_slice(&seed.public_key());
        let pair = Ed25519Signer::new("kid_0123456789ab", &pair).expect("pair");
        assert_eq!(pair.sign(&wiki_request()), HEADER);
        let mut wrong = vec![1u8; 32];
        wrong.extend_from_slice(&[2u8; 32]);
        assert!(Ed25519Signer::new("k", &wrong).is_err());
        assert!(Ed25519Signer::new("k", &[1u8; 31]).is_err());
        assert!(!format!("{seed:?}").contains("[1"));
    }

    #[test]
    fn the_durability_is_in_the_canonical_form_when_it_is_async() {
        let config = VersionConfig {
            durability: Some(Durability::Async),
            ..wiki_config()
        };
        let canonical = String::from_utf8(canonical_config(&config)).expect("utf-8");
        assert!(
            canonical.contains(r#","durability":"async","env":"#),
            "{canonical}"
        );
        // internal/signing pins the same digest.
        assert_eq!(
            hex(&config_digest(&config)),
            "e10af0b9b9e23cce1629a17bda3c1af587b5bf055a4655d7b71ab43238075b95"
        );
    }

    #[test]
    fn the_sampling_is_in_the_canonical_form_when_there_is_a_policy() {
        let config = VersionConfig {
            sampling: Some(SamplingPolicy {
                mode: Some("tail".into()),
                tail_on_error: Some(true),
                tail_on_slow_ms: Some(250),
                ..SamplingPolicy::default()
            }),
            ..wiki_config()
        };
        let canonical = String::from_utf8(canonical_config(&config)).expect("utf-8");
        assert!(
            canonical.contains(r#","sampling":{"head_per_minute":0,"mode":"tail","probability":0,"tail_on_error":true,"tail_on_slow_ms":250},"secrets":"#),
            "{canonical}"
        );
        // internal/signing pins the same digest.
        assert_eq!(
            hex(&config_digest(&config)),
            "62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220"
        );
        let probabilistic = VersionConfig {
            sampling: Some(SamplingPolicy {
                mode: Some("probabilistic".into()),
                probability: Some(0.05),
                ..SamplingPolicy::default()
            }),
            ..wiki_config()
        };
        let canonical = String::from_utf8(canonical_config(&probabilistic)).expect("utf-8");
        assert!(canonical.contains(r#""probability":0.05,"#), "{canonical}");
        // None leaves the form as it was.
        assert_eq!(
            hex(&config_digest(&VersionConfig {
                sampling: None,
                ..wiki_config()
            })),
            "acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177"
        );
    }

    #[test]
    fn the_logs_are_in_the_canonical_form_when_they_are_live() {
        let config = VersionConfig {
            logs: Some(Logs::Live),
            ..wiki_config()
        };
        let canonical = String::from_utf8(canonical_config(&config)).expect("utf-8");
        assert!(
            canonical.contains(r#","logs":"live","max_concurrency":"#),
            "{canonical}"
        );
        // internal/signing pins the same digest.
        assert_eq!(
            hex(&config_digest(&config)),
            "830a13812e7a651fbf312ac254b51dc358a1af7610fb17e030430d6ea0ebe761"
        );
    }

    #[test]
    fn what_a_configuration_leaves_out_is_empty() {
        assert_eq!(
            String::from_utf8(canonical_config(&VersionConfig::default())).expect("utf-8"),
            r#"{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":[],"invoke_schedule_roles":[]},"capabilities":{},"env":{},"max_concurrency":0,"memory_mb":0,"secrets":[],"timeout_ms":0}"#
        );
    }

    #[test]
    fn strings_and_names_follow_rfc_8785() {
        let mut out = Vec::new();
        write_canonical(
            &mut out,
            &json!({"b": "tab\there \"q\" \\ \u{1} é <>&", "a": null, "\u{e9}": 1, "\u{1d11e}": 2, "\u{ffff}": 3}),
        );
        // U+1D11E is a surrogate pair, D834 DD1E, which sorts before U+FFFF
        // in UTF-16 though not in code points.
        assert_eq!(
            String::from_utf8(out).expect("utf-8"),
            "{\"a\":null,\"b\":\"tab\\there \\\"q\\\" \\\\ \\u0001 é <>&\",\"é\":1,\"\u{1d11e}\":2,\"\u{ffff}\":3}"
        );
    }

    #[test]
    fn numbers_are_written_as_ecmascript_writes_them() {
        let cases: [(f64, &str); 14] = [
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (2500.0, "2500"),
            (-7.0, "-7"),
            (0.5, "0.5"),
            (123.456, "123.456"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (1.5e-7, "1.5e-7"),
            (0.000001, "0.000001"),
            (1e-7, "1e-7"),
            (9007199254740993.0, "9007199254740992"),
            (5e-324, "5e-324"),
        ];
        for (value, want) in cases {
            let mut out = Vec::new();
            write_number(&mut out, value);
            assert_eq!(String::from_utf8(out).expect("utf-8"), want, "{value:e}");
        }
    }

    #[test]
    fn a_bundle_sha_must_be_64_hex_digits() {
        assert!(SignRequest::new("ab", "t", "n", "f", VersionConfig::default()).is_err());
        assert!(
            SignRequest::new(&"zz".repeat(32), "t", "n", "f", VersionConfig::default()).is_err()
        );
        assert!(
            SignRequest::new(&"AB".repeat(32), "t", "n", "f", VersionConfig::default()).is_ok()
        );
    }
}
