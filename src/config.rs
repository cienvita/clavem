use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::provider::Kind;

const DEFAULT_LISTEN: &str = "127.0.0.1:4567";
pub const DEFAULT_CREDENTIAL: &str = "default";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: Server,
    /// One entry per `[[provider]]` block.
    #[serde(default, rename = "provider")]
    pub providers: Vec<ProviderConfig>,
}

/// One upstream credential of a provider.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialConfig {
    pub name: String,
    pub key_file: PathBuf,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Limit on opening a connection to an upstream.
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_secs: u64,
    /// Limit on an upstream sending nothing, which includes the wait for
    /// a response to start. A stream that keeps sending is never cut off.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_secs: u64,
}

/// A provider instance: the same kind can appear several times under
/// different names (two Anthropic orgs, one Azure resource per region).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// Path prefix clients use, e.g. `anthropic` for `/anthropic/v1/messages`.
    pub name: String,
    pub kind: Kind,
    pub base_url: String,
    /// Shorthand for a single credential named `default`.
    pub key_file: Option<PathBuf>,
    #[serde(default, rename = "credential")]
    pub credentials: Vec<CredentialConfig>,
    /// For OpenAI-shaped kinds: add `stream_options.include_usage` to
    /// streaming Chat Completions requests that lack it, so they can be
    /// metered. Turn off for an upstream that rejects the field.
    #[serde(default = "default_true")]
    pub stream_usage: bool,
}

fn default_true() -> bool {
    true
}

impl ProviderConfig {
    /// `key_file`, if given, as the `default` credential, then the
    /// `[[provider.credential]]` entries.
    pub fn all_credentials(&self) -> Vec<(String, PathBuf)> {
        let mut out = Vec::new();
        if let Some(k) = &self.key_file {
            out.push((DEFAULT_CREDENTIAL.to_string(), k.clone()));
        }
        for c in &self.credentials {
            out.push((c.name.clone(), c.key_file.clone()));
        }
        out
    }
}

impl Default for Server {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            connect_timeout_secs: default_connect_timeout(),
            idle_timeout_secs: default_idle_timeout(),
        }
    }
}

fn default_connect_timeout() -> u64 {
    10
}

/// Long, because a response that is not streamed is silent until the
/// whole answer has been generated.
fn default_idle_timeout() -> u64 {
    600
}

fn default_listen() -> SocketAddr {
    DEFAULT_LISTEN
        .parse()
        .expect("valid default listen address")
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Config::parse(&text).with_context(|| format!("parsing config {}", path.display()))
    }

    /// Like `load`, for a program that keeps settings of its own in the
    /// same file. See `parse_with_extra`.
    pub fn load_with_extra(path: &Path) -> Result<(Config, toml::Table)> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Config::parse_with_extra(&text)
            .with_context(|| format!("parsing config {}", path.display()))
    }

    /// Strict: any top-level key clavem does not know is an error.
    pub fn parse(text: &str) -> Result<Config> {
        let (config, extra) = Config::parse_with_extra(text)?;
        if let Some(key) = extra.keys().next() {
            bail!("unknown field `{key}`, expected `server` or `provider`");
        }
        Ok(config)
    }

    /// Parses clavem's own top-level keys strictly and returns every other
    /// top-level key untouched, for the caller to interpret or reject.
    pub fn parse_with_extra(text: &str) -> Result<(Config, toml::Table)> {
        let mut extra: toml::Table = toml::from_str(text)?;
        let mut own = toml::Table::new();
        for key in ["server", "provider"] {
            if let Some(v) = extra.remove(key) {
                own.insert(key.to_string(), v);
            }
        }
        let config = Config::from_table(own)?;
        Ok((config, extra))
    }

    fn from_table(table: toml::Table) -> Result<Config> {
        let mut config: Config = toml::Value::Table(table).try_into()?;
        config.validate()?;
        for p in &mut config.providers {
            p.base_url = p.base_url.trim_end_matches('/').to_string();
            p.key_file = p.key_file.as_deref().map(expand_tilde);
            for c in &mut p.credentials {
                c.key_file = expand_tilde(&c.key_file);
            }
        }
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.providers.is_empty() {
            bail!("no providers configured; add at least one [[provider]] block");
        }
        if self.server.connect_timeout_secs == 0 || self.server.idle_timeout_secs == 0 {
            bail!("server.connect_timeout_secs and server.idle_timeout_secs must be positive");
        }
        let mut seen = HashSet::new();
        for p in &self.providers {
            if !is_path_segment(&p.name) {
                bail!(
                    "provider name {:?} must be non-empty and contain only \
                     letters, digits, '-' and '_'",
                    p.name
                );
            }
            if !seen.insert(p.name.as_str()) {
                bail!("duplicate provider name {:?}", p.name);
            }
            if p.name.starts_with('_') {
                bail!(
                    "provider name {:?}: a leading '_' is reserved for clavem",
                    p.name
                );
            }
            if !p.base_url.starts_with("http://") && !p.base_url.starts_with("https://") {
                bail!(
                    "provider {:?}: base_url must start with http:// or https://, got {:?}",
                    p.name,
                    p.base_url
                );
            }
            let creds = p.all_credentials();
            if creds.is_empty() {
                bail!(
                    "provider {:?}: needs key_file or at least one [[provider.credential]]",
                    p.name
                );
            }
            let mut seen_cred = HashSet::new();
            for (name, _) in &creds {
                if !is_path_segment(name) {
                    bail!(
                        "provider {:?}: credential name {name:?} must be letters, digits, '-' and '_'",
                        p.name
                    );
                }
                if !seen_cred.insert(name.as_str()) {
                    bail!("provider {:?}: duplicate credential {name:?}", p.name);
                }
            }
        }
        Ok(())
    }
}

fn is_path_segment(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

pub fn expand_tilde(p: &Path) -> PathBuf {
    let Some(s) = p.to_str() else {
        return p.to_path_buf();
    };
    let Some(rest) = s.strip_prefix("~/").or_else(|| s.strip_prefix("~\\")) else {
        return p.to_path_buf();
    };
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    match home {
        Some(h) => h.join(rest),
        None => p.to_path_buf(),
    }
}

pub fn read_key_file(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path)?;
    let key = text.trim();
    if key.is_empty() {
        bail!("key file is empty");
    }
    Ok(key.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
        [server]
        listen = "0.0.0.0:8080"

        [[provider]]
        name = "anthropic"
        kind = "anthropic"
        base_url = "https://api.anthropic.com/"
        key_file = "/keys/anthropic.key"

        [[provider]]
        name = "azure-eu"
        kind = "azure"
        base_url = "https://eu.openai.azure.com"
        key_file = "/keys/azure-eu.key"
    "#;

    #[test]
    fn parses_providers_and_listen() {
        let c = Config::parse(SAMPLE).unwrap();
        assert_eq!(c.server.listen.to_string(), "0.0.0.0:8080");
        assert_eq!(c.providers.len(), 2);
        assert_eq!(c.providers[0].kind, Kind::Anthropic);
        // Trailing slash is dropped so joining a rest path cannot double up.
        assert_eq!(c.providers[0].base_url, "https://api.anthropic.com");
        assert_eq!(c.providers[1].kind, Kind::Azure);
    }

    #[test]
    fn listen_defaults_when_server_section_absent() {
        let c = Config::parse(
            r#"
            [[provider]]
            name = "xai"
            kind = "xai"
            base_url = "https://api.x.ai"
            key_file = "/keys/xai.key"
        "#,
        )
        .unwrap();
        assert_eq!(c.server.listen.to_string(), DEFAULT_LISTEN);
    }

    #[test]
    fn timeouts_have_defaults_and_cannot_be_zero() {
        let c = Config::parse(SAMPLE).unwrap();
        assert_eq!(c.server.connect_timeout_secs, 10);
        assert_eq!(c.server.idle_timeout_secs, 600);

        let set = |line: &str| {
            Config::parse(&SAMPLE.replace("[server]", &format!("[server]\n        {line}")))
        };
        assert_eq!(
            set("idle_timeout_secs = 30")
                .unwrap()
                .server
                .idle_timeout_secs,
            30
        );
        let err = set("connect_timeout_secs = 0").unwrap_err().to_string();
        assert!(err.contains("must be positive"), "{err}");
    }

    #[test]
    fn rejects_empty_config() {
        let err = Config::parse("").unwrap_err().to_string();
        assert!(err.contains("no providers"), "{err}");
    }

    #[test]
    fn rejects_duplicate_names() {
        let text = format!(
            "{SAMPLE}\n{}",
            &SAMPLE[SAMPLE.find("[[provider]]").unwrap()..]
        );
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.contains("duplicate provider name"), "{err}");
    }

    #[test]
    fn rejects_name_with_slash() {
        let err = Config::parse(&SAMPLE.replace("name = \"anthropic\"", "name = \"an/thropic\""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("must be non-empty"), "{err}");
    }

    #[test]
    fn rejects_base_url_without_scheme() {
        let err = Config::parse(&SAMPLE.replace("https://api.anthropic.com/", "api.anthropic.com"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("http://"), "{err}");
    }

    #[test]
    fn rejects_unknown_kind() {
        let err = Config::parse(&SAMPLE.replace("kind = \"azure\"", "kind = \"gopher\""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("gopher"), "{err}");
    }

    #[test]
    fn key_file_is_the_default_credential_and_more_can_be_added() {
        let c = Config::parse(&SAMPLE.replace(
            "key_file = \"/keys/anthropic.key\"",
            "key_file = \"/keys/anthropic.key\"\n[[provider.credential]]\nname = \"research\"\nkey_file = \"/keys/r.key\"",
        ))
        .unwrap();
        let names: Vec<_> = c.providers[0]
            .all_credentials()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(names, ["default", "research"]);
    }

    #[test]
    fn credentials_only_is_fine() {
        let c = Config::parse(
            r#"
            [[provider]]
            name = "anthropic"
            kind = "anthropic"
            base_url = "https://api.anthropic.com"
            [[provider.credential]]
            name = "a"
            key_file = "/k/a"
            [[provider.credential]]
            name = "b"
            key_file = "/k/b"
        "#,
        )
        .unwrap();
        assert_eq!(c.providers[0].all_credentials().len(), 2);
    }

    #[test]
    fn rejects_provider_without_credentials() {
        let err = Config::parse(&SAMPLE.replace("key_file = \"/keys/azure-eu.key\"", ""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs key_file"), "{err}");
    }

    #[test]
    fn rejects_duplicate_credential() {
        let err = Config::parse(&SAMPLE.replace(
            "key_file = \"/keys/anthropic.key\"",
            "key_file = \"/keys/anthropic.key\"\n[[provider.credential]]\nname = \"default\"\nkey_file = \"/k\"",
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("duplicate credential"), "{err}");
    }

    #[test]
    fn rejects_reserved_provider_name() {
        let err = Config::parse(&SAMPLE.replace("name = \"anthropic\"", "name = \"_clavem\""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("reserved"), "{err}");
    }

    #[test]
    fn extra_top_level_tables_are_returned_not_rejected() {
        let text = format!("{SAMPLE}\n[other]\nanswer = 42\n");
        let (c, extra) = Config::parse_with_extra(&text).unwrap();
        assert_eq!(c.providers.len(), 2);
        assert_eq!(extra["other"]["answer"].as_integer(), Some(42));
        // The strict entry point still refuses it.
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.contains("unknown field `other`"), "{err}");
    }

    #[test]
    fn extra_does_not_loosen_clavems_own_tables() {
        let text = SAMPLE.replace("[server]", "[server]\n        bogus = 1");
        let err = Config::parse_with_extra(&text).unwrap_err().to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn rejects_unknown_field() {
        let err = Config::parse(&format!("{SAMPLE}\nregion = \"eu\"\n"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }
}
