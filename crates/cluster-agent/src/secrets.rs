use anyhow::{Context, anyhow};
use async_trait::async_trait;
use cluster_core::{SecretRef, hex_encode};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

#[derive(Debug, Clone)]
pub struct ResolvedSecrets {
    pub env: BTreeMap<String, String>,
    pub digest: String,
}

#[async_trait]
pub trait SecretProvider: Send + Sync {
    /// Checks version metadata cheaply and returns a deterministic digest for the
    /// requested secret references without writing any secret values to disk.
    async fn compute_digest(&self, refs: &[SecretRef]) -> anyhow::Result<String>;

    /// Fetches secret values directly into memory for container startup.
    async fn resolve(&self, refs: &[SecretRef]) -> anyhow::Result<ResolvedSecrets>;
}

/// Reads directly from AWS Secrets Manager, replacing External Secrets Operator + Reloader.
pub struct AwsSecretsProvider {
    client: aws_sdk_secretsmanager::Client,
}

impl AwsSecretsProvider {
    pub async fn from_env() -> Self {
        let cfg = aws_config::load_from_env().await;
        Self {
            client: aws_sdk_secretsmanager::Client::new(&cfg),
        }
    }

    async fn fetch_secret_string(&self, secret_id: &str) -> anyhow::Result<(String, String)> {
        let out = self
            .client
            .get_secret_value()
            .secret_id(secret_id)
            .send()
            .await
            .with_context(|| format!("fetching AWS secret '{secret_id}'"))?;
        let version_id = out.version_id().unwrap_or("current").to_string();
        let value = out
            .secret_string()
            .ok_or_else(|| anyhow!("secret '{secret_id}' has no string payload"))?
            .to_string();
        Ok((version_id, value))
    }
}

#[async_trait]
impl SecretProvider for AwsSecretsProvider {
    async fn compute_digest(&self, refs: &[SecretRef]) -> anyhow::Result<String> {
        if refs.is_empty() {
            return Ok(String::new());
        }
        let mut unique_ids: Vec<&str> = refs.iter().map(|r| r.secret_id.as_str()).collect();
        unique_ids.sort_unstable();
        unique_ids.dedup();

        let mut versions = BTreeMap::new();
        for id in unique_ids {
            let desc = self
                .client
                .describe_secret()
                .secret_id(id)
                .send()
                .await
                .with_context(|| format!("describing AWS secret '{id}'"))?;
            let current_ver = desc
                .version_ids_to_stages()
                .and_then(|map| {
                    map.iter().find_map(|(ver, stages)| {
                        stages
                            .iter()
                            .any(|s| s == "AWSCURRENT")
                            .then(|| ver.clone())
                    })
                })
                .unwrap_or_else(|| "none".to_string());
            versions.insert(id.to_string(), current_ver);
        }

        let mut hasher = Sha256::new();
        for r in refs {
            hasher.update(r.env.as_bytes());
            hasher.update(b"=");
            hasher.update(r.secret_id.as_bytes());
            if let Some(k) = &r.json_key {
                hasher.update(b"#");
                hasher.update(k.as_bytes());
            }
            hasher.update(b"@");
            if let Some(v) = versions.get(&r.secret_id) {
                hasher.update(v.as_bytes());
            }
            hasher.update(b"\0");
        }
        Ok(hex_encode(&hasher.finalize()[..12]))
    }

    async fn resolve(&self, refs: &[SecretRef]) -> anyhow::Result<ResolvedSecrets> {
        if refs.is_empty() {
            return Ok(ResolvedSecrets {
                env: BTreeMap::new(),
                digest: String::new(),
            });
        }
        let mut cache: HashMap<String, (String, String)> = HashMap::new();
        let mut env = BTreeMap::new();
        let mut hasher = Sha256::new();

        for r in refs {
            let (version, raw) = match cache.get(&r.secret_id) {
                Some(entry) => entry.clone(),
                None => {
                    let fetched = self.fetch_secret_string(&r.secret_id).await?;
                    cache.insert(r.secret_id.clone(), fetched.clone());
                    fetched
                }
            };

            if r.env == "*" {
                let json: serde_json::Value = serde_json::from_str(&raw).with_context(|| {
                    format!(
                        "secret '{}' must be a JSON object when env = \"*\"",
                        r.secret_id
                    )
                })?;
                let obj = json
                    .as_object()
                    .ok_or_else(|| anyhow!("secret '{}' is not a JSON object", r.secret_id))?;
                for (k, v) in obj {
                    let s = match v {
                        serde_json::Value::String(s) => s.clone(),
                        serde_json::Value::Null => continue,
                        other => other.to_string(),
                    };
                    env.insert(k.clone(), s);
                }
            } else {
                let val = match &r.json_key {
                    Some(key) => {
                        let json: serde_json::Value =
                            serde_json::from_str(&raw).with_context(|| {
                                format!(
                                    "secret '{}' is not valid JSON for key '{key}'",
                                    r.secret_id
                                )
                            })?;
                        match json.get(key) {
                            Some(serde_json::Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => {
                                return Err(anyhow!(
                                    "key '{key}' not found in AWS secret '{}'",
                                    r.secret_id
                                ));
                            }
                        }
                    }
                    None => raw,
                };
                env.insert(r.env.clone(), val);
            }

            hasher.update(r.env.as_bytes());
            hasher.update(b"=");
            hasher.update(r.secret_id.as_bytes());
            if let Some(k) = &r.json_key {
                hasher.update(b"#");
                hasher.update(k.as_bytes());
            }
            hasher.update(b"@");
            hasher.update(version.as_bytes());
            hasher.update(b"\0");
        }

        Ok(ResolvedSecrets {
            env,
            digest: hex_encode(&hasher.finalize()[..12]),
        })
    }
}

/// In-memory secret provider for deterministic local runs and tests.
#[derive(Default)]
pub struct MemorySecretsProvider {
    secrets: Mutex<HashMap<String, (String, String)>>,
}

impl MemorySecretsProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&self, secret_id: &str, version: &str, value: &str) {
        self.secrets.lock().unwrap().insert(
            secret_id.to_string(),
            (version.to_string(), value.to_string()),
        );
    }
}

#[async_trait]
impl SecretProvider for MemorySecretsProvider {
    async fn compute_digest(&self, refs: &[SecretRef]) -> anyhow::Result<String> {
        if refs.is_empty() {
            return Ok(String::new());
        }
        let map = self.secrets.lock().unwrap();
        let mut hasher = Sha256::new();
        for r in refs {
            let (ver, _) = map
                .get(&r.secret_id)
                .ok_or_else(|| anyhow!("missing secret '{}'", r.secret_id))?;
            hasher.update(r.env.as_bytes());
            hasher.update(b"=");
            hasher.update(r.secret_id.as_bytes());
            if let Some(k) = &r.json_key {
                hasher.update(b"#");
                hasher.update(k.as_bytes());
            }
            hasher.update(b"@");
            hasher.update(ver.as_bytes());
            hasher.update(b"\0");
        }
        Ok(hex_encode(&hasher.finalize()[..12]))
    }

    async fn resolve(&self, refs: &[SecretRef]) -> anyhow::Result<ResolvedSecrets> {
        let digest = self.compute_digest(refs).await?;
        let map = self.secrets.lock().unwrap();
        let mut env = BTreeMap::new();
        for r in refs {
            let (_, raw) = map
                .get(&r.secret_id)
                .ok_or_else(|| anyhow!("missing secret '{}'", r.secret_id))?;
            if r.env == "*" {
                let json: serde_json::Value = serde_json::from_str(raw)?;
                let obj = json
                    .as_object()
                    .ok_or_else(|| anyhow!("secret '{}' is not a JSON object", r.secret_id))?;
                for (k, v) in obj {
                    let s = match v {
                        serde_json::Value::String(s) => s.clone(),
                        serde_json::Value::Null => continue,
                        other => other.to_string(),
                    };
                    env.insert(k.clone(), s);
                }
            } else {
                let val = match &r.json_key {
                    Some(key) => {
                        let json: serde_json::Value = serde_json::from_str(raw)?;
                        match json.get(key) {
                            Some(serde_json::Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => {
                                return Err(anyhow!("missing key '{key}' in '{}'", r.secret_id));
                            }
                        }
                    }
                    None => raw.clone(),
                };
                env.insert(r.env.clone(), val);
            }
        }
        Ok(ResolvedSecrets { env, digest })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wildcard_secret_extracts_all_json_keys_and_skips_nulls() {
        let provider = MemorySecretsProvider::new();
        provider.put(
            "production/apps/captures",
            "v1",
            r#"{"DATABASE_URL":"postgres://db","AUTH_ENABLED":"true","PORT_NUM":3001,"EMPTY":null}"#,
        );
        let resolved = provider
            .resolve(&[SecretRef {
                env: "*".into(),
                secret_id: "production/apps/captures".into(),
                json_key: None,
            }])
            .await
            .unwrap();
        assert_eq!(
            resolved.env.get("DATABASE_URL").map(String::as_str),
            Some("postgres://db")
        );
        assert_eq!(
            resolved.env.get("AUTH_ENABLED").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            resolved.env.get("PORT_NUM").map(String::as_str),
            Some("3001")
        );
        assert!(!resolved.env.contains_key("EMPTY"));
    }
}
