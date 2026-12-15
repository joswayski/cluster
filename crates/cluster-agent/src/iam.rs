use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tracing::warn;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct EcsCredentialsResponse {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub token: String,
    pub expiration: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedGrant {
    #[serde(default)]
    instance_id: Option<String>,
    service_name: String,
    role_arn: String,
}

#[derive(Debug, Clone)]
struct RoleGrant {
    instance_id: Option<String>,
    service_name: String,
    role_arn: String,
    cached: Option<(EcsCredentialsResponse, DateTime<Utc>)>,
}

/// Points a container's AWS SDK at its own broker grant: the ECS credential URL on the
/// AWS-SDK-allowlisted link-local IP `169.254.170.2`, its bearer token, and IMDS disabled
/// so the SDK never falls back to the node's instance role.
pub fn insert_container_credentials_env(
    env: &mut std::collections::BTreeMap<String, String>,
    broker_port: i32,
    token: &str,
) {
    env.insert(
        "AWS_CONTAINER_CREDENTIALS_FULL_URI".to_string(),
        format!("http://169.254.170.2:{broker_port}/v1/aws/credentials"),
    );
    env.insert(
        "AWS_CONTAINER_AUTHORIZATION_TOKEN".to_string(),
        format!("Bearer {token}"),
    );
    env.insert("AWS_EC2_METADATA_DISABLED".to_string(), "true".to_string());
}

/// Per-container AWS ECS credential endpoint (`AWS_CONTAINER_CREDENTIALS_FULL_URI`).
/// Replaces k3s OIDC + projected ServiceAccount tokens: each container gets a unique
/// bearer token mapped strictly to its own IAM role (e.g. `production-caper-api`).
#[derive(Clone)]
pub struct LocalIamBroker {
    grants: Arc<Mutex<HashMap<String, RoleGrant>>>,
    sts: Option<aws_sdk_sts::Client>,
    state_path: Option<PathBuf>,
}

impl LocalIamBroker {
    pub fn new(sts: Option<aws_sdk_sts::Client>) -> Self {
        Self {
            grants: Arc::new(Mutex::new(HashMap::new())),
            sts,
            state_path: None,
        }
    }

    pub async fn from_env() -> Self {
        let cfg = aws_config::load_from_env().await;
        Self::new(Some(aws_sdk_sts::Client::new(&cfg)))
    }

    pub async fn from_env_with_state_path(state_path: PathBuf) -> Self {
        let cfg = aws_config::load_from_env().await;
        let mut grants = HashMap::new();
        if let Ok(raw) = std::fs::read_to_string(&state_path)
            && let Ok(saved) = serde_json::from_str::<HashMap<String, PersistedGrant>>(&raw)
        {
            for (token, g) in saved {
                grants.insert(
                    token,
                    RoleGrant {
                        instance_id: g.instance_id,
                        service_name: g.service_name,
                        role_arn: g.role_arn,
                        cached: None,
                    },
                );
            }
        }
        Self {
            grants: Arc::new(Mutex::new(grants)),
            sts: Some(aws_sdk_sts::Client::new(&cfg)),
            state_path: Some(state_path),
        }
    }

    fn persist(&self, map: &HashMap<String, RoleGrant>) {
        let Some(path) = &self.state_path else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let persisted: HashMap<&String, PersistedGrant> = map
            .iter()
            .map(|(k, v)| {
                (
                    k,
                    PersistedGrant {
                        instance_id: v.instance_id.clone(),
                        service_name: v.service_name.clone(),
                        role_arn: v.role_arn.clone(),
                    },
                )
            })
            .collect();
        if let Ok(bytes) = serde_json::to_vec(&persisted) {
            let tmp = path.with_extension("json.tmp");
            #[cfg(unix)]
            let write_ok = {
                use std::io::Write;
                use std::os::unix::fs::OpenOptionsExt;
                std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .mode(0o600)
                    .open(&tmp)
                    .and_then(|mut f| f.write_all(&bytes))
                    .is_ok()
            };
            #[cfg(not(unix))]
            let write_ok = std::fs::write(&tmp, &bytes).is_ok();
            if write_ok {
                let _ = std::fs::rename(&tmp, path);
            }
        }
    }

    /// Registers a container-scoped bearer token bound to a single IAM role ARN.
    pub fn issue_token(&self, service_name: &str, role_arn: &str) -> String {
        self.issue_token_inner(None, service_name, role_arn)
    }

    /// Registers a container-scoped bearer token tied to `instance_id` so revocation
    /// still succeeds even after `cluster-agent` restarts.
    pub fn issue_token_for_instance(
        &self,
        instance_id: &str,
        service_name: &str,
        role_arn: &str,
    ) -> String {
        self.issue_token_inner(Some(instance_id.to_string()), service_name, role_arn)
    }

    fn issue_token_inner(
        &self,
        instance_id: Option<String>,
        service_name: &str,
        role_arn: &str,
    ) -> String {
        let token = format!("clr-{}", uuid::Uuid::new_v4().simple());
        let mut map = self.grants.lock().unwrap();
        map.insert(
            token.clone(),
            RoleGrant {
                instance_id,
                service_name: service_name.to_string(),
                role_arn: role_arn.to_string(),
                cached: None,
            },
        );
        self.persist(&map);
        token
    }

    pub fn revoke_token(&self, token: &str) {
        let mut map = self.grants.lock().unwrap();
        if map.remove(token).is_some() {
            self.persist(&map);
        }
    }

    pub fn revoke_by_instance(&self, instance_id: &str) {
        let mut map = self.grants.lock().unwrap();
        let before = map.len();
        map.retain(|_, v| v.instance_id.as_deref() != Some(instance_id));
        if map.len() != before {
            self.persist(&map);
        }
    }

    /// Revokes every instance-bound grant whose instance `keep` rejects. Cron grants
    /// (`cron-<run id>`) are kept: the cron runner revokes them when their runs finish.
    pub fn retain_instances(&self, keep: impl Fn(&str) -> bool) {
        let mut map = self.grants.lock().unwrap();
        let before = map.len();
        map.retain(|_, g| {
            g.instance_id
                .as_deref()
                .is_none_or(|id| id.starts_with("cron-") || keep(id))
        });
        if map.len() != before {
            self.persist(&map);
        }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/v1/aws/credentials", get(handle_credentials))
            .with_state(self)
    }

    async fn resolve_for_token(&self, token: &str) -> Result<EcsCredentialsResponse, StatusCode> {
        let grant = {
            let map = self.grants.lock().unwrap();
            map.get(token).cloned()
        }
        .ok_or(StatusCode::UNAUTHORIZED)?;

        // AWS SDKs refresh container credentials once 5-15 minutes remain (botocore: 10),
        // so hand out fresh ones 15 minutes early; otherwise every SDK call in that window
        // comes back here for the same expiring credentials.
        if let Some((creds, exp)) = &grant.cached
            && *exp - Duration::minutes(15) > Utc::now()
        {
            return Ok(creds.clone());
        }

        let Some(sts) = &self.sts else {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        };

        let resp = sts
            .assume_role()
            .role_arn(&grant.role_arn)
            // STS caps session names at 64 characters.
            .role_session_name(
                format!("cluster-{}", grant.service_name)
                    .chars()
                    .take(64)
                    .collect::<String>(),
            )
            .duration_seconds(3600)
            .send()
            .await
            .map_err(|err| {
                warn!(role = %grant.role_arn, error = %err, "sts:AssumeRole failed");
                StatusCode::BAD_GATEWAY
            })?;

        let c = resp.credentials().ok_or(StatusCode::BAD_GATEWAY)?;
        let exp_dt = DateTime::from_timestamp(c.expiration().secs(), 0)
            .unwrap_or_else(|| Utc::now() + Duration::minutes(55));
        let payload = EcsCredentialsResponse {
            access_key_id: c.access_key_id().to_string(),
            secret_access_key: c.secret_access_key().to_string(),
            token: c.session_token().to_string(),
            expiration: ecs_expiration(exp_dt),
        };

        if let Some(entry) = self.grants.lock().unwrap().get_mut(token) {
            entry.cached = Some((payload.clone(), exp_dt));
        }

        Ok(payload)
    }
}

/// The AWS Rust SDK rejects RFC 3339 offsets such as `+00:00` in container credentials,
/// so the expiry must end in `Z` like the ECS agent's.
fn ecs_expiration(expiration: DateTime<Utc>) -> String {
    expiration.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

async fn handle_credentials(
    State(broker): State<LocalIamBroker>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let Some(token) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let clean = token.strip_prefix("Bearer ").unwrap_or(token).trim();
    match broker.resolve_for_token(clean).await {
        Ok(creds) => (StatusCode::OK, axum::Json(creds)).into_response(),
        Err(code) => code.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revoke_by_instance_cleans_persisted_grants() {
        let dir = std::env::temp_dir().join(format!("cluster-iam-test-{}", uuid::Uuid::new_v4()));
        let state_path = dir.join("iam-grants.json");
        let broker = LocalIamBroker {
            grants: Arc::new(Mutex::new(HashMap::new())),
            sts: None,
            state_path: Some(state_path.clone()),
        };

        let tok_a = broker.issue_token_for_instance("inst-a", "caper-api", "arn:aws:iam::1:role/a");
        let tok_b = broker.issue_token_for_instance("inst-b", "caper-api", "arn:aws:iam::1:role/b");
        assert!(broker.grants.lock().unwrap().contains_key(&tok_a));
        assert!(broker.grants.lock().unwrap().contains_key(&tok_b));

        broker.revoke_by_instance("inst-a");
        assert!(!broker.grants.lock().unwrap().contains_key(&tok_a));
        assert!(broker.grants.lock().unwrap().contains_key(&tok_b));

        let raw = std::fs::read_to_string(&state_path).unwrap();
        assert!(!raw.contains(&tok_a));
        assert!(raw.contains(&tok_b));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn credential_expiration_parses_in_the_aws_rust_sdk() {
        use aws_sdk_sts::primitives::{DateTime as SdkDateTime, DateTimeFormat};
        let expiration = DateTime::from_timestamp(1_797_312_730, 0).unwrap();
        let formatted = ecs_expiration(expiration);
        let parsed = SdkDateTime::from_str(&formatted, DateTimeFormat::DateTime)
            .unwrap_or_else(|err| panic!("{formatted}: {err}"));
        assert_eq!(parsed.secs(), 1_797_312_730);
    }
}
