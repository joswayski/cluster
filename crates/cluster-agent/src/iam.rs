use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use std::collections::HashMap;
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

#[derive(Debug, Clone)]
struct RoleGrant {
    service_name: String,
    role_arn: String,
    cached: Option<(EcsCredentialsResponse, DateTime<Utc>)>,
}

/// Per-container AWS ECS credential endpoint (`AWS_CONTAINER_CREDENTIALS_FULL_URI`).
/// Replaces k3s OIDC + projected ServiceAccount tokens: each container gets a unique
/// bearer token mapped strictly to its own IAM role (e.g. `production-caper-api`).
#[derive(Clone)]
pub struct LocalIamBroker {
    grants: Arc<Mutex<HashMap<String, RoleGrant>>>,
    sts: Option<aws_sdk_sts::Client>,
}

impl LocalIamBroker {
    pub fn new(sts: Option<aws_sdk_sts::Client>) -> Self {
        Self {
            grants: Arc::new(Mutex::new(HashMap::new())),
            sts,
        }
    }

    pub async fn from_env() -> Self {
        let cfg = aws_config::load_from_env().await;
        Self::new(Some(aws_sdk_sts::Client::new(&cfg)))
    }

    /// Registers a container-scoped bearer token bound to a single IAM role ARN.
    pub fn issue_token(&self, service_name: &str, role_arn: &str) -> String {
        let token = format!("clr-{}", uuid::Uuid::new_v4().simple());
        self.grants.lock().unwrap().insert(
            token.clone(),
            RoleGrant {
                service_name: service_name.to_string(),
                role_arn: role_arn.to_string(),
                cached: None,
            },
        );
        token
    }

    pub fn revoke_token(&self, token: &str) {
        self.grants.lock().unwrap().remove(token);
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

        if let Some((creds, exp)) = &grant.cached
            && *exp - Duration::minutes(5) > Utc::now()
        {
            return Ok(creds.clone());
        }

        let Some(sts) = &self.sts else {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        };

        let resp = sts
            .assume_role()
            .role_arn(&grant.role_arn)
            .role_session_name(format!("cluster-{}", grant.service_name))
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
            expiration: exp_dt.to_rfc3339(),
        };

        if let Some(entry) = self.grants.lock().unwrap().get_mut(token) {
            entry.cached = Some((payload.clone(), exp_dt));
        }

        Ok(payload)
    }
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
