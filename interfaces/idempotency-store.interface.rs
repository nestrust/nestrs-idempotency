use nest_common::HttpValue;
use std::time::Duration;

#[derive(Clone, Debug)]
pub enum IdempotencyStoredResponse {
    Native(HttpValue),
    Json(serde_json::Value),
}

#[derive(Clone, Debug)]
pub enum IdempotencyAcquireResult {
    Acquired,
    InFlight {
        fingerprint: String,
    },
    Completed {
        fingerprint: String,
        response: IdempotencyStoredResponse,
    },
}

#[async_trait::async_trait]
pub trait IdempotencyStore: Send + Sync + 'static {
    async fn acquire(
        &self,
        key: &str,
        owner: &str,
        fingerprint: &str,
        lock_ttl: Duration,
    ) -> Result<IdempotencyAcquireResult, String>;
    async fn complete(
        &self,
        key: &str,
        owner: &str,
        response: IdempotencyStoredResponse,
        ttl: Duration,
    ) -> Result<bool, String>;
    async fn release(&self, key: &str, owner: &str) -> Result<bool, String>;
    async fn extend(&self, key: &str, owner: &str, lock_ttl: Duration) -> Result<bool, String>;
}
