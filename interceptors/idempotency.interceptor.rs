use crate::{IdempotencyAcquireResult, IdempotencyStore, IdempotencyStoredResponse};
use nest_common::{
    HttpError, HttpRequest, HttpValue, IntoNativeResponse, RouteFailure,
    contracts::{
        instance::Instance,
        interceptor::{CallHandler, NestInterceptor},
    },
};
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};

pub type ScopeResolver = Arc<dyn Fn(&HttpRequest) -> String + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum IdempotencyError {
    #[error("provide a single valid Idempotency-Key")]
    InvalidKey,
    #[error("request with this idempotency key is in progress")]
    InProgress,
    #[error("idempotency key was used with a different request")]
    Conflict,
    #[error("idempotency store unavailable")]
    Unavailable,
    #[error("idempotency lease lost")]
    LeaseLost,
    #[error("stored idempotency response is unreadable")]
    Unreadable,
    #[error("{0}")]
    Handler(String),
}

pub struct IdempotentOptions {
    pub namespace: String,
    pub required: bool,
    pub ttl: Duration,
    pub lock_ttl: Duration,
    pub store_timeout: Duration,
    pub scope: ScopeResolver,
}

impl IdempotentOptions {
    pub fn new(namespace: impl Into<String>, scope: ScopeResolver) -> Self {
        Self {
            namespace: namespace.into(),
            required: true,
            ttl: Duration::from_secs(86_400),
            lock_ttl: Duration::from_secs(30),
            store_timeout: Duration::from_secs(2),
            scope,
        }
    }
}

pub struct IdempotencyInterceptor {
    store: Arc<dyn IdempotencyStore>,
    pub(crate) options: IdempotentOptions,
}

impl IdempotencyInterceptor {
    pub fn new(
        store: Arc<dyn IdempotencyStore>,
        options: IdempotentOptions,
    ) -> Result<Self, String> {
        if options.namespace.is_empty()
            || options.ttl.is_zero()
            || options.lock_ttl <= options.store_timeout.saturating_mul(2)
            || options.store_timeout.is_zero()
        {
            return Err("invalid idempotency namespace or TTL settings".into());
        }
        Ok(Self { store, options })
    }

    pub fn for_http(self: Arc<Self>) -> NestInterceptor {
        Arc::new(move |context, next| {
            let this = self.clone();
            Box::pin(async move {
                let http = context.switchToHttp();
                let Some(request) = http.request() else {
                    return next().await;
                };
                let values: Vec<_> = request.headerValues("idempotency-key").collect();
                let key = match values.as_slice() {
                    [] if !this.options.required => return next().await,
                    [key] if valid_key(key) => key,
                    _ => return reject(IdempotencyError::InvalidKey),
                };
                let scope = (this.options.scope)(&request);
                let key = hash(&[
                    this.options.namespace.as_bytes(),
                    scope.as_bytes(),
                    request.method.as_bytes(),
                    request.path.as_bytes(),
                    key.as_bytes(),
                ]);
                let fingerprint = hash(&[
                    format!("{:?}", request.query).as_bytes(),
                    format!("{:?}", request.body).as_bytes(),
                    &request.rawBody,
                ]);
                match this.intercept(key, fingerprint, next).await {
                    Ok(response) => Ok(response),
                    Err(error) => reject(error),
                }
            })
        })
    }

    /// Wrap a single JSON result, such as a unary RPC handler or GraphQL resolver.
    pub async fn execute<F, Fut>(
        &self,
        scope: &str,
        operation: &str,
        key: Option<&str>,
        payload: &serde_json::Value,
        work: F,
    ) -> Result<serde_json::Value, IdempotencyError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'static,
    {
        let key = match key {
            None if !self.options.required => {
                return work().await.map_err(IdempotencyError::Handler);
            }
            Some(key) if valid_key(key) => key,
            _ => return Err(IdempotencyError::InvalidKey),
        };
        let key = hash(&[
            self.options.namespace.as_bytes(),
            scope.as_bytes(),
            b"json",
            operation.as_bytes(),
            key.as_bytes(),
        ]);
        let fingerprint = hash(&[payload.to_string().as_bytes()]);
        let result = self
            .intercept(
                key,
                fingerprint,
                Arc::new(move || {
                    let response = work();
                    Box::pin(async move { response.await?.into_native_response() })
                }),
            )
            .await?;
        result
            .downcast_ref::<serde_json::Value>()
            .cloned()
            .ok_or_else(|| IdempotencyError::Handler("expected JSON response".into()))
    }

    async fn intercept(
        &self,
        key: String,
        fingerprint: String,
        next: CallHandler,
    ) -> Result<Instance, IdempotencyError> {
        self.run(
            key,
            fingerprint,
            || next(),
            capture_native,
            |response| {
                Ok(Ok(match response {
                    IdempotencyStoredResponse::Native(value) => Arc::new(value),
                    IdempotencyStoredResponse::Json(value) => Arc::new(value),
                }))
            },
        )
        .await?
        .map_err(IdempotencyError::Handler)
    }

    pub(crate) async fn run<T, E, F>(
        &self,
        key: String,
        fingerprint: String,
        execute: impl FnOnce() -> F,
        capture: impl FnOnce(&Result<T, E>) -> Option<IdempotencyStoredResponse>,
        replay: impl FnOnce(IdempotencyStoredResponse) -> Result<Result<T, E>, IdempotencyError>,
    ) -> Result<Result<T, E>, IdempotencyError>
    where
        F: Future<Output = Result<T, E>>,
    {
        let owner = uuid::Uuid::new_v4().to_string();
        let opts = &self.options;
        let acquired = tokio::time::timeout(
            opts.store_timeout,
            self.store
                .acquire(&key, &owner, &fingerprint, opts.lock_ttl),
        )
        .await;
        match acquired {
            Ok(Ok(IdempotencyAcquireResult::Acquired)) => {}
            Ok(Ok(IdempotencyAcquireResult::Completed {
                fingerprint: saved,
                response,
            })) if saved == fingerprint => {
                return replay(response);
            }
            Ok(Ok(IdempotencyAcquireResult::InFlight { fingerprint: saved }))
                if saved == fingerprint =>
            {
                return Err(IdempotencyError::InProgress);
            }
            Ok(Ok(_)) => return Err(IdempotencyError::Conflict),
            _ => return Err(IdempotencyError::Unavailable),
        };

        let mut lease = Lease {
            store: self.store.clone(),
            key,
            owner,
            settled: false,
        };
        let mut heartbeat = tokio::time::interval(opts.lock_ttl / 2);
        heartbeat.tick().await;
        let handler = execute();
        tokio::pin!(handler);
        let result = loop {
            tokio::select! {
                result = &mut handler => break result,
                _ = heartbeat.tick() => {
                    let extended = tokio::time::timeout(opts.store_timeout, self.store.extend(&lease.key, &lease.owner, opts.lock_ttl)).await;
                    if !matches!(extended, Ok(Ok(true))) {
                        return Err(IdempotencyError::LeaseLost);
                    }
                }
            }
        };
        if let Some(response) = capture(&result) {
            let stored = tokio::time::timeout(
                opts.store_timeout,
                self.store
                    .complete(&lease.key, &lease.owner, response, opts.ttl),
            )
            .await;
            // The handler completed. Keep an uncertain write fenced until the
            // lease expires instead of releasing it for an immediate duplicate.
            lease.settled = true;
            match stored {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return Err(IdempotencyError::LeaseLost),
                _ => return Err(IdempotencyError::Unavailable),
            }
        }
        Ok(result)
    }
}

fn capture_native(result: &Result<Instance, String>) -> Option<IdempotencyStoredResponse> {
    let value = result.as_ref().ok()?;
    value
        .downcast_ref::<HttpValue>()
        .cloned()
        .map(IdempotencyStoredResponse::Native)
        .or_else(|| {
            value
                .downcast_ref::<serde_json::Value>()
                .cloned()
                .map(IdempotencyStoredResponse::Json)
        })
}

fn valid_key(key: &str) -> bool {
    (1..=255).contains(&key.len())
        && key
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b',')
}

fn reject(error: IdempotencyError) -> Result<Instance, String> {
    let status = match error {
        IdempotencyError::InvalidKey => 400,
        IdempotencyError::InProgress => 409,
        IdempotencyError::Conflict => 422,
        IdempotencyError::Unavailable
        | IdempotencyError::LeaseLost
        | IdempotencyError::Unreadable => 503,
        IdempotencyError::Handler(error) => return Err(error),
    };
    RouteFailure(HttpError::new(status, error.to_string())).into_native_response()
}

pub(crate) fn hash(parts: &[&[u8]]) -> String {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    format!("{:x}", digest.finalize())
}

struct Lease {
    store: Arc<dyn IdempotencyStore>,
    key: String,
    owner: String,
    settled: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.settled
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (store, key, owner) = (self.store.clone(), self.key.clone(), self.owner.clone());
            runtime.spawn(async move {
                let _ = store.release(&key, &owner).await;
            });
        }
    }
}
