use crate::{
    IdempotencyError, IdempotencyInterceptor, IdempotencyStoredResponse,
    idempotency_interceptor::hash,
};
use async_graphql::{Error, ErrorExtensionValues, ErrorExtensions, parser::types::OperationType};
use nest_common::HttpRequest;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::{future::Future, sync::Arc, time::Duration};

pub use async_graphql::{Context, Executor, Request, Response};
pub use nest_macros::Idempotent;

#[derive(Clone, Copy)]
pub enum KeySource {
    Default,
    Argument(&'static str),
    Header(&'static str),
}

pub struct GraphqlIdempotency {
    pub interceptor: Arc<IdempotencyInterceptor>,
    pub required: bool,
    pub header: String,
    pub retry_after: Duration,
}

impl GraphqlIdempotency {
    pub fn new(interceptor: Arc<IdempotencyInterceptor>) -> Self {
        Self {
            interceptor,
            required: false,
            header: "idempotency-key".into(),
            retry_after: Duration::from_secs(1),
        }
    }
}

/// Transport data is attached once at the HTTP entry point, before executing any resolvers.
pub fn bind_request(request: Request, http: Arc<HttpRequest>) -> Request {
    request.data(http)
}

pub async fn execute_http(
    schema: &impl Executor,
    request: Request,
    http: Arc<HttpRequest>,
) -> Response {
    schema.execute(bind_request(request, http)).await
}

#[doc(hidden)]
pub fn argument(value: &impl async_graphql::InputType) -> async_graphql::Result<Value> {
    value
        .to_value()
        .into_json()
        .map_err(|_| Error::new("cannot fingerprint GraphQL argument"))
}

#[doc(hidden)]
pub async fn resolve<T, F, Fut, const N: usize>(
    context: &Context<'_>,
    handler: &str,
    explicitly_marked: bool,
    key_source: KeySource,
    args: [(&str, Value); N],
    execute: F,
) -> async_graphql::Result<T>
where
    T: Serialize + DeserializeOwned,
    F: FnOnce() -> Fut,
    Fut: Future<Output = async_graphql::Result<T>>,
{
    if !explicitly_marked
        && (context.query_env.operation.node.ty != OperationType::Mutation
            || context.path_node.is_some_and(|node| node.parent.is_some()))
    {
        return execute().await;
    }
    let config = context.data::<GraphqlIdempotency>()?;
    let service = &config.interceptor;
    let http = context.data_opt::<Arc<HttpRequest>>();
    let args: Map<_, _> = args
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
    let selected = match key_source {
        KeySource::Default => match pick(&args, "idempotencyKey") {
            None | Some(Value::Null) => header(http, &config.header),
            Some(Value::String(key)) if key.is_empty() => header(http, &config.header),
            value => read_argument(value),
        },
        KeySource::Argument(path) => read_argument(pick(&args, path)),
        KeySource::Header(name) => header(http, name),
    };
    let key = match selected {
        None if !config.required => return execute().await,
        None => {
            return Err(rejection(
                "IDEMPOTENCY_KEY_REQUIRED",
                400,
                "An idempotency key is required",
                None,
            ));
        }
        Some(Ok(key)) => key.trim(),
        Some(Err(())) => return Err(invalid_key()),
    };
    if key.is_empty() || key.len() > 255 || !key.bytes().all(|b| (32..=126).contains(&b)) {
        return Err(invalid_key());
    }
    let scope = http
        .map(|request| (service.options.scope)(request))
        .unwrap_or_default();
    let path = context
        .path_node
        .map(|path| path.to_string())
        .unwrap_or_else(|| handler.to_owned());
    let key = hash(&[
        service.options.namespace.as_bytes(),
        b"graphql",
        scope.as_bytes(),
        path.as_bytes(),
        key.as_bytes(),
    ]);
    let args = canonical(Value::Object(args)).to_string();
    let fingerprint = hash(&[scope.as_bytes(), handler.as_bytes(), args.as_bytes()]);
    service
        .run(key, fingerprint, execute, capture, replay)
        .await
        .map_err(|error| store_error(error, config.retry_after))?
}

fn canonical(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted = map
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>();
            Value::Object(
                sorted
                    .into_iter()
                    .map(|(key, value)| (key, canonical(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonical).collect()),
        value => value,
    }
}

fn pick<'a>(args: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut path = path.split('.');
    let mut current = args.get(path.next()?)?;
    for key in path {
        current = current.get(key)?;
    }
    Some(current)
}

fn read_argument(value: Option<&Value>) -> Option<Result<&str, ()>> {
    match value? {
        Value::Null => None,
        Value::String(key) => Some(Ok(key)),
        _ => Some(Err(())),
    }
}

fn header<'a>(http: Option<&'a Arc<HttpRequest>>, name: &str) -> Option<Result<&'a str, ()>> {
    let mut values = http?.headerValues(name);
    let first = values.next()?;
    Some(if values.next().is_none() && !first.contains(',') {
        Ok(first)
    } else {
        Err(())
    })
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", content = "value")]
enum Captured<T> {
    Success(T),
    Error {
        message: String,
        extensions: Option<ErrorExtensionValues>,
    },
}

fn capture<T: Serialize>(result: &async_graphql::Result<T>) -> Option<IdempotencyStoredResponse> {
    let captured = match result {
        Ok(value) => Captured::Success(value),
        Err(error) => {
            let extensions = error.extensions.as_ref()?;
            let deliberate = matches!(extensions.get("code"),
                Some(async_graphql::Value::String(code)) if code != "INTERNAL_SERVER_ERROR");
            let status = extensions
                .get("http")
                .and_then(|value| match value {
                    async_graphql::Value::Object(fields) => match fields.get("status") {
                        Some(async_graphql::Value::Number(status)) => status.as_u64(),
                        _ => None,
                    },
                    _ => None,
                })
                .unwrap_or(if deliberate { 400 } else { 500 });
            if status >= 500 {
                return None;
            }
            Captured::Error {
                message: error.message.clone(),
                extensions: error.extensions.clone(),
            }
        }
    };
    serde_json::to_value(captured)
        .ok()
        .map(IdempotencyStoredResponse::Json)
}

fn replay<T: DeserializeOwned>(
    value: IdempotencyStoredResponse,
) -> Result<async_graphql::Result<T>, IdempotencyError> {
    let IdempotencyStoredResponse::Json(value) = value else {
        return Err(IdempotencyError::Unreadable);
    };
    let stored = serde_json::from_value(value).map_err(|_| IdempotencyError::Unreadable)?;
    Ok(match stored {
        Captured::Success(value) => Ok(value),
        Captured::Error {
            message,
            extensions,
        } => Err(Error {
            message,
            extensions,
            source: None,
        }),
    })
}

fn invalid_key() -> Error {
    rejection(
        "IDEMPOTENCY_KEY_INVALID",
        400,
        "The idempotency key must be 1 to 255 printable ASCII characters",
        None,
    )
}

fn store_error(error: IdempotencyError, retry_after: Duration) -> Error {
    let seconds = retry_after
        .as_secs()
        .saturating_add(u64::from(retry_after.subsec_nanos() != 0));
    let (code, status, retry) = match error {
        IdempotencyError::Conflict => ("IDEMPOTENCY_KEY_REUSED", 422, None),
        IdempotencyError::InProgress => ("IDEMPOTENCY_KEY_IN_USE", 409, Some(seconds)),
        IdempotencyError::Unreadable => ("IDEMPOTENCY_RECORD_UNREADABLE", 500, None),
        _ => ("IDEMPOTENCY_STORE_UNAVAILABLE", 503, None),
    };
    rejection(code, status, &error.to_string(), retry)
}

fn rejection(code: &str, status: u16, message: &str, retry: Option<u64>) -> Error {
    Error::new(message).extend_with(|_, ext| {
        ext.set("code", code);
        ext.set("httpStatus", status);
        if let Some(retry) = retry {
            ext.set("retryAfter", retry);
        }
    })
}
