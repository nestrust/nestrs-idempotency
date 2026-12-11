use crate::{IdempotencyAcquireResult, IdempotencyStore, IdempotencyStoredResponse};
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Mutex,
    time::{Duration, Instant},
};

pub struct InMemoryIdempotencyStore {
    entries: Mutex<HashMap<String, Record>>,
    capacity: usize,
}

struct Record {
    fingerprint: String,
    expires_at: Instant,
    state: State,
}

enum State {
    InFlight(String),
    Completed(IdempotencyStoredResponse),
}

impl Default for InMemoryIdempotencyStore {
    fn default() -> Self {
        Self::new(10_000)
    }
}

impl InMemoryIdempotencyStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            capacity,
        }
    }
}

impl Record {
    fn owned_by(&self, owner: &str, now: Instant) -> bool {
        now < self.expires_at && matches!(&self.state, State::InFlight(token) if token == owner)
    }
}

#[async_trait::async_trait]
impl IdempotencyStore for InMemoryIdempotencyStore {
    async fn acquire(
        &self,
        key: &str,
        owner: &str,
        fingerprint: &str,
        lock_ttl: Duration,
    ) -> Result<IdempotencyAcquireResult, String> {
        let mut records = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let now = Instant::now();
        if records
            .get(key)
            .is_some_and(|record| record.expires_at <= now)
        {
            records.remove(key);
        }
        if records.len() >= self.capacity && !records.contains_key(key) {
            records.retain(|_, record| record.expires_at > now);
        }
        let full = records.len() >= self.capacity;
        match records.entry(key.into()) {
            Entry::Occupied(record) => {
                let record = record.get();
                let fingerprint = record.fingerprint.clone();
                Ok(match &record.state {
                    State::InFlight(_) => IdempotencyAcquireResult::InFlight { fingerprint },
                    State::Completed(response) => IdempotencyAcquireResult::Completed {
                        fingerprint,
                        response: response.clone(),
                    },
                })
            }
            Entry::Vacant(_) if full => Err("idempotency store capacity reached".into()),
            Entry::Vacant(entry) => {
                entry.insert(Record {
                    fingerprint: fingerprint.into(),
                    expires_at: now
                        .checked_add(lock_ttl)
                        .ok_or("idempotency lock TTL is too large")?,
                    state: State::InFlight(owner.into()),
                });
                Ok(IdempotencyAcquireResult::Acquired)
            }
        }
    }

    async fn complete(
        &self,
        key: &str,
        owner: &str,
        response: IdempotencyStoredResponse,
        ttl: Duration,
    ) -> Result<bool, String> {
        let mut records = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let now = Instant::now();
        let Some(record) = records.get_mut(key).filter(|r| r.owned_by(owner, now)) else {
            return Ok(false);
        };
        record.expires_at = now
            .checked_add(ttl)
            .ok_or("idempotency response TTL is too large")?;
        record.state = State::Completed(response);
        Ok(true)
    }

    async fn release(&self, key: &str, owner: &str) -> Result<bool, String> {
        let mut records = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        if records
            .get(key)
            .is_some_and(|r| r.owned_by(owner, Instant::now()))
        {
            records.remove(key);
            return Ok(true);
        }
        Ok(false)
    }

    async fn extend(&self, key: &str, owner: &str, lock_ttl: Duration) -> Result<bool, String> {
        let mut records = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        let now = Instant::now();
        let Some(record) = records.get_mut(key).filter(|r| r.owned_by(owner, now)) else {
            return Ok(false);
        };
        record.expires_at = now
            .checked_add(lock_ttl)
            .ok_or("idempotency lock TTL is too large")?;
        Ok(true)
    }
}
