//! The in-process byte cache behind [`Cache`](crate::cache::Cache).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::cache::{Cache, CacheError};

use super::poisoned;

/// Most entries an [`InMemoryCache`] holds before the oldest is evicted.
///
/// Matches the default verified-token capacity: large enough that a busy replica
/// keeps its working set, small enough that unique keys from an unauthenticated
/// route cannot grow the map until the process runs out of memory.
const DEFAULT_CAPACITY: usize = 10_000;

/// In-process byte cache with TTLs and a capacity bound.
///
/// Unlike the budget and the lock this is a pure convenience: a single replica
/// could keep these bytes in a field, and nothing here is larger than the feed
/// and token payloads the service already handles. Writes sweep expired entries
/// and evict the oldest live one at capacity, so a caller that writes unique keys
/// — a shared-link scan, say — cannot make the map grow without bound.
#[derive(Debug)]
pub struct InMemoryCache {
    capacity: usize,
    entries: Mutex<HashMap<String, Entry>>,
}

impl Default for InMemoryCache {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
struct Entry {
    value: Vec<u8>,
    /// `None` when the TTL overflowed an `Instant`; such an entry never expires.
    expires_at: Option<Instant>,
    /// When the entry was last written, used to pick an eviction victim.
    inserted_at: Instant,
}

impl Entry {
    fn is_live(&self, now: Instant) -> bool {
        self.expires_at.is_none_or(|expires_at| expires_at > now)
    }
}

impl InMemoryCache {
    /// Create an empty cache bounded by [`DEFAULT_CAPACITY`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CAPACITY)
    }

    /// Create an empty cache holding at most `capacity` live entries.
    ///
    /// A capacity of zero stores nothing; every write is a no-op.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn table(&self) -> Result<std::sync::MutexGuard<'_, HashMap<String, Entry>>, CacheError> {
        self.entries.lock().map_err(|_| poisoned("cache"))
    }

    /// Read `key` at `now`, dropping it first if it has expired.
    ///
    /// The explicit instant is the test seam; production code goes through
    /// [`Cache::get`].
    ///
    /// # Errors
    /// Returns [`CacheError::Unavailable`] if the cache map is poisoned.
    pub fn get_at(&self, key: &str, now: Instant) -> Result<Option<Vec<u8>>, CacheError> {
        let mut entries = self.table()?;
        let expired = entries.get(key).is_some_and(|entry| !entry.is_live(now));
        if expired {
            entries.remove(key);
            return Ok(None);
        }
        Ok(entries.get(key).map(|entry| entry.value.clone()))
    }

    /// Write `value` under `key` until `now + ttl`.
    ///
    /// Expired entries are swept first; if the cache is still at capacity and
    /// `key` is new, the entry written longest ago is evicted to make room.
    ///
    /// # Errors
    /// Returns [`CacheError::Unavailable`] if the cache map is poisoned.
    pub fn set_at(
        &self,
        key: &str,
        value: &[u8],
        ttl: Duration,
        now: Instant,
    ) -> Result<(), CacheError> {
        if self.capacity == 0 {
            return Ok(());
        }
        let mut entries = self.table()?;
        entries.retain(|_, entry| entry.is_live(now));
        if entries.len() >= self.capacity && !entries.contains_key(key) {
            let oldest = entries
                .iter()
                .min_by_key(|(_, entry)| entry.inserted_at)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        entries.insert(
            key.to_owned(),
            Entry {
                value: value.to_vec(),
                expires_at: now.checked_add(ttl),
                inserted_at: now,
            },
        );
        Ok(())
    }

    /// Forget `key` immediately.
    ///
    /// # Errors
    /// Returns [`CacheError::Unavailable`] if the cache map is poisoned.
    pub fn remove(&self, key: &str) -> Result<(), CacheError> {
        let mut entries = self.table()?;
        entries.remove(key);
        Ok(())
    }
}

impl Cache for InMemoryCache {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, CacheError>> + Send + 'a>> {
        Box::pin(async move { self.get_at(key, Instant::now()) })
    }

    fn set<'a>(
        &'a self,
        key: &'a str,
        value: &'a [u8],
        ttl: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<(), CacheError>> + Send + 'a>> {
        Box::pin(async move { self.set_at(key, value, ttl, Instant::now()) })
    }

    fn delete<'a>(
        &'a self,
        key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), CacheError>> + Send + 'a>> {
        Box::pin(async move { self.remove(key) })
    }
}
