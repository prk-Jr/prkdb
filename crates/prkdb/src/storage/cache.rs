use hashlink::linked_hash_map::RawEntryMut;
use hashlink::{DefaultHashBuilder, LinkedHashMap};
use parking_lot::Mutex;
use prkdb_metrics::storage::StorageMetrics;
use std::borrow::Borrow;
use std::collections::HashSet;
use std::hash::{BuildHasher, Hash};
use std::sync::{Arc, Weak};

const DEFAULT_SHARDS: usize = 16;

/// Sharded LRU cache for high-concurrency access: independent LRU maps, each behind its
/// own short lock, so an operation only ever waits for others on the same shard.
///
/// Every operation holds one shard's lock for a map operation (plus the clone of a hit)
/// and never across an await, so the locks are synchronous: a thread waiting for one is
/// blocked. Values that are expensive to clone should therefore be shared (`Arc`), as the
/// WAL adapter's are. The `async` methods are the public interface and complete on their
/// first poll.
pub struct ShardedLruCache<K, V> {
    shards: Vec<Mutex<LruCache<K, V>>>,
    /// Randomly seeded, and shared by every shard's map, so that a lookup hashes its key
    /// once, for both the shard and the bucket.
    hasher: DefaultHashBuilder,
    capacity_per_shard: usize,
}

impl<K: Eq + Hash + Clone, V: Clone> ShardedLruCache<K, V> {
    /// Create a new sharded cache with the given total capacity
    /// Capacity is distributed evenly across shards
    pub fn new(total_capacity: usize) -> Self {
        Self::with_shard_count(total_capacity, DEFAULT_SHARDS)
    }

    /// Create a sharded cache with custom shard count
    pub fn with_shard_count(total_capacity: usize, shard_count: usize) -> Self {
        Self::build(total_capacity, shard_count, None)
    }

    /// Create with metrics tracking
    pub fn with_metrics(total_capacity: usize, metrics: Arc<StorageMetrics>) -> Self {
        Self::build(
            total_capacity,
            DEFAULT_SHARDS,
            Some(Arc::downgrade(&metrics)),
        )
    }

    fn build(
        total_capacity: usize,
        shard_count: usize,
        metrics: Option<Weak<StorageMetrics>>,
    ) -> Self {
        let capacity_per_shard = (total_capacity / shard_count).max(1);
        let hasher = DefaultHashBuilder::default();
        let shards = (0..shard_count)
            .map(|_| {
                Mutex::new(LruCache {
                    metrics: metrics.clone(),
                    ..LruCache::with_hasher(capacity_per_shard, hasher)
                })
            })
            .collect();
        Self {
            shards,
            hasher,
            capacity_per_shard,
        }
    }

    /// Total entries this cache holds before evicting, across all shards.
    pub fn capacity(&self) -> usize {
        self.capacity_per_shard * self.shards.len()
    }

    /// The shard for a key hash. The shard's map takes its bucket from the low bits and
    /// its tag from the top seven, so the shard comes from the bits between them.
    #[inline]
    fn shard(&self, hash: u64) -> &Mutex<LruCache<K, V>> {
        &self.shards[(hash >> 32) as usize % self.shards.len()]
    }

    /// Get a value from the cache
    pub async fn get(&self, key: &K) -> Option<V> {
        self.get_if(key, |_| true)
    }

    /// Marks the entry for `key` most recently used and returns its value if `accept`
    /// does. Borrow guarantees the lookup hashes like the stored key, for the shard as
    /// well as for its map. Only the clone happens under the shard's lock.
    #[inline]
    pub(super) fn get_if<Q>(&self, key: &Q, accept: impl FnOnce(&V) -> bool) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hasher.hash_one(key);
        let mut shard = self.shard(hash).lock();
        match shard.map.raw_entry_mut().from_key_hashed_nocheck(hash, key) {
            RawEntryMut::Occupied(mut entry) => {
                entry.to_back();
                accept(entry.get()).then(|| entry.get().clone())
            }
            RawEntryMut::Vacant(_) => None,
        }
    }

    /// Insert a value into the cache
    pub async fn put(&self, key: K, value: V) {
        self.store(key, value);
    }

    pub(super) fn store(&self, key: K, value: V) {
        let hash = self.hasher.hash_one(&key);
        // Freeing what this displaces can be slow, so it happens after the unlock.
        let displaced = self.shard(hash).lock().insert(hash, key, value);
        drop(displaced);
    }

    /// Insert multiple entries, in order. Only the last value of a repeated key is stored:
    /// the shards are locked entry by entry, so a reader could otherwise be given a value
    /// that the batch itself replaces.
    pub async fn put_batch(&self, entries: Vec<(K, V)>) {
        let [_, _, ..] = entries[..] else {
            entries.into_iter().for_each(|(k, v)| self.store(k, v));
            return;
        };
        let last = self.last_of_each_key(&entries);
        for ((key, value), last) in entries.into_iter().zip(last) {
            if last {
                self.store(key, value);
            }
        }
    }

    /// For each entry, whether no later one has its key.
    fn last_of_each_key(&self, entries: &[(K, V)]) -> Vec<bool> {
        let mut seen = HashSet::with_capacity_and_hasher(entries.len(), self.hasher);
        let mut last: Vec<bool> = entries
            .iter()
            .rev()
            .map(|(key, _)| seen.insert(key))
            .collect();
        last.reverse();
        last
    }

    /// Remove multiple keys
    pub async fn remove_batch(&self, keys: Vec<K>) {
        for key in &keys {
            self.evict(key);
        }
    }

    /// Remove a key from the cache
    pub async fn remove(&self, key: &K) {
        self.evict(key);
    }

    fn evict(&self, key: &K) {
        let hash = self.hasher.hash_one(key);
        let removed = self.shard(hash).lock().take(hash, key);
        drop(removed);
    }

    /// Get total cache size across all shards
    pub async fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }

    /// Check if cache is empty
    pub async fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| shard.lock().is_empty())
    }

    /// Clear all shards
    pub async fn clear(&self) {
        for shard in &self.shards {
            let emptied: Vec<_> = shard.lock().map.drain().collect();
            drop(emptied);
        }
    }

    /// Estimate cache size in bytes across all shards
    /// For Vec<u8> keys and values, this is reasonably accurate
    pub async fn estimate_size_bytes(&self) -> u64
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.shards
            .iter()
            .map(|shard| shard.lock().estimate_size_bytes())
            .sum()
    }
}

/// LRU cache with configurable capacity and optional metrics tracking.
///
/// Backed by `hashlink::LinkedHashMap`, a hash map threaded through a doubly linked list
/// in recency order (least recently used at the front), so `get`, `put` and eviction are
/// all O(1). The previous version stamped each entry with an access counter and found the
/// victim by scanning the whole map on every evicting `put`, which made a full cache's
/// write path O(capacity) and dominated the WAL adapter's CPU profile.
pub struct LruCache<K, V> {
    capacity: usize,
    map: LinkedHashMap<K, V>,
    metrics: Option<Weak<StorageMetrics>>, // Weak reference to avoid circular dependencies
}

impl<K: Eq + Hash + Clone, V: Clone> LruCache<K, V> {
    /// Create a new LRU cache with the given capacity. A capacity of 0 still holds the
    /// most recent entry, as it always has.
    pub fn new(capacity: usize) -> Self {
        Self::with_hasher(capacity, DefaultHashBuilder::default())
    }

    fn with_hasher(capacity: usize, hasher: DefaultHashBuilder) -> Self {
        Self {
            capacity: capacity.max(1),
            map: LinkedHashMap::with_capacity_and_hasher(capacity, hasher),
            metrics: None,
        }
    }

    /// Create a new LRU cache with metrics tracking
    pub fn with_metrics(capacity: usize, metrics: Arc<StorageMetrics>) -> Self {
        Self {
            metrics: Some(Arc::downgrade(&metrics)),
            ..Self::new(capacity)
        }
    }

    /// Get a value from the cache, marking it most recently used
    pub fn get(&mut self, key: &K) -> Option<V> {
        self.map.to_back(key).map(|value| value.clone())
    }

    /// Insert a value into the cache, marking it most recently used. Inserting a new key
    /// into a full cache evicts the least recently used entry; overwriting a key never
    /// evicts.
    pub fn put(&mut self, key: K, value: V) {
        let hash = self.map.hasher().hash_one(&key);
        self.insert(hash, key, value);
    }

    /// [`Self::put`] given the key's hash. Returns what is left over, for the caller to
    /// free: the given key and the value it replaced, or the entry it evicted.
    fn insert(&mut self, hash: u64, key: K, value: V) -> Option<(K, V)> {
        match self.map.raw_entry_mut().from_key_hashed_nocheck(hash, &key) {
            RawEntryMut::Occupied(mut entry) => {
                entry.to_back();
                return Some((key, entry.replace_value(value)));
            }
            RawEntryMut::Vacant(entry) => {
                entry.insert_hashed_nocheck(hash, key, value);
            }
        }
        if self.map.len() > self.capacity {
            self.evict_lru()
        } else {
            None
        }
    }

    /// Removes and returns the entry for `key`, given its hash.
    fn take(&mut self, hash: u64, key: &K) -> Option<(K, V)> {
        match self.map.raw_entry_mut().from_key_hashed_nocheck(hash, key) {
            RawEntryMut::Occupied(entry) => Some(entry.remove_entry()),
            RawEntryMut::Vacant(_) => None,
        }
    }

    /// Remove a key from the cache
    pub fn remove(&mut self, key: &K) {
        self.map.remove(key);
    }

    /// Clear the entire cache
    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// Get the current size of the cache
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Check if the cache is empty
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Evict the least recently used item
    fn evict_lru(&mut self) -> Option<(K, V)> {
        let evicted = self.map.pop_front();
        if evicted.is_some() {
            if let Some(metrics) = self.metrics.as_ref().and_then(Weak::upgrade) {
                metrics.record_cache_eviction();
            }
        }
        evicted
    }

    /// Estimate cache size in bytes (rough approximation)
    /// For Vec<u8> keys and values, this is reasonably accurate
    pub fn estimate_size_bytes(&self) -> u64
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.map
            .iter()
            .map(|(k, v)| (k.as_ref().len() + v.as_ref().len()) as u64)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn test_lru_basic() {
        let mut cache = LruCache::new(2);

        cache.put(1, "one");
        cache.put(2, "two");

        assert_eq!(cache.get(&1), Some("one"));
        assert_eq!(cache.get(&2), Some("two"));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn test_lru_eviction() {
        let mut cache = LruCache::new(2);

        cache.put(1, "one");
        cache.put(2, "two");
        cache.put(3, "three"); // Should evict key 1

        assert_eq!(cache.get(&1), None);
        assert_eq!(cache.get(&2), Some("two"));
        assert_eq!(cache.get(&3), Some("three"));
    }

    #[test]
    fn test_lru_access_order() {
        let mut cache = LruCache::new(2);

        cache.put(1, "one");
        cache.put(2, "two");
        cache.get(&1); // Access key 1, making it more recent
        cache.put(3, "three"); // Should evict key 2, not 1

        assert_eq!(cache.get(&1), Some("one"));
        assert_eq!(cache.get(&2), None);
        assert_eq!(cache.get(&3), Some("three"));
    }

    #[tokio::test]
    async fn test_sharded_cache_basic() {
        let cache = ShardedLruCache::new(100);
        assert!(cache.is_empty().await);

        cache.put(vec![1], vec![10]).await;
        // One entry leaves every other shard empty, and the cache is still not.
        assert!(!cache.is_empty().await);
        cache.put(vec![2], vec![20]).await;

        assert_eq!(cache.get(&vec![1]).await, Some(vec![10]));
        assert_eq!(cache.get(&vec![2]).await, Some(vec![20]));
    }

    #[tokio::test]
    async fn test_sharded_cache_batch() {
        let cache = ShardedLruCache::new(100);

        let entries = vec![
            (vec![1], vec![10]),
            (vec![2], vec![20]),
            (vec![3], vec![30]),
        ];

        cache.put_batch(entries).await;

        assert_eq!(cache.get(&vec![1]).await, Some(vec![10]));
        assert_eq!(cache.get(&vec![2]).await, Some(vec![20]));
        assert_eq!(cache.get(&vec![3]).await, Some(vec![30]));
    }

    #[test]
    fn test_lru_evicts_in_least_recently_used_order() {
        let mut cache = LruCache::new(3);
        cache.put(1, 10);
        cache.put(2, 20);
        cache.put(3, 30);
        cache.get(&1); // order, oldest first: 2, 3, 1
        cache.put(4, 40); // evicts 2
        assert_eq!(cache.get(&2), None);
        cache.put(5, 50); // evicts 3
        assert_eq!(cache.get(&3), None);
        // 1, 4, 5 remain, oldest first (a get that misses touches nothing)
        cache.put(6, 60); // evicts 1
        assert_eq!(cache.get(&1), None);
        assert_eq!(cache.get(&4), Some(40));
        assert_eq!(cache.get(&5), Some(50));
        assert_eq!(cache.get(&6), Some(60));
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn test_lru_overwrite_refreshes_recency_without_evicting() {
        let mut cache = LruCache::new(2);
        cache.put(1, "one");
        cache.put(2, "two");
        cache.put(1, "uno"); // overwrite at capacity: no eviction, 1 becomes most recent
        assert_eq!(cache.len(), 2);
        cache.put(3, "three"); // evicts 2, the least recently used
        assert_eq!(cache.get(&1), Some("uno"));
        assert_eq!(cache.get(&2), None);
        assert_eq!(cache.get(&3), Some("three"));
    }

    #[test]
    fn test_lru_zero_capacity_holds_one_entry() {
        // The scanning implementation always kept the newest entry, even at capacity 0.
        let mut cache = LruCache::new(0);
        cache.put(1, "one");
        assert_eq!(cache.get(&1), Some("one"));
        cache.put(2, "two");
        assert_eq!(cache.get(&1), None);
        assert_eq!(cache.get(&2), Some("two"));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn test_lru_remove_and_clear() {
        let mut cache = LruCache::new(2);
        cache.put(1, "one");
        cache.put(2, "two");
        cache.remove(&1);
        cache.remove(&42); // absent: no-op
        assert_eq!(cache.len(), 1);
        cache.put(3, "three"); // a slot was free: nothing evicted
        assert_eq!(cache.get(&2), Some("two"));
        assert_eq!(cache.get(&3), Some("three"));
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.get(&2), None);
    }

    #[test]
    fn test_lru_records_one_eviction_metric_per_eviction() {
        let metrics = Arc::new(StorageMetrics::new());
        let mut cache = LruCache::with_metrics(2, metrics.clone());
        cache.put(1, 1);
        cache.put(2, 2);
        cache.put(1, 11); // overwrite: not an eviction
        cache.remove(&2); // removal: not an eviction
        cache.put(3, 3);
        assert_eq!(metrics.cache_evictions(), 0);
        cache.put(4, 4);
        cache.put(5, 5);
        assert_eq!(metrics.cache_evictions(), 2);
    }

    #[test]
    fn test_lru_estimate_size_bytes() {
        let mut cache = LruCache::new(4);
        cache.put(vec![1u8, 2], vec![0u8; 10]);
        cache.put(vec![3u8], vec![0u8; 5]);
        assert_eq!(cache.estimate_size_bytes(), 18);
    }

    /// A shard at capacity evicts exactly its least recently used entry on every put, and
    /// does so without scanning: 50k evicting puts into a full 50k-entry shard cost 2.5e9
    /// entry visits with the old min-by-access-time scan, and take milliseconds with a
    /// linked LRU. The time bound is deliberately loose (it only has to tell O(1) from
    /// O(n) per put), so a slow CI machine does not flake it.
    #[test]
    fn test_full_shard_evicts_lru_entry_in_constant_time() {
        const CAP: u32 = 50_000;
        let mut cache = LruCache::new(CAP as usize);
        for k in 0..CAP {
            cache.put(k, k);
        }
        assert_eq!(cache.get(&0), Some(0)); // 0 is now the most recently used

        let start = std::time::Instant::now();
        for k in CAP..(2 * CAP - 1) {
            cache.put(k, k);
        }
        let elapsed = start.elapsed();

        assert_eq!(cache.len(), CAP as usize);
        assert_eq!(
            cache.get(&0),
            Some(0),
            "the touched entry outlived the rest"
        );
        for k in 1..CAP {
            assert_eq!(cache.get(&k), None, "key {k} should have been evicted");
        }
        assert!(
            elapsed < std::time::Duration::from_secs(10),
            "49_999 evicting puts took {elapsed:?}: eviction is not O(1)"
        );
    }

    #[test]
    fn test_sharded_capacity_is_per_shard_floor_times_shards() {
        assert_eq!(ShardedLruCache::<u32, u32>::new(1_600).capacity(), 1_600);
        assert_eq!(ShardedLruCache::<u32, u32>::new(1_610).capacity(), 1_600);
        assert_eq!(ShardedLruCache::<u32, u32>::new(16).capacity(), 16);
        assert_eq!(ShardedLruCache::<u32, u32>::new(5).capacity(), 16); // max(1, 5/16)
        assert_eq!(ShardedLruCache::<u32, u32>::new(0).capacity(), 16);
        let metrics = Arc::new(StorageMetrics::new());
        assert_eq!(
            ShardedLruCache::<u32, u32>::with_metrics(100_000, metrics).capacity(),
            100_000
        );
        assert_eq!(
            ShardedLruCache::<u32, u32>::with_shard_count(10, 4).capacity(),
            8
        );
    }

    #[tokio::test]
    async fn test_sharded_cache_never_exceeds_capacity() {
        let cache = ShardedLruCache::new(64);
        for i in 0..10_000u32 {
            cache.put(i, i).await;
        }
        assert!(cache.len().await <= cache.capacity());
    }

    /// The setup `bench_wal_get_one` (benches/iai_hot_paths.rs) relies on: capacity 16
    /// gives every shard one slot, so 256 further distinct puts evict the first key.
    #[tokio::test]
    async fn test_sharded_capacity_16_with_256_decoys_evicts_key() {
        let cache = ShardedLruCache::new(16);
        cache.put(b"bench-key".to_vec(), vec![1u8]).await;
        for i in 0..256u32 {
            cache
                .put(format!("evict-{i}").into_bytes(), b"x".to_vec())
                .await;
        }
        assert_eq!(cache.get(&b"bench-key".to_vec()).await, None);
        assert!(cache.len().await <= 16);
    }

    #[tokio::test]
    async fn test_sharded_put_batch_last_write_of_a_key_wins() {
        let cache = ShardedLruCache::new(100);
        cache
            .put_batch(vec![
                (vec![1u8], (1u64, vec![10u8])),
                (vec![2u8], (1u64, vec![20u8])),
                (vec![1u8], (1u64, vec![11u8])),
            ])
            .await;
        assert_eq!(cache.get(&vec![1u8]).await, Some((1, vec![11])));
        assert_eq!(cache.get(&vec![2u8]).await, Some((1, vec![20])));
        assert_eq!(cache.len().await, 2);
    }

    #[tokio::test]
    async fn test_sharded_put_batch_keeps_op_order_within_a_shard() {
        // One shard of capacity 2: the batch's later entries are the more recent.
        let cache = ShardedLruCache::with_shard_count(2, 1);
        cache.put_batch(vec![(1u32, 1u32), (2, 2), (3, 3)]).await;
        assert_eq!(cache.get(&1).await, None);
        assert_eq!(cache.get(&2).await, Some(2));
        assert_eq!(cache.get(&3).await, Some(3));
    }

    #[tokio::test]
    async fn test_sharded_remove_and_remove_batch() {
        let cache = ShardedLruCache::new(100);
        for i in 0..10u32 {
            cache.put(i, i).await;
        }
        cache.remove(&0).await;
        cache.remove_batch(vec![1, 2, 3, 99]).await;
        for i in 0..4u32 {
            assert_eq!(cache.get(&i).await, None);
        }
        for i in 4..10u32 {
            assert_eq!(cache.get(&i).await, Some(i));
        }
        assert_eq!(cache.len().await, 6);
        cache.clear().await;
        assert!(cache.is_empty().await);
    }

    #[tokio::test]
    async fn a_busy_cache_shard_waits_and_promotes_the_hit() {
        let cache = ShardedLruCache::with_shard_count(2, 1);
        cache.put(b"one".to_vec(), 1).await;
        cache.put(b"two".to_vec(), 2).await;
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let guard = cache.shards[0].lock();
            let cache = &cache;
            scope.spawn(move || {
                sent.send(None).unwrap();
                sent.send(Some(cache.get_if(&b"one"[..], |_| true)))
                    .unwrap();
            });
            assert_eq!(received.recv().unwrap(), None);
            // The reader is running and cannot answer while the shard is held. The wait
            // gives one that does not block time to be caught; it never fails a sound one.
            let early = received.recv_timeout(std::time::Duration::from_millis(100));
            assert!(early.is_err(), "answered while the shard was held");
            drop(guard);
            assert_eq!(received.recv().unwrap(), Some(Some(1)));
        });
        cache.put(b"three".to_vec(), 3).await;
        assert_eq!(cache.get_if(&b"two"[..], |_| true), None);
    }

    /// The WAL adapter gives every entry of a batch one LSN, so a reader could not tell a
    /// superseded value of a repeated key from the batch's last one. It must never be in
    /// the cache, not even until the batch reaches the next entry.
    #[tokio::test]
    async fn put_batch_never_stores_a_superseded_value() {
        type Values = ShardedLruCache<u32, Arc<Superseded>>;
        struct Superseded(Weak<Values>, bool, Arc<AtomicUsize>);
        impl Drop for Superseded {
            fn drop(&mut self) {
                if let (Some(cache), true) = (self.0.upgrade(), self.1) {
                    // One that had been stored would be freed by its replacement, with
                    // the key present.
                    let stored = cache.shards[0].lock().map.contains_key(&1);
                    assert!(!stored, "a superseded value was stored");
                    self.2.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let freed = Arc::new(AtomicUsize::new(0));
        let cache: Arc<Values> = Arc::new(ShardedLruCache::with_shard_count(8, 1));
        let value = |old| Arc::new(Superseded(Arc::downgrade(&cache), old, freed.clone()));
        let entries = vec![
            (1, value(true)),
            (1, value(true)),
            (1, value(false)),
            (2, value(false)),
        ];
        cache.put_batch(entries).await;
        assert_eq!(freed.load(Ordering::Relaxed), 2);
        assert!(!cache.get(&1).await.unwrap().1);
        assert!(cache.get(&2).await.is_some());
    }

    /// Freeing a large key or value takes long enough to matter to a thread blocked on the
    /// shard, so whatever an operation displaces is freed after the lock is released.
    #[tokio::test]
    async fn displaced_entries_are_freed_outside_the_shard_lock() {
        type Probes = ShardedLruCache<Probe, Probe>;
        #[derive(Clone)]
        struct Probe(u32, Weak<Probes>, Arc<AtomicUsize>);
        impl PartialEq for Probe {
            fn eq(&self, other: &Self) -> bool {
                self.0 == other.0
            }
        }
        impl Eq for Probe {}
        impl Hash for Probe {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.0.hash(state);
            }
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                if let Some(cache) = self.1.upgrade() {
                    let free = cache.shards[0].try_lock().is_some();
                    assert!(free, "freed under the shard's lock");
                    self.2.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let freed = Arc::new(AtomicUsize::new(0));
        let cache: Arc<Probes> = Arc::new(ShardedLruCache::with_shard_count(1, 1));
        let probe = |n| Probe(n, Arc::downgrade(&cache), freed.clone());
        cache.put(probe(1), probe(1)).await;
        cache.put(probe(1), probe(1)).await;
        assert_eq!(freed.load(Ordering::Relaxed), 2, "replaced");
        cache.put(probe(2), probe(2)).await;
        assert_eq!(freed.load(Ordering::Relaxed), 4, "evicted");
        cache.remove(&probe(2)).await;
        // The entry, and the key it was looked up by.
        assert_eq!(freed.load(Ordering::Relaxed), 7, "removed");
        cache.put(probe(3), probe(3)).await;
        cache.clear().await;
        assert_eq!(freed.load(Ordering::Relaxed), 9, "cleared");
    }

    /// The shard comes from hash bits the shard's own map does not use (its low bits and
    /// its top seven), every shard is used, and none receives a disproportionate share of
    /// the keys.
    #[tokio::test]
    async fn keys_spread_over_every_shard() {
        let cache = ShardedLruCache::with_shard_count(1 << 20, 16);
        let shard = |hash| std::ptr::from_ref(cache.shard(hash));
        for bit in (0..32).chain(57..64) {
            assert_eq!(shard(1 << bit), shard(0), "the shard depends on bit {bit}");
        }
        for k in 0..16_000u32 {
            cache.put(format!("key-{k}").into_bytes(), k).await;
        }
        for shard in &cache.shards {
            let held = shard.lock().len();
            // The mean is 1000 and its standard deviation 31.
            assert!((750..1250).contains(&held), "a shard holds {held} keys");
        }
    }

    #[tokio::test]
    async fn sharded_caches_count_evictions_from_every_shard() {
        let metrics = Arc::new(StorageMetrics::new());
        let cache = ShardedLruCache::with_metrics(16, metrics.clone());
        for k in 0..1_000u32 {
            cache.put(k, k).await;
        }
        assert_eq!(
            metrics.cache_evictions() as usize,
            1_000 - cache.len().await
        );
    }

    #[tokio::test]
    async fn borrowed_hits_promote_the_same_entry_as_owned_keys() {
        let cache = ShardedLruCache::with_shard_count(2, 1);
        cache.put(b"first".to_vec(), (7, vec![1])).await;
        cache.put(b"second".to_vec(), (8, vec![2])).await;
        assert_eq!(cache.get_if(&b"first"[..], |_| true), Some((7, vec![1])));
        cache.put(b"third".to_vec(), (9, vec![3])).await;
        assert!(cache.get(&b"second".to_vec()).await.is_none());
        assert_eq!(cache.get(&b"first".to_vec()).await, Some((7, vec![1])));
        let sharded = ShardedLruCache::with_shard_count(64, 16);
        for k in 0u8..64 {
            sharded.put(vec![k], k).await;
            assert_eq!(sharded.get_if(&[k][..], |_| true), Some(k));
        }
    }

    #[tokio::test]
    async fn test_sharded_cache_replaces_stale_lsn_entry() {
        // wal_adapter caches (lsn, value) and only serves an entry whose LSN matches the
        // index; a newer write must replace, never sit beside, the older entry.
        let cache = ShardedLruCache::new(100);
        cache.put(b"k".to_vec(), (1u64, b"old".to_vec())).await;
        cache.put(b"k".to_vec(), (2u64, b"new".to_vec())).await;
        assert_eq!(cache.get(&b"k".to_vec()).await, Some((2, b"new".to_vec())));
        assert_eq!(cache.len().await, 1);
    }

    #[tokio::test]
    async fn test_sharded_estimate_size_bytes() {
        let cache = ShardedLruCache::new(100);
        cache.put(vec![1u8], vec![0u8; 9]).await;
        cache.put(vec![2u8, 3], vec![0u8; 3]).await;
        assert_eq!(cache.estimate_size_bytes().await, 15);
    }
}
