use crate::errors;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::resp::Command;

#[path = "shard_images.rs"]
mod images;
#[path = "shard_messages.rs"]
mod messages;
pub use images::*;
pub use messages::*;

/// A purely thread-local key-value store for one shard powered by RudisTable.
/// Because this shard is accessed only by the thread running on its assigned CPU core,
/// it requires NO Mutex and NO cross-thread synchronization.
pub struct ShardDb {
    pub table: crate::table::RudisTable,
    pub current_db: usize,
    pub tables: Vec<Option<crate::table::RudisTable>>,
    pub port: u16,
    pub shard_id: usize,
    pub tier_manager: Option<std::rc::Rc<crate::tiering::ShardTierManager>>,
    pub vector_indexes: std::collections::HashMap<String, crate::vector::HnswIndex>,
    pub semantic_caches: hashbrown::HashMap<Bytes, crate::vector::SemanticCache>,
    pub agent_memories: hashbrown::HashMap<Bytes, crate::agent::AgentMemorySession>,
    pub llm_quotas: hashbrown::HashMap<Bytes, crate::agent::LlmQuotaBucket>,
    pub agent_checkpoints: hashbrown::HashMap<Bytes, crate::agent::AgentCheckpointThread>,
    pub agent_tools: hashbrown::HashMap<Bytes, crate::agent::AgentToolRegistry>,
    pub crdt_store: crate::crdt::CrdtStore,
    pub json_store: crate::json::JsonStore,
    pub probabilistic_store: crate::probabilistic::ProbabilisticStore,
    pub sticky_keys: hashbrown::HashSet<Bytes>,
    /// Keys clients wrote while this server was a writable replica, with
    /// their DB. A replica doesn't expire its master's keys (it waits for
    /// the master's DEL), so these, which the master never sees, are
    /// expired from here (`expire_replica_local_keys`), as Redis does with
    /// its `slaveKeysWithExpire`.
    pub replica_local_keys: hashbrown::HashSet<(usize, Bytes)>,
    pub search_indices: std::collections::HashMap<String, crate::search::InvertedIndex>,
}

impl ShardDb {
    pub fn new(port: u16) -> Self {
        Self {
            table: crate::table::RudisTable::new(),
            current_db: 0,
            tables: Vec::new(),
            port,
            shard_id: 0,
            tier_manager: None,
            vector_indexes: std::collections::HashMap::new(),
            semantic_caches: hashbrown::HashMap::new(),
            agent_memories: hashbrown::HashMap::new(),
            llm_quotas: hashbrown::HashMap::new(),
            agent_checkpoints: hashbrown::HashMap::new(),
            agent_tools: hashbrown::HashMap::new(),
            crdt_store: crate::crdt::CrdtStore::new(port),
            json_store: crate::json::JsonStore::new(),
            probabilistic_store: crate::probabilistic::ProbabilisticStore::new(),
            sticky_keys: hashbrown::HashSet::new(),
            replica_local_keys: hashbrown::HashSet::new(),
            search_indices: std::collections::HashMap::new(),
        }
    }

    #[inline(always)]
    pub fn select_db(&mut self, target_db: usize) {
        if self.current_db != target_db {
            self.switch_db_slow(target_db);
        }
    }

    #[cold]
    fn switch_db_slow(&mut self, target_db: usize) {
        let old_db = self.current_db;
        let max_idx = old_db.max(target_db);
        if self.tables.len() <= max_idx {
            self.tables.resize_with(max_idx + 1, || None);
        }
        let target_table = self.tables[target_db].take().unwrap_or_default();
        let old_table = std::mem::replace(&mut self.table, target_table);
        self.tables[old_db] = Some(old_table);
        self.current_db = target_db;
    }

    #[inline]
    pub fn table_for_db(&self, db_idx: usize) -> Option<&crate::table::RudisTable> {
        if db_idx == self.current_db {
            Some(&self.table)
        } else {
            self.tables.get(db_idx).and_then(|t| t.as_ref())
        }
    }

    #[inline]
    pub fn table_for_db_mut(&mut self, db_idx: usize) -> &mut crate::table::RudisTable {
        if db_idx == self.current_db {
            return &mut self.table;
        }
        if self.tables.len() <= db_idx {
            self.tables.resize_with(db_idx + 1, || None);
        }
        self.tables[db_idx].get_or_insert_with(crate::table::RudisTable::new)
    }

    #[inline]
    pub fn max_db_len(&self) -> usize {
        self.tables.len().max(self.current_db + 1)
    }

    #[inline]
    pub fn total_used_memory(&self) -> usize {
        let mut total = self.table.used_memory();
        for (idx, opt) in self.tables.iter().enumerate() {
            if idx != self.current_db
                && let Some(t) = opt
            {
                total += t.used_memory();
            }
        }
        total
    }

    /// [`crate::table::RudisTable::eviction_size`] summed over every DB.
    pub fn eviction_size(&self) -> usize {
        let mut total = self.table.eviction_size();
        for (idx, opt) in self.tables.iter().enumerate() {
            if idx != self.current_db
                && let Some(t) = opt
            {
                total += t.eviction_size();
            }
        }
        total
    }

    /// See [`crate::table::RudisTable::refresh_data_step`]; every DB.
    pub fn refresh_data_step(&mut self, budget: usize) {
        self.table.refresh_data_step(budget);
        for (idx, opt) in self.tables.iter_mut().enumerate() {
            if idx != self.current_db
                && let Some(t) = opt
            {
                t.refresh_data_step(budget);
            }
        }
    }

    /// [`crate::table::RudisTable::memory_breakdown`] summed over every DB.
    pub fn memory_breakdown(&self) -> crate::table::MemoryBreakdown {
        let mut total = self.table.memory_breakdown();
        for (idx, opt) in self.tables.iter().enumerate() {
            if idx != self.current_db
                && let Some(t) = opt
            {
                total += t.memory_breakdown();
            }
        }
        total
    }

    #[inline]
    pub fn total_free_arena_bytes(&self) -> usize {
        let mut total = self.table.free_arena_bytes();
        for (idx, opt) in self.tables.iter().enumerate() {
            if idx != self.current_db
                && let Some(t) = opt
            {
                total += t.free_arena_bytes();
            }
        }
        total
    }

    /// Evicts one key under `policy`, trying the selected DB first and then
    /// the others. Like Redis, the eviction is logged as `DEL key` to `aof`
    /// and the replication stream (under the evicted key's DB, which AOF and
    /// replication pick up from `CURRENT_DB` to emit a `SELECT`), so neither
    /// an AOF replay nor a replica keeps a key the master dropped.
    pub fn try_evict_one_key(
        &mut self,
        policy: &str,
        aof: Option<&std::cell::RefCell<crate::aof::AofWriter>>,
    ) -> Option<usize> {
        let (port, shard_id) = (self.port, self.shard_id);
        let log_del = |key: &[u8]| {
            crate::replication::log_shard_mutation(port, shard_id, aof, || {
                crate::resp::Command::Del(smallvec::smallvec![Bytes::copy_from_slice(key)])
            });
        };
        let samples = crate::connection::maxmemory_samples();
        let saved_db = self.current_db;
        let prev_tl = crate::connection::CURRENT_DB.get();
        crate::connection::CURRENT_DB.set(saved_db);
        let res = self.table.try_evict_one_key_with(policy, samples, log_del);
        crate::connection::CURRENT_DB.set(prev_tl);
        if res.is_some() {
            return res;
        }
        let max_db = self.max_db_len();
        for db_idx in 0..max_db {
            if db_idx == saved_db {
                continue;
            }
            if self.table_for_db(db_idx).is_some_and(|t| !t.is_empty()) {
                self.select_db(db_idx);
                crate::connection::CURRENT_DB.set(db_idx);
                let res = self.table.try_evict_one_key_with(policy, samples, log_del);
                self.select_db(saved_db);
                crate::connection::CURRENT_DB.set(prev_tl);
                if let Some(freed) = res {
                    return Some(freed);
                }
            }
        }
        None
    }

    #[inline]
    pub fn with_shard(mut self, shard_id: usize) -> Self {
        self.shard_id = shard_id;
        self
    }

    #[inline(always)]
    pub fn has_search_indices(&self) -> bool {
        !self.search_indices.is_empty()
    }

    pub fn init_search_index(&mut self, schema: crate::search::IndexSchema) {
        let index_name = schema.name.clone();
        let on_type = schema.on_type.to_uppercase();
        let prefixes = schema.prefixes.clone();
        let prev_idx = self.search_indices.remove(&index_name);
        let mut idx = crate::search::InvertedIndex::new(schema.clone());

        if on_type == "HASH" {
            let now = crate::clock::now();
            let matching_keys: Vec<Bytes> = self
                .table
                .entries()
                .filter(|e| e.expire_at().is_none_or(|exp| exp > now))
                .filter_map(|e| {
                    let k_str = String::from_utf8_lossy(&e.key);
                    let matched = if prefixes.is_empty() {
                        true
                    } else {
                        prefixes.iter().any(|p| k_str.starts_with(p))
                    };
                    if matched {
                        Some(e.key.to_bytes())
                    } else {
                        None
                    }
                })
                .collect();
            for key in matching_keys {
                if let Ok(raw) = self.table.hgetall(&key)
                    && !raw.is_empty()
                {
                    let key_str = String::from_utf8_lossy(&key);
                    idx.add_hash_document(&key_str, &raw);
                }
            }
        } else if on_type == "JSON" {
            for (k, doc) in self.json_store.iter() {
                let k_str = String::from_utf8_lossy(k);
                let matched = if prefixes.is_empty() {
                    true
                } else {
                    prefixes.iter().any(|p| k_str.starts_with(p))
                };
                if matched {
                    let (extracted_fields, extracted_vectors) =
                        crate::search::extract_json_fields(&schema, doc);
                    idx.add_document(&k_str, extracted_fields, extracted_vectors);
                }
            }
        }

        if let Some(prev) = prev_idx {
            for meta in prev.id_to_meta.into_values() {
                if !idx.key_to_id.contains_key(&meta.key) {
                    let key_str = String::from_utf8_lossy(&meta.key).to_string();
                    let mut vmap: std::collections::HashMap<String, Vec<f32>> = meta
                        .vector_fields
                        .map(|b| b.into_iter().collect())
                        .unwrap_or_default();
                    for (field_name, vi) in &prev.vector_indices {
                        if !vmap.contains_key(field_name)
                            && let Some(v) = vi.get_vector(&meta.key)
                        {
                            vmap.insert(field_name.clone(), v.to_vec());
                        }
                    }
                    let vecs = if vmap.is_empty() { None } else { Some(vmap) };
                    let fields: std::collections::HashMap<String, String> =
                        meta.fields.into_iter().collect();
                    idx.add_document(&key_str, fields, vecs);
                }
            }
        }

        self.search_indices.insert(index_name, idx);
    }

    pub fn drop_search_index(&mut self, name: &str) -> bool {
        self.search_indices.remove(name).is_some()
    }

    /// Defines `schema` from a persisted `FT.CREATE` (AOF replay, RDB load):
    /// replaces this shard's index of that name, re-indexing its keys, and
    /// makes sure the global registry has the definition.
    pub fn define_search_index(&mut self, schema: crate::search::IndexSchema) {
        crate::search::ensure_search_index(&schema);
        // A stale index of that name must not leak documents into the new one.
        self.search_indices.remove(&schema.name);
        self.init_search_index(schema);
    }

    /// Applies a persisted `FT.ALTER` to this shard's index (see
    /// [`Self::define_search_index`]). Errors if the index is unknown.
    pub fn alter_search_index(
        &mut self,
        index: &str,
        fields: std::collections::HashMap<String, crate::search::FieldType>,
        schema_fields: Vec<crate::search::SchemaField>,
    ) -> Result<(), String> {
        let mut schema = self
            .search_indices
            .get(index)
            .and_then(|idx| idx.schema.clone())
            .ok_or_else(|| format!("Unknown Index name: {}", index))?;
        crate::search::merge_schema_fields(&mut schema, fields, schema_fields);
        crate::search::ensure_search_index(&schema);
        self.init_search_index(schema);
        Ok(())
    }

    /// Re-indexes every search index from this shard's DB 0 keys, after a
    /// load replaced the keyspace without going through the indexing hooks.
    pub fn rebuild_search_indices(&mut self) {
        if self.search_indices.is_empty() {
            return;
        }
        let schemas: Vec<crate::search::IndexSchema> = self
            .search_indices
            .values()
            .filter_map(|idx| idx.schema.clone())
            .collect();
        let saved_db = self.current_db;
        self.select_db(0);
        for schema in schemas {
            self.define_search_index(schema);
        }
        self.select_db(saved_db);
    }

    /// Re-indexes the full content of HASH `key` into matching local search indexes.
    pub fn reindex_hash_local(&mut self, key: &[u8]) {
        if self.search_indices.is_empty() {
            return;
        }
        let key_str = String::from_utf8_lossy(key);
        let any_matching = self.search_indices.values().any(|idx| {
            idx.schema.as_ref().is_some_and(|schema| {
                schema.on_type.eq_ignore_ascii_case("HASH")
                    && (schema.prefixes.is_empty()
                        || schema.prefixes.iter().any(|p| key_str.starts_with(p)))
            })
        });
        if !any_matching {
            return;
        }
        let raw = self.table.hgetall(key).unwrap_or_default();
        if raw.is_empty() {
            self.delete_document_local(&key_str);
            return;
        }
        for idx in self.search_indices.values_mut() {
            if let Some(schema) = &idx.schema
                && schema.on_type.eq_ignore_ascii_case("HASH")
                && (schema.prefixes.is_empty()
                    || schema.prefixes.iter().any(|p| key_str.starts_with(p)))
            {
                idx.add_hash_document(&key_str, &raw);
            }
        }
    }

    pub fn delete_document_local(&mut self, key: &str) {
        for idx in self.search_indices.values_mut() {
            idx.remove_document(key);
        }
    }

    pub fn index_json_document_local(&mut self, key: &str, root: &serde_json::Value) {
        for idx in self.search_indices.values_mut() {
            if let Some(schema) = &idx.schema {
                if schema.on_type.to_uppercase() != "JSON" {
                    continue;
                }
                let matched = if schema.prefixes.is_empty() {
                    true
                } else {
                    schema.prefixes.iter().any(|p| key.starts_with(p))
                };
                if !matched {
                    continue;
                }
                let (extracted_fields, extracted_vectors) =
                    crate::search::extract_json_fields(schema, root);
                idx.add_document(key, extracted_fields, extracted_vectors);
            }
        }
    }

    #[inline]
    pub fn get_entry(
        &mut self,
        key: &[u8],
    ) -> Option<(crate::table::RudisValue, Option<Duration>)> {
        self.table.get_entry(key)
    }

    #[inline(always)]
    pub fn get(&mut self, key: &[u8]) -> Option<Bytes> {
        self.table.get(key).ok().flatten()
    }

    /// GET semantics: like [`ShardDb::get`] but a key holding another type
    /// is a WRONGTYPE error. A tiered key reads as `Ok(None)`; callers load
    /// it from the cold tier.
    #[inline(always)]
    pub fn get_checked(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        match self.table.get(key) {
            Err(_) if self.table.is_tiered(key).is_some() => Ok(None),
            res => res,
        }
    }

    #[inline(always)]
    pub fn get_with_hash(&mut self, key: &[u8], h: u64) -> Option<Bytes> {
        self.table.get_with_hash(key, h).ok().flatten()
    }

    #[inline(always)]
    pub fn write_get_resp(&mut self, key: &[u8], out: &mut Vec<u8>) -> Result<bool, &'static str> {
        self.table.write_get_resp(key, out)
    }

    #[inline(always)]
    pub fn drain_dropped_tier(&mut self) {
        if self.table.dropped_tier.is_empty() {
            return;
        }
        if let Some(tm) = &self.tier_manager {
            for (ptr, is_cooled) in self.table.dropped_tier.drain(..) {
                tm.on_key_overwritten(ptr, is_cooled);
            }
        } else {
            self.table.dropped_tier.clear();
        }
    }

    #[inline]
    pub fn set(&mut self, key: Bytes, value: Bytes, expire_in: Option<Duration>) {
        self.table.set(key, value, expire_in);
        self.drain_dropped_tier();
    }

    #[inline]
    pub fn set_extended(
        &mut self,
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
        keepttl: bool,
    ) {
        self.table.set_extended(key, value, expire_in, keepttl);
        self.drain_dropped_tier();
    }

    #[inline(always)]
    pub fn del(&mut self, key: &[u8]) -> bool {
        if let Some(ref tm) = self.tier_manager
            && let Ok(Some(stream)) = self.table.get_stream(key)
        {
            for chunk in &stream.sealed_chunks {
                tm.on_key_deleted(chunk.ptr);
            }
        }
        let deleted = self.table.del(key);
        let raw_deleted = crate::kafka::log::delete_raw_log_on_shard(
            self.port,
            self.shard_id,
            key,
            self.tier_manager.as_ref(),
        );
        if deleted || raw_deleted {
            self.sticky_keys.remove(key);
            self.drain_dropped_tier();
            return true;
        }
        self.drain_dropped_tier();
        if !self.vector_indexes.is_empty()
            && let Ok(s) = std::str::from_utf8(key)
        {
            return self
                .vector_indexes
                .remove(s)
                .is_some_and(|idx| !idx.is_empty());
        }
        false
    }

    #[inline(always)]
    pub fn del_with_hash(&mut self, key: &[u8], hash: u64) -> bool {
        let deleted = self.table.del_with_hash(key, hash);
        if deleted {
            self.sticky_keys.remove(key);
            self.drain_dropped_tier();
            return true;
        }
        self.drain_dropped_tier();
        if !self.vector_indexes.is_empty()
            && let Ok(s) = std::str::from_utf8(key)
        {
            return self
                .vector_indexes
                .remove(s)
                .is_some_and(|idx| !idx.is_empty());
        }
        false
    }

    #[inline]
    pub fn active_defrag(&mut self) -> usize {
        self.table.active_defrag()
    }

    #[inline]
    pub fn is_sticky(&self, key: &[u8]) -> bool {
        self.sticky_keys.contains(key)
    }

    #[inline]
    pub fn stick(&mut self, key: Bytes) -> bool {
        if self.table.exists(&key) {
            self.sticky_keys.insert(key);
            true
        } else {
            false
        }
    }

    #[inline]
    pub fn unstick(&mut self, key: &[u8]) -> bool {
        self.sticky_keys.remove(key)
    }

    /// This shard's keys (DB 0) in the slots of `ranges`, in one pass.
    pub fn keys_in_slot_ranges(&mut self, ranges: &[(u16, u16)]) -> Vec<Bytes> {
        self.select_db(0);
        self.table.keys_in_slot_ranges(ranges)
    }

    #[inline]
    pub fn flush_slots(&mut self, ranges: &[(u16, u16)]) -> usize {
        let count = self.table.flush_slots(ranges);
        self.sticky_keys.retain(|k| {
            let s = crate::router::key_slot(k);
            !ranges.iter().any(|&(start, end)| s >= start && s <= end)
        });
        count
    }

    #[inline(always)]
    pub fn exists(&mut self, key: &[u8]) -> bool {
        if self.table.exists(key) {
            return true;
        }
        if !self.vector_indexes.is_empty()
            && let Ok(s) = std::str::from_utf8(key)
        {
            return self
                .vector_indexes
                .get(s)
                .is_some_and(|idx| !idx.is_empty());
        }
        false
    }

    #[inline(always)]
    pub fn exists_with_hash(&mut self, key: &[u8], hash: u64) -> bool {
        if self.table.exists_with_hash(key, hash) {
            return true;
        }
        if !self.vector_indexes.is_empty()
            && let Ok(s) = std::str::from_utf8(key)
        {
            return self
                .vector_indexes
                .get(s)
                .is_some_and(|idx| !idx.is_empty());
        }
        false
    }

    #[inline(always)]
    pub fn lpop_one(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        self.table.lpop_one(key)
    }

    #[inline(always)]
    pub fn rpop_one(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        self.table.rpop_one(key)
    }

    #[inline(always)]
    pub fn get_compact(&mut self, key: &[u8]) -> Result<Option<CompactResp>, &'static str> {
        self.table.get_compact(key)
    }

    #[inline(always)]
    pub fn hget_compact(&mut self, key: &[u8], field: &[u8]) -> Result<CompactResp, &'static str> {
        self.table.hget_compact(key, field)
    }

    #[inline(always)]
    pub fn incr_by_slice_fast(&mut self, key: &Bytes, delta: i64) -> Result<i64, &'static str> {
        self.hydrate_key(key);
        let res = self.table.incr_by_slice_fast(key, delta);
        self.drain_dropped_tier();
        res
    }

    #[inline]
    pub fn incr_by_slice(&mut self, key: &[u8], delta: i64) -> Result<i64, &'static str> {
        self.hydrate_key(key);
        let res = self.table.incr_by_slice(key, delta);
        self.drain_dropped_tier();
        res
    }

    #[inline]
    pub fn incr_by(&mut self, key: Bytes, delta: i64) -> Result<i64, String> {
        self.hydrate_key(&key);
        let res = self.table.incr_by(key, delta);
        self.drain_dropped_tier();
        res
    }

    #[inline]
    pub fn expire(
        &mut self,
        key: &[u8],
        duration: Duration,
        opts: crate::resp::ExpireOptions,
    ) -> bool {
        self.table.expire(key, duration, opts)
    }

    #[inline]
    pub fn persist(&mut self, key: &[u8]) -> bool {
        self.table.persist(key)
    }

    #[inline]
    pub fn ttl(&mut self, key: &[u8], in_millis: bool) -> i64 {
        self.table.ttl(key, in_millis)
    }

    #[inline(always)]
    pub fn hset_slice_fast(
        &mut self,
        key: &Bytes,
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        self.table.hset_slice_fast(key, fields)
    }

    #[inline]
    pub fn hset_slice(
        &mut self,
        key: &[u8],
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        self.table.hset_slice(key, fields)
    }

    #[inline]
    pub fn hset(&mut self, key: Bytes, fields: Vec<(Bytes, Bytes)>) -> Result<usize, &'static str> {
        self.table.hset(key, fields)
    }

    #[inline]
    pub fn hsetnx(
        &mut self,
        key: Bytes,
        field: Bytes,
        value: Bytes,
    ) -> Result<usize, &'static str> {
        self.table.hsetnx(key, field, value)
    }

    #[inline]
    pub fn hget(&mut self, key: &[u8], field: &[u8]) -> Result<Option<Bytes>, &'static str> {
        self.table.hget(key, field)
    }

    #[inline(always)]
    pub fn write_hget_resp(
        &mut self,
        key: &[u8],
        field: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        self.table.write_hget_resp(key, field, out)
    }

    #[inline]
    pub fn hmget(
        &mut self,
        key: &[u8],
        fields: &[Bytes],
    ) -> Result<Vec<Option<Bytes>>, &'static str> {
        self.table.hmget(key, fields)
    }

    #[inline]
    pub fn hdel(&mut self, key: &[u8], fields: &[Bytes]) -> Result<usize, &'static str> {
        self.table.hdel(key, fields)
    }

    #[inline]
    pub fn hexists(&mut self, key: &[u8], field: &[u8]) -> Result<bool, &'static str> {
        self.table.hexists(key, field)
    }

    #[inline]
    pub fn hlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        self.table.hlen(key)
    }

    #[inline]
    pub fn hgetall(&mut self, key: &[u8]) -> Result<Vec<(Bytes, Bytes)>, &'static str> {
        self.table.hgetall(key)
    }

    #[inline]
    pub fn write_hgetall_resp(
        &mut self,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        self.table.write_hgetall_resp(key, out)
    }

    #[inline]
    pub fn hkeys(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        self.table.hkeys(key)
    }

    #[inline]
    pub fn hvals(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        self.table.hvals(key)
    }

    #[inline]
    pub fn hstrlen(&mut self, key: &[u8], field: &[u8]) -> Result<usize, &'static str> {
        self.table.hstrlen(key, field)
    }

    #[inline]
    pub fn hgetdel(
        &mut self,
        key: &[u8],
        fields: &[Bytes],
    ) -> Result<(Vec<Option<Bytes>>, Vec<Bytes>), &'static str> {
        self.table.hgetdel(key, fields)
    }

    #[inline]
    pub fn object_encoding(&mut self, key: &[u8]) -> Option<&'static str> {
        self.table.object_encoding(key)
    }

    #[inline]
    pub fn hincrby(&mut self, key: Bytes, field: Bytes, delta: i64) -> Result<i64, &'static str> {
        self.table.hincrby(key, field, delta)
    }

    #[inline]
    pub fn hincrbyfloat(
        &mut self,
        key: Bytes,
        field: Bytes,
        delta: f64,
    ) -> Result<f64, &'static str> {
        self.table.hincrbyfloat(key, field, delta)
    }

    #[inline]
    pub fn hrandfield(
        &mut self,
        key: &[u8],
        count: Option<i64>,
        with_values: bool,
    ) -> Result<Vec<Bytes>, &'static str> {
        self.table.hrandfield(key, count, with_values)
    }

    #[inline]
    pub fn hscan(
        &mut self,
        key: &[u8],
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
        no_values: bool,
    ) -> Result<(usize, Vec<Bytes>), &'static str> {
        self.table.hscan(key, cursor, pattern, count, no_values)
    }

    // LIST METHODS
    #[inline(always)]
    pub fn lpush_slice_fast(
        &mut self,
        key: &Bytes,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.table.lpush_slice_fast(key, values)
    }

    #[inline]
    pub fn lpush_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        self.table.lpush_slice(key, values)
    }

    #[inline]
    pub fn lpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.table.lpush(key, values)
    }

    #[inline]
    pub fn rpush_slice_fast(
        &mut self,
        key: &Bytes,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.table.rpush_slice_fast(key, values)
    }

    #[inline]
    pub fn rpush_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        self.table.rpush_slice(key, values)
    }

    #[inline]
    pub fn rpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.table.rpush(key, values)
    }

    #[inline]
    pub fn lpushx_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        self.table.lpushx_slice(key, values)
    }

    #[inline]
    pub fn lpushx(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.table.lpushx(key, values)
    }

    #[inline]
    pub fn rpushx_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        self.table.rpushx_slice(key, values)
    }

    #[inline]
    pub fn rpushx(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.table.rpushx(key, values)
    }

    #[inline]
    pub fn lpop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        self.table.lpop(key, count)
    }

    #[inline(always)]
    pub fn write_lpop_resp(
        &mut self,
        key: &[u8],
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        self.table.write_lpop_resp(key, count, out)
    }

    #[inline(always)]
    pub fn write_lpop_resp_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        self.table.write_lpop_resp_with_hash(key, h, count, out)
    }

    #[inline]
    pub fn rpop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        self.table.rpop(key, count)
    }

    #[inline(always)]
    pub fn write_rpop_resp(
        &mut self,
        key: &[u8],
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        self.table.write_rpop_resp(key, count, out)
    }

    #[inline(always)]
    pub fn write_rpop_resp_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        self.table.write_rpop_resp_with_hash(key, h, count, out)
    }

    #[inline]
    pub fn llen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        self.table.llen(key)
    }

    #[inline]
    pub fn lindex(&mut self, key: &[u8], index: i64) -> Result<Option<Bytes>, &'static str> {
        self.table.lindex(key, index)
    }

    #[inline]
    pub fn lrange(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<Vec<Bytes>, &'static str> {
        self.table.lrange(key, start, stop)
    }

    #[inline(always)]
    pub fn write_lrange_resp(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        self.table.write_lrange_resp(key, start, stop, out)
    }

    #[inline]
    pub fn ltrim(&mut self, key: &[u8], start: i64, stop: i64) -> Result<(), &'static str> {
        self.table.ltrim(key, start, stop)
    }

    #[inline]
    pub fn lset(&mut self, key: &[u8], index: i64, element: Bytes) -> Result<(), &'static str> {
        self.table.lset(key, index, element)
    }

    #[inline]
    pub fn lrem(&mut self, key: &[u8], count: i64, element: &[u8]) -> Result<usize, &'static str> {
        self.table.lrem(key, count, element)
    }

    #[inline]
    pub fn lpos(
        &mut self,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<usize>,
        maxlen: Option<usize>,
    ) -> Result<Vec<usize>, &'static str> {
        self.table.lpos(key, element, rank, count, maxlen)
    }

    #[inline]
    pub fn linsert(
        &mut self,
        key: Bytes,
        before: bool,
        pivot: &[u8],
        element: Bytes,
    ) -> Result<i64, &'static str> {
        self.table.linsert(key, before, pivot, element)
    }

    #[inline]
    pub fn lmove(
        &mut self,
        source: &[u8],
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
    ) -> Result<Option<Bytes>, &'static str> {
        self.table.lmove(source, destination, where_from, where_to)
    }

    #[inline]
    pub fn lmovem(
        &mut self,
        source: &[u8],
        destination: Bytes,
        where_from: crate::table::ListDirection,
        where_to: crate::table::ListDirection,
        mode: crate::resp::LmovemMode,
        count: usize,
        ordering: crate::resp::LmovemOrdering,
    ) -> Result<Option<Vec<Bytes>>, &'static str> {
        self.table.lmovem(
            source,
            destination,
            where_from,
            where_to,
            mode,
            count,
            ordering,
        )
    }

    // SET METHODS
    #[inline(always)]
    pub fn sadd_slice_fast(
        &mut self,
        key: &Bytes,
        members: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.table.sadd_slice_fast(key, members)
    }

    #[inline]
    pub fn sadd_slice(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        self.table.sadd_slice(key, members)
    }

    #[inline]
    pub fn sadd(&mut self, key: Bytes, members: Vec<Bytes>) -> Result<usize, &'static str> {
        self.table.sadd(key, members)
    }

    #[inline]
    pub fn srem(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        self.table.srem(key, members)
    }

    #[inline]
    pub fn smembers(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        self.table.smembers(key)
    }

    #[inline]
    pub fn sismember(&mut self, key: &[u8], member: &[u8]) -> Result<bool, &'static str> {
        self.table.sismember(key, member)
    }

    #[inline(always)]
    pub fn sismember_compact(
        &mut self,
        key: &[u8],
        member: &[u8],
    ) -> Result<CompactResp, &'static str> {
        self.table.sismember_compact(key, member)
    }

    #[inline(always)]
    pub fn write_sismember_resp(
        &mut self,
        key: &[u8],
        member: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        self.table.write_sismember_resp(key, member, out)
    }

    #[inline]
    pub fn scard(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        self.table.scard(key)
    }

    #[inline]
    pub fn spop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        self.table.spop(key, count)
    }

    #[inline]
    pub fn sinter(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        self.table.sinter(keys)
    }

    #[inline]
    pub fn sunion(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        self.table.sunion(keys)
    }

    #[inline]
    pub fn sdiff(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        self.table.sdiff(keys)
    }

    #[inline]
    pub fn sinterstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        self.table.sinterstore(dest, keys)
    }

    #[inline]
    pub fn sunionstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        self.table.sunionstore(dest, keys)
    }

    #[inline]
    pub fn sdiffstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        self.table.sdiffstore(dest, keys)
    }

    #[inline]
    pub fn sintercard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        self.table.sintercard(keys, limit)
    }

    #[inline]
    pub fn sunioncard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        self.table.sunioncard(keys, limit)
    }

    #[inline]
    pub fn sdiffcard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        self.table.sdiffcard(keys, limit)
    }

    #[inline]
    pub fn smismember(&mut self, key: &[u8], members: &[Bytes]) -> Result<Vec<bool>, &'static str> {
        self.table.smismember(key, members)
    }

    #[inline]
    pub fn srandmember(
        &mut self,
        key: &[u8],
        count: Option<i64>,
    ) -> Result<Vec<Bytes>, &'static str> {
        self.table.srandmember(key, count)
    }

    #[inline]
    pub fn smove(
        &mut self,
        source: &[u8],
        destination: Bytes,
        member: Bytes,
    ) -> Result<crate::table::SmoveResult, &'static str> {
        self.table.smove(source, destination, member)
    }

    #[inline]
    pub fn sscan(
        &mut self,
        key: &[u8],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Bytes>), &'static str> {
        self.table.sscan(key, cursor, pattern, count)
    }

    #[inline(always)]
    pub fn zadd_slice_fast(
        &mut self,
        key: &Bytes,
        elements: &[(f64, Bytes)],
        flags: crate::table::ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.table.zadd_slice_fast(key, elements, flags)
    }

    #[inline]
    pub fn zadd_slice(
        &mut self,
        key: &[u8],
        elements: &[(f64, Bytes)],
        flags: crate::table::ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.table.zadd_slice(key, elements, flags)
    }

    /// See `RudisTable::zadd_slice_changes`.
    #[inline]
    pub fn zadd_slice_changes(
        &mut self,
        key: &[u8],
        elements: &[(f64, Bytes)],
        flags: crate::table::ZAddFlags,
    ) -> Result<(usize, usize, Option<f64>), &'static str> {
        self.table.zadd_slice_changes(key, elements, flags)
    }

    #[inline]
    pub fn zadd(
        &mut self,
        key: Bytes,
        elements: Vec<(f64, Bytes)>,
        flags: crate::table::ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.table.zadd(key, elements, flags)
    }

    #[inline]
    pub fn zrem(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        self.table.zrem(key, members)
    }

    #[inline]
    pub fn zscore(&mut self, key: &[u8], member: &[u8]) -> Result<Option<f64>, &'static str> {
        self.table.zscore(key, member)
    }

    #[inline]
    pub fn zcard(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        self.table.zcard(key)
    }

    #[inline]
    pub fn zrank(
        &mut self,
        key: &[u8],
        member: &[u8],
        rev: bool,
        with_score: bool,
    ) -> Result<Option<(usize, Option<f64>)>, &'static str> {
        self.table.zrank(key, member, rev, with_score)
    }

    #[inline]
    pub fn zcount(
        &mut self,
        key: &[u8],
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    ) -> Result<usize, &'static str> {
        self.table.zcount(key, min, min_inc, max, max_inc)
    }

    #[inline]
    pub fn zincrby(&mut self, key: Bytes, delta: f64, member: Bytes) -> Result<f64, &'static str> {
        self.table.zincrby(key, delta, member)
    }

    #[inline]
    pub fn zrange(
        &mut self,
        key: &[u8],
        opts: &crate::table::ZRangeOpts,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zrange(key, opts)
    }

    #[inline(always)]
    pub fn write_zrange_resp(
        &mut self,
        key: &[u8],
        opts: &crate::table::ZRangeOpts,
        is_resp3: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        self.table.write_zrange_resp(key, opts, is_resp3, out)
    }

    #[inline]
    pub fn zrangestore(
        &mut self,
        dst: &[u8],
        src: &[u8],
        opts: &crate::table::ZRangeOpts,
    ) -> Result<usize, &'static str> {
        self.table.zrangestore(dst, src, opts)
    }

    #[inline]
    pub fn zpopmin(&mut self, key: &[u8], count: usize) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zpopmin(key, count)
    }

    #[inline]
    pub fn zpopmax(&mut self, key: &[u8], count: usize) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zpopmax(key, count)
    }

    #[inline]
    pub fn zunionstore(
        &mut self,
        dest: Bytes,
        keys: &[Bytes],
        weights: &[f64],
        agg: crate::table::Aggregate,
    ) -> Result<usize, &'static str> {
        self.table.zunionstore(dest, keys, weights, agg)
    }

    #[inline]
    pub fn zinterstore(
        &mut self,
        dest: Bytes,
        keys: &[Bytes],
        weights: &[f64],
        agg: crate::table::Aggregate,
    ) -> Result<usize, &'static str> {
        self.table.zinterstore(dest, keys, weights, agg)
    }

    #[inline]
    pub fn zdiffstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        self.table.zdiffstore(dest, keys)
    }

    #[inline]
    pub fn zdiff(
        &mut self,
        keys: &[Bytes],
        with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zdiff(keys, with_scores)
    }

    #[inline]
    pub fn zinter(
        &mut self,
        keys: &[Bytes],
        weights: &[f64],
        agg: crate::table::Aggregate,
        with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zinter(keys, weights, agg, with_scores)
    }

    #[inline]
    pub fn zintercard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        self.table.zintercard(keys, limit)
    }

    #[inline]
    pub fn zunion(
        &mut self,
        keys: &[Bytes],
        weights: &[f64],
        agg: crate::table::Aggregate,
        with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zunion(keys, weights, agg, with_scores)
    }

    #[inline]
    pub fn zmscore(
        &mut self,
        key: &[u8],
        members: &[Bytes],
    ) -> Result<Vec<Option<f64>>, &'static str> {
        self.table.zmscore(key, members)
    }

    #[inline]
    pub fn zrandmember(
        &mut self,
        key: &[u8],
        count: Option<i64>,
        with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        self.table.zrandmember(key, count, with_scores)
    }

    #[inline]
    pub fn zremrangebyrank(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<usize, &'static str> {
        self.table.zremrangebyrank(key, start, stop)
    }

    #[inline]
    pub fn zremrangebyscore(
        &mut self,
        key: &[u8],
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    ) -> Result<usize, &'static str> {
        self.table.zremrangebyscore(key, min, min_inc, max, max_inc)
    }

    #[inline]
    pub fn zremrangebylex(
        &mut self,
        key: &[u8],
        min: &crate::table::LexBound,
        max: &crate::table::LexBound,
    ) -> Result<usize, &'static str> {
        self.table.zremrangebylex(key, min, max)
    }

    #[inline]
    pub fn zlexcount(
        &mut self,
        key: &[u8],
        min: &crate::table::LexBound,
        max: &crate::table::LexBound,
    ) -> Result<usize, &'static str> {
        self.table.zlexcount(key, min, max)
    }

    #[inline]
    pub fn zscan(
        &mut self,
        key: &[u8],
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(usize, Vec<(Bytes, f64)>), &'static str> {
        self.table.zscan(key, cursor, pattern, count)
    }

    /// Empties the currently selected database (`self.current_db`).
    /// If `self.current_db == 0`, also clears DB-0-scoped extended stores.
    #[inline]
    pub fn flushdb(&mut self) {
        self.table.flushdb();
        self.drain_dropped_tier();
        if self.current_db == 0 {
            self.sticky_keys.clear();
            self.vector_indexes.clear();
            self.semantic_caches.clear();
            self.agent_memories.clear();
            self.llm_quotas.clear();
            self.agent_checkpoints.clear();
            self.agent_tools.clear();
            self.json_store = crate::json::JsonStore::new();
            self.probabilistic_store = crate::probabilistic::ProbabilisticStore::new();
            self.crdt_store.registers.clear();
            self.crdt_store.sets.clear();
            self.crdt_store.counters.clear();
        }
    }

    /// Empties the shard's whole dataset across ALL databases, every key
    /// family included. The CRDT clock stays, so it never runs backwards.
    #[inline]
    /// Takes every DB's table out (leaving empty ones), for a full sync to
    /// drop the old dataset without blocking the shard (see
    /// `Router::flush_for_full_sync`), then empties the rest as FLUSHALL.
    /// Returns the tables and how many keys they hold.
    pub fn take_tables_for_flush(&mut self) -> (Vec<crate::table::RudisTable>, u64) {
        let mut out = vec![std::mem::take(&mut self.table)];
        out.extend(self.tables.iter_mut().filter_map(Option::take));
        let keys = out.iter().map(|t| t.len() as u64).sum();
        for t in &mut out {
            // Values on the tier are dropped with the tier's reset below.
            t.dropped_tier.clear();
        }
        self.flushall();
        (out, keys)
    }

    pub fn flushall(&mut self) {
        self.table.flushdb();
        self.table.dropped_tier.clear();
        for t in self.tables.iter_mut().flatten() {
            t.flushdb();
            t.dropped_tier.clear();
        }
        self.tables.clear();
        if let Some(tm) = &self.tier_manager {
            tm.reset();
        }
        self.sticky_keys.clear();
        self.vector_indexes.clear();
        self.semantic_caches.clear();
        self.agent_memories.clear();
        self.llm_quotas.clear();
        self.agent_checkpoints.clear();
        self.agent_tools.clear();
        self.json_store = crate::json::JsonStore::new();
        self.probabilistic_store = crate::probabilistic::ProbabilisticStore::new();
        self.crdt_store.registers.clear();
        self.crdt_store.sets.clear();
        self.crdt_store.counters.clear();
    }

    pub fn swap_dbs(&mut self, db1: usize, db2: usize) {
        if db1 == db2 {
            return;
        }
        crate::hot_cache::invalidate_all();
        images_swap_dbs(db1, db2);
        let saved = self.current_db;
        self.select_db(0);
        let max_idx = db1.max(db2);
        if self.tables.len() <= max_idx {
            self.tables.resize_with(max_idx + 1, || None);
        }
        if db1 == 0 {
            let mut t2 = self.tables[db2].take().unwrap_or_default();
            std::mem::swap(&mut self.table, &mut t2);
            self.tables[db2] = Some(t2);
        } else if db2 == 0 {
            let mut t1 = self.tables[db1].take().unwrap_or_default();
            std::mem::swap(&mut self.table, &mut t1);
            self.tables[db1] = Some(t1);
        } else {
            self.tables.swap(db1, db2);
        }
        self.select_db(saved);
        if crate::block::has_blocked_waiters(self.port) {
            let hub_arc = crate::block::get_block_hub_for_port(self.port);
            let mut hub = hub_arc.lock();
            hub.notify_db_keys(self, db1);
            hub.notify_db_keys(self, db2);
        }
    }

    pub fn move_key(&mut self, src_db: usize, dst_db: usize, key: &[u8]) -> bool {
        if src_db == dst_db {
            return false;
        }
        let saved = self.current_db;
        self.select_db(src_db);
        if !self.table.exists(key) {
            self.select_db(saved);
            return false;
        }
        self.select_db(dst_db);
        if self.table.exists(key) {
            self.select_db(saved);
            return false;
        }
        self.select_db(src_db);
        let Some((entry, hfe)) = self.table.take_key_entry(key) else {
            self.select_db(saved);
            return false;
        };
        let key_bytes = entry.key.to_bytes();
        self.select_db(dst_db);
        self.table.insert_entry(entry);
        if let Some(fmap) = hfe
            && !fmap.is_empty()
        {
            self.table.hash_field_expires.insert(key_bytes, fmap);
        }
        self.select_db(saved);
        if crate::block::has_blocked_waiters(self.port) {
            let hub_arc = crate::block::get_block_hub_for_port(self.port);
            let mut hub = hub_arc.lock();
            hub.notify_db_keys(self, dst_db);
        }
        true
    }

    pub fn copy_to_db(
        &mut self,
        src_db: usize,
        dst_db: usize,
        src: &[u8],
        dst: Bytes,
        replace: bool,
    ) -> Result<bool, &'static str> {
        if src_db == dst_db {
            let saved = self.current_db;
            self.select_db(src_db);
            let res = self.copy(src, dst, replace);
            self.select_db(saved);
            return res;
        }
        let saved = self.current_db;
        self.select_db(src_db);
        if !self.table.exists(src) {
            self.select_db(saved);
            return Ok(false);
        }
        let hydrated = self
            .table
            .is_tiered(src)
            .and_then(|ptr| self.hydrate_tiered(ptr));
        let Some(entry) = self.table.peek_entry(src) else {
            self.select_db(saved);
            return Ok(false);
        };
        let val = match &entry.val {
            crate::table::RudisValue::Tiered(_) => match hydrated {
                Some(v) => v,
                None => {
                    self.select_db(saved);
                    return Ok(false);
                }
            },
            crate::table::RudisValue::Cooled(cv) => cv.val.clone(),
            other => other.clone(),
        };
        let expire_at = entry.expire_at();
        let hfe = self.table.hash_field_expires.get(src).cloned();

        self.select_db(dst_db);
        if !replace && self.table.exists(&dst) {
            self.select_db(saved);
            return Ok(false);
        }
        let overwritten = (replace && self.tier_manager.is_some())
            .then(|| {
                self.table
                    .is_tiered(&dst)
                    .map(|p| (p, false))
                    .or_else(|| self.table.is_cooled(&dst).map(|p| (p, true)))
            })
            .flatten();
        let new_entry = crate::table::RudisEntry::new(
            crate::compact::CompactKey::new(&dst),
            val,
            crate::table::Expiry::from(expire_at),
        );
        self.table.insert_entry(new_entry);
        if let Some(fmap) = hfe {
            self.table.hash_field_expires.insert(dst, fmap);
        }
        if let Some((ptr, is_cooled)) = overwritten
            && let Some(tm) = &self.tier_manager
        {
            tm.on_key_overwritten(ptr, is_cooled);
        }
        self.drain_dropped_tier();
        self.select_db(saved);
        if crate::block::has_blocked_waiters(self.port) {
            let hub_arc = crate::block::get_block_hub_for_port(self.port);
            let mut hub = hub_arc.lock();
            hub.notify_db_keys(self, dst_db);
        }
        Ok(true)
    }

    /// Per-DB `(db_idx, keys, expires, ttl_sum_ms)` for `INFO keyspace`.
    /// This shard's `CLUSTER SLOT-STATS` values as text for another shard
    /// to sum: `slot,keys,mem` for each slot with any, `;`
    /// apart. Keys are db 0's (the only one in cluster mode); memory is
    /// summed over them only when memory tracking is on.
    pub fn slot_stats_part(&mut self) -> String {
        let flags = crate::slot_stats::flags();
        let mut mem = std::collections::HashMap::<u16, u64>::new();
        if flags & crate::slot_stats::MEM != 0
            && let Some(t) = self.table_for_db(0)
        {
            for e in t.entries() {
                let slot = crate::router::key_slot(e.key.as_slice());
                *mem.entry(slot).or_insert(0) +=
                    (e.key.as_slice().len() + e.val.approx_bytes()) as u64;
            }
        }
        let mut s = String::new();
        let table = self.table_for_db_mut(0);
        for slot in 0..crate::router::NUM_SLOTS as u16 {
            let keys = table.slot_key_count(slot) as u64;
            let m = mem.get(&slot).copied().unwrap_or(0);
            if keys | m != 0 {
                s.push_str(&format!("{slot},{keys},{m};"));
            }
        }
        s
    }

    /// This shard's `INFO keysizes` histograms, by db.
    pub fn keysizes_by_db(&self) -> KeysizesByDb {
        let mut out = KeysizesByDb::new();
        for db_idx in 0..self.max_db_len() {
            if let Some(table) = self.table_for_db(db_idx) {
                let hist = table.keysizes_histogram();
                if hist.iter().any(|h| !h.is_empty()) {
                    out.insert(db_idx, hist);
                }
            }
        }
        out
    }

    /// [`Self::keysizes_by_db`] as text for another shard to merge (see
    /// [`merge_keysizes_part`]): `db,type,bucket,count` items, `;` apart.
    pub fn keysizes_part(&self) -> String {
        let mut s = String::new();
        for (db, hist) in self.keysizes_by_db() {
            for (ty, buckets) in hist.iter().enumerate() {
                for (bucket, n) in buckets {
                    s.push_str(&format!("{db},{ty},{bucket},{n};"));
                }
            }
        }
        s
    }

    /// Per DB with keys: `(db, keys, keys with a TTL, keys with hash
    /// fields that expire)`.
    pub fn keyspace_stats_by_db(&self) -> Vec<(usize, usize, usize, u64)> {
        let max_db = self.max_db_len();
        let mut out = Vec::new();
        for db_idx in 0..max_db {
            let Some(table) = self.table_for_db(db_idx) else {
                continue;
            };
            let mut keys = table.len();
            if db_idx == 0 {
                keys += self.json_store.len()
                    + self.probabilistic_store.bloom_filters.len()
                    + self.probabilistic_store.cuckoo_filters.len()
                    + self.probabilistic_store.cms_sketches.len()
                    + self.probabilistic_store.topk_trackers.len()
                    + self.vector_indexes.len();
            }
            if keys == 0 {
                continue;
            }
            let expires = table.num_expires;
            // Keys with hash fields that expire (INFO's `subexpiry`).
            let subexpiry = table.hash_field_expires.len() as u64;
            out.push((db_idx, keys, expires, subexpiry));
        }
        out
    }

    /// Replaces this shard's dataset with its part of a master's full-sync
    /// RDB. Like Redis, the old dataset goes first, and a load that fails
    /// part-way leaves the shard empty rather than half loaded.
    ///
    /// With `aof` (its directory and the live writer), the shard's AOF is
    /// then rewritten from what is in memory, loaded or emptied, before
    /// anything else runs on the shard: otherwise a restart would replay
    /// the pre-sync AOF instead of the master's dataset.
    pub fn load_full_sync_rdb(
        &mut self,
        data: &[u8],
        shard_id: usize,
        num_shards: usize,
        aof: Option<(
            &std::path::Path,
            &std::rc::Rc<std::cell::RefCell<crate::aof::AofWriter>>,
        )>,
        crc_verified: bool,
    ) -> Result<u64, String> {
        poison_aof_image("a full resync replaced the dataset during the rewrite");
        self.select_db(0);
        self.flushall();
        // The file's index definitions replace ours (a FLUSHALL keeps them).
        self.search_indices.clear();
        let loaded =
            crate::table::load_rdb_bytes_with_crc(data, self, shard_id, num_shards, !crc_verified)
                .map(|n| n as u64)
                .map_err(|e| {
                    self.select_db(0);
                    self.flushall();
                    e.to_string()
                });
        self.select_db(0);
        if let Some((dir, writer)) = aof {
            crate::aof::rewrite_and_swap_shard_aof(self, dir, shard_id, Some(writer))
                .map_err(|e| format!("rewriting the AOF after the load: {e}"))?;
        }
        loaded
    }

    /// A fresh, empty dataset for this shard: an asynchronous full-sync
    /// load ([`crate::redis_rdb::load_file_async`]) fills it while clients
    /// keep being served from this one, then [`Self::adopt_loaded_dataset`]
    /// swaps it in.
    pub fn new_load_target(&self, shard_id: usize) -> ShardDb {
        let mut db = ShardDb::new(self.port);
        db.shard_id = shard_id;
        db
    }

    /// Replaces this shard's dataset with `loaded` (filled by an
    /// asynchronous full-sync load) and, with `aof`, rewrites the shard's
    /// AOF from it, as [`Self::load_full_sync_rdb`] does after its load.
    /// What is not data (the AOF, tiering, the writable replica's own keys)
    /// stays.
    pub fn adopt_loaded_dataset(
        &mut self,
        mut loaded: ShardDb,
        shard_id: usize,
        aof: Option<(
            &std::path::Path,
            &std::rc::Rc<std::cell::RefCell<crate::aof::AofWriter>>,
        )>,
    ) -> Result<(), String> {
        poison_aof_image("a full resync replaced the dataset during the rewrite");
        self.select_db(0);
        self.flushall();
        loaded.select_db(0);
        self.table = std::mem::take(&mut loaded.table);
        self.tables = std::mem::take(&mut loaded.tables);
        self.vector_indexes = std::mem::take(&mut loaded.vector_indexes);
        self.semantic_caches = std::mem::take(&mut loaded.semantic_caches);
        self.agent_memories = std::mem::take(&mut loaded.agent_memories);
        self.llm_quotas = std::mem::take(&mut loaded.llm_quotas);
        self.agent_checkpoints = std::mem::take(&mut loaded.agent_checkpoints);
        self.agent_tools = std::mem::take(&mut loaded.agent_tools);
        self.json_store = std::mem::replace(&mut loaded.json_store, crate::json::JsonStore::new());
        self.probabilistic_store = std::mem::replace(
            &mut loaded.probabilistic_store,
            crate::probabilistic::ProbabilisticStore::new(),
        );
        self.crdt_store.registers = std::mem::take(&mut loaded.crdt_store.registers);
        self.crdt_store.sets = std::mem::take(&mut loaded.crdt_store.sets);
        self.crdt_store.counters = std::mem::take(&mut loaded.crdt_store.counters);
        self.sticky_keys = std::mem::take(&mut loaded.sticky_keys);
        self.search_indices = std::mem::take(&mut loaded.search_indices);
        if let Some((dir, writer)) = aof {
            crate::aof::rewrite_and_swap_shard_aof(self, dir, shard_id, Some(writer))
                .map_err(|e| format!("rewriting the AOF after the load: {e}"))?;
        }
        Ok(())
    }

    #[inline]
    pub fn dbsize(&mut self) -> usize {
        self.table.dbsize()
    }

    /// The key count DBSIZE reports (see `RudisTable::visible_dbsize`).
    #[inline]
    pub fn visible_dbsize(&mut self) -> usize {
        self.table.visible_dbsize()
    }

    #[inline]
    pub fn type_of(&mut self, key: &[u8]) -> &'static str {
        let t = self.table.type_of(key);
        if t == "none"
            && !self.vector_indexes.is_empty()
            && let Ok(s) = std::str::from_utf8(key)
            && self
                .vector_indexes
                .get(s)
                .is_some_and(|idx| !idx.is_empty())
        {
            return "vectorset";
        }
        t
    }

    #[inline]
    pub fn touch(&mut self, keys: &[Bytes]) -> usize {
        self.table.touch(keys)
    }

    #[inline]
    pub fn idletime(&mut self, key: &[u8]) -> Option<u64> {
        self.table.idletime(key)
    }

    #[inline]
    pub fn lfu_freq(&mut self, key: &[u8]) -> Option<u8> {
        self.table.lfu_freq(key)
    }

    #[inline]
    pub fn lru_and_idletime(&mut self, key: &[u8]) -> Option<(u32, u64)> {
        self.table.lru_and_idletime(key)
    }

    #[inline]
    pub fn rename(&mut self, src: &[u8], dst: Bytes, nx: bool) -> Result<bool, &'static str> {
        let overwritten = (src != dst.as_ref() && self.tier_manager.is_some())
            .then(|| {
                self.table
                    .is_tiered(&dst)
                    .map(|p| (p, false))
                    .or_else(|| self.table.is_cooled(&dst).map(|p| (p, true)))
            })
            .flatten();
        let res = self.table.rename(src, dst, nx);
        if matches!(res, Ok(true))
            && let Some((ptr, is_cooled)) = overwritten
            && let Some(tm) = &self.tier_manager
        {
            tm.on_key_overwritten(ptr, is_cooled);
        }
        res
    }

    #[inline]
    pub fn copy(&mut self, src: &[u8], dst: Bytes, replace: bool) -> Result<bool, &'static str> {
        let hydrated = self
            .table
            .is_tiered(src)
            .and_then(|ptr| self.hydrate_tiered(ptr));
        let overwritten = (src != dst.as_ref() && replace && self.tier_manager.is_some())
            .then(|| {
                self.table
                    .is_tiered(&dst)
                    .map(|p| (p, false))
                    .or_else(|| self.table.is_cooled(&dst).map(|p| (p, true)))
            })
            .flatten();
        let res = self.table.copy_with_hydrated(src, dst, replace, hydrated);
        if matches!(res, Ok(true))
            && let Some((ptr, is_cooled)) = overwritten
            && let Some(tm) = &self.tier_manager
        {
            tm.on_key_overwritten(ptr, is_cooled);
        }
        res
    }

    #[inline]
    pub fn next_rand(&mut self) -> usize {
        self.table.next_rand()
    }

    #[inline]
    pub fn setnx(&mut self, key: Bytes, value: Bytes) -> bool {
        self.table.setnx(key, value)
    }

    #[inline]
    pub fn getset(&mut self, key: Bytes, value: Bytes) -> Result<Option<Bytes>, &'static str> {
        self.table.getset(key, value)
    }

    #[inline]
    pub fn getdel(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        self.table.getdel(key)
    }

    #[inline]
    pub fn append(&mut self, key: Bytes, val_to_append: &[u8]) -> Result<usize, &'static str> {
        self.table.append(key, val_to_append)
    }

    #[inline]
    pub fn strlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        self.table.strlen(key)
    }

    #[inline]
    pub fn incrbyfloat(&mut self, key: Bytes, delta: f64) -> Result<f64, &'static str> {
        self.table.incrbyfloat(key, delta)
    }

    #[inline]
    pub fn increx(
        &mut self,
        key: Bytes,
        increment: crate::resp::IncrexIncrement,
        lbound: Option<crate::resp::IncrexBound>,
        ubound: Option<crate::resp::IncrexBound>,
        saturate: bool,
        expire: Option<crate::resp::IncrexExpire>,
        enx: bool,
    ) -> Result<crate::table::IncrexOutput, &'static str> {
        self.table
            .increx(key, increment, lbound, ubound, saturate, expire, enx)
    }

    #[inline]
    pub fn setrange(
        &mut self,
        key: Bytes,
        offset: usize,
        value: &[u8],
    ) -> Result<usize, &'static str> {
        self.table.setrange(key, offset, value)
    }

    #[inline]
    pub fn getrange(&mut self, key: &[u8], start: i64, end: i64) -> Result<Bytes, &'static str> {
        self.table.getrange(key, start, end)
    }

    #[inline]
    pub fn count_keys_in_slot(&mut self, slot: u16) -> usize {
        self.table.count_keys_in_slot(slot)
    }

    #[inline]
    pub fn get_keys_in_slot(&mut self, slot: u16, count: usize) -> Vec<Bytes> {
        self.table.get_keys_in_slot(slot, count)
    }

    /// Extracts and deletes all keys belonging to `slot` across all DBs on this shard
    /// as `(db_id, key, rdb_dump_payload, pttl_ms)` tuples for intra-node slot rebalancing.
    pub fn drain_slot_keys(&mut self, slot: u16) -> Vec<(usize, Bytes, Vec<u8>, u64)> {
        let prev_db = self.current_db;
        let db_count = self.tables.len().max(1);
        let mut out = Vec::new();
        for db_id in 0..db_count {
            self.select_db(db_id);
            let keys = self.table.get_keys_in_slot(slot, usize::MAX);
            for k in keys {
                let pttl = self.ttl(&k, true);
                if pttl == -2 {
                    continue;
                }
                let ttl_ms = if pttl > 0 {
                    pttl as u64
                } else if pttl == 0 {
                    1
                } else {
                    0
                };
                if let Some(payload) = self.dump(&k) {
                    let _ = self.del(&k);
                    out.push((db_id, k, payload, ttl_ms));
                }
            }
        }
        self.select_db(prev_db);
        out
    }

    /// Restores `(db_id, key, rdb_dump_payload, pttl_ms)` entries moved from another shard
    /// during an intra-node slot rebalance or hot-slot sub-sharding cutover.
    pub fn import_slot_keys(&mut self, entries: Vec<(usize, Bytes, Vec<u8>, u64)>) {
        let prev_db = self.current_db;
        for (db_id, key, payload, ttl_ms) in entries {
            self.select_db(db_id);
            let _ = self.restore(key, ttl_ms, &payload, true, false);
        }
        self.select_db(prev_db);
    }

    /// Deletes up to `count` keys of `slot` without logging them (a slot
    /// trim logs one `TRIMSLOTS` instead, see `asm::run_trim_shard`);
    /// returns how many.
    pub fn trim_keys_in_slot(&mut self, slot: u16, count: usize) -> usize {
        let keys = self.table.slot_keys(slot, count);
        self.trim_keys(keys)
    }

    /// Deletes every key of the slots in `slots` (a 16384-bit set), in
    /// passes over the table, without logging them; returns how many. For
    /// a `TRIMSLOTS` replayed from the AOF, which must be done before the
    /// next command. (Asking for each slot's keys in turn scanned the
    /// whole table once per slot: minutes for a few thousand slots of a
    /// million keys.)
    pub fn trim_slot_set(&mut self, slots: &[u64; 256]) -> usize {
        let mut total = 0;
        for _pass in 0..4 {
            let mut cursor = (0, 0);
            loop {
                let (keys, done) = self
                    .table
                    .keys_in_slot_set_step(slots, &mut cursor, 1 << 16);
                total += self.trim_keys(keys);
                if done {
                    break;
                }
            }
            if self.slot_set_key_count(slots) == 0 {
                break;
            }
        }
        total
    }

    /// Keys left in the slots of `slots` (a 16384-bit set).
    pub fn slot_set_key_count(&mut self, slots: &[u64; 256]) -> u64 {
        (0..crate::router::NUM_SLOTS as u16)
            .filter(|&s| slots[s as usize >> 6] >> (s & 63) & 1 == 1)
            .map(|s| self.table.slot_key_count(s) as u64)
            .sum()
    }

    /// Deletes `keys` for a slot trim, without logging them; returns how
    /// many existed.
    pub fn trim_keys(&mut self, keys: Vec<Bytes>) -> usize {
        let mut n = 0;
        for key in keys {
            // No pre-image for a snapshot in progress: it leaves out keys
            // of slots being trimmed anyway.
            if !self.del(&key) {
                continue;
            }
            n += 1;
            self.delete_document_local(&String::from_utf8_lossy(&key));
            if crate::connection::HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                crate::connection::touch_watched_key_any_port(&key);
            }
            if crate::connection::HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                crate::connection::notify_key_invalidation_any_port(&key, 0);
            }
            crate::connection::notify_stream_or_defer(self, &key);
        }
        n
    }

    /// Expires the keys clients wrote on this writable replica whose TTL
    /// passed, and forgets those deleted or left without a TTL. Returns
    /// how many expired.
    pub fn expire_replica_local_keys(&mut self) -> usize {
        if self.replica_local_keys.is_empty() {
            return 0;
        }
        let saved_db = self.current_db;
        let prev_tl = crate::connection::CURRENT_DB.get();
        let keys: Vec<(usize, Bytes)> = self.replica_local_keys.iter().cloned().collect();
        let mut expired = 0;
        for (db, key) in keys {
            self.select_db(db);
            crate::connection::CURRENT_DB.set(db);
            let keep = match self.table.key_has_expire(&key) {
                Some(true) => {
                    if self.table.is_key_expired(&key) {
                        expired += 1;
                        // Still there if expired keys are only hidden
                        // (the replica turned read-only meanwhile).
                        self.table.key_has_expire(&key) == Some(true)
                    } else {
                        true
                    }
                }
                Some(false) | None => false,
            };
            if !keep {
                self.replica_local_keys.remove(&(db, key));
            }
        }
        self.select_db(saved_db);
        crate::connection::CURRENT_DB.set(prev_tl);
        self.drain_dropped_tier();
        expired
    }

    #[inline]
    pub fn active_expire_cycle(&mut self) -> usize {
        let prev_tl = crate::connection::CURRENT_DB.get();
        let saved_db = self.current_db;
        crate::connection::CURRENT_DB.set(saved_db);
        let mut n = self.table.active_expire_cycle();
        self.drain_dropped_tier();
        if !self.tables.is_empty() {
            let max_db = self.max_db_len();
            for db_idx in 0..max_db {
                if db_idx == saved_db {
                    continue;
                }
                let has_exp = self
                    .table_for_db(db_idx)
                    .is_some_and(|t| t.num_expires > 0 || !t.hash_field_expires.is_empty());
                if has_exp {
                    self.select_db(db_idx);
                    crate::connection::CURRENT_DB.set(db_idx);
                    n += self.table.active_expire_cycle();
                    self.drain_dropped_tier();
                }
            }
            self.select_db(saved_db);
        }
        crate::connection::CURRENT_DB.set(prev_tl);
        n
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    #[inline]
    pub fn keys(&mut self, pattern: &[u8]) -> Vec<Bytes> {
        self.table.keys(pattern)
    }

    #[inline]
    pub fn scan(
        &mut self,
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
        key_type: Option<&[u8]>,
    ) -> (usize, Vec<Bytes>) {
        self.table.scan(cursor, pattern, count, key_type)
    }

    #[inline]
    pub fn random_key(&mut self) -> Option<Bytes> {
        self.table.random_key()
    }

    #[inline]
    pub fn expiretime(&mut self, key: &[u8], in_millis: bool) -> i64 {
        self.table.expiretime(key, in_millis)
    }

    #[inline]
    pub fn setbit(
        &mut self,
        key: Bytes,
        offset: usize,
        value: u8,
    ) -> Result<(u8, bool), &'static str> {
        self.table.setbit(key, offset, value)
    }

    #[inline]
    pub fn getbit(&mut self, key: &[u8], offset: usize) -> Result<u8, &'static str> {
        self.table.getbit(key, offset)
    }

    #[inline]
    pub fn bitcount(
        &mut self,
        key: &[u8],
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    ) -> Result<usize, &'static str> {
        self.table.bitcount(key, start, end, is_bit)
    }

    #[inline]
    pub fn bitpos(
        &mut self,
        key: &[u8],
        bit: u8,
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    ) -> Result<i64, &'static str> {
        self.table.bitpos(key, bit, start, end, is_bit)
    }

    #[inline]
    pub fn bitfield(
        &mut self,
        key: Bytes,
        ops: &[crate::resp::BitfieldSubOp],
    ) -> Result<(Vec<Option<i64>>, usize), &'static str> {
        self.table.bitfield(key, ops)
    }

    #[inline]
    pub fn bitop(
        &mut self,
        op: &str,
        destkey: Bytes,
        srckeys: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.table.bitop(op, destkey, srckeys)
    }

    #[inline]
    pub fn pfadd(&mut self, key: Bytes, elements: &[Bytes]) -> Result<bool, &'static str> {
        self.table.pfadd(key, elements)
    }

    #[inline]
    pub fn pfcount(&mut self, keys: &[Bytes]) -> Result<u64, &'static str> {
        self.table.pfcount(keys)
    }

    #[inline]
    pub fn pfmerge(&mut self, destkey: Bytes, srckeys: &[Bytes]) -> Result<(), &'static str> {
        self.table.pfmerge(destkey, srckeys)
    }

    #[inline]
    pub fn pfdebug_getreg(&mut self, key: &Bytes) -> Result<[u8; 16384], &'static str> {
        self.table.pfdebug_getreg(key)
    }

    #[inline]
    pub fn pfdebug_encoding(&mut self, key: &Bytes) -> Result<&'static str, &'static str> {
        self.table.pfdebug_encoding(key)
    }

    #[inline]
    pub fn pfdebug_todense(&mut self, key: &Bytes) -> Result<bool, &'static str> {
        self.table.pfdebug_todense(key)
    }

    #[inline]
    pub fn dump(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        // A key still on the tier (it is only loaded back when memory
        // allows) is dumped from its record, decoded without promoting it.
        if let Some(ptr) = self.table.is_tiered(key) {
            let val = self.hydrate_tiered(ptr)?;
            return self.table.dump_entry_value(key, &val);
        }
        self.table.dump(key)
    }

    #[inline]
    pub fn restore(
        &mut self,
        key: Bytes,
        ttl_ms: u64,
        serialized: &[u8],
        replace: bool,
        absttl: bool,
    ) -> Result<crate::table::RestoreOutcome, &'static str> {
        self.table.restore(key, ttl_ms, serialized, replace, absttl)
    }

    #[inline]
    pub fn xadd(
        &mut self,
        key: Bytes,
        add_id: crate::table::StreamAddId,
        fields: Vec<(Bytes, Bytes)>,
        nomkstream: bool,
        maxlen: Option<usize>,
        minid: Option<crate::table::StreamId>,
        approx: bool,
        trim_strategy: crate::table::StreamTrimStrategy,
        idmp: Option<crate::table::StreamIdmpOption>,
        limit: Option<usize>,
    ) -> Result<crate::table::StreamAddResult, &'static str> {
        self.table.xadd(
            key,
            add_id,
            fields,
            nomkstream,
            maxlen,
            minid,
            approx,
            trim_strategy,
            idmp,
            limit,
        )
    }

    #[inline]
    pub fn xlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        if let Some(len) = crate::kafka::log::raw_log_len_on_shard(self.port, key) {
            return Ok(len);
        }
        self.table.xlen(key)
    }

    #[inline]
    pub fn xrange(
        &mut self,
        key: &[u8],
        start: &str,
        end: &str,
        count: Option<usize>,
    ) -> Result<Vec<(crate::table::StreamId, Vec<(Bytes, Bytes)>)>, &'static str> {
        if let Some(entries) = crate::kafka::log::raw_log_xrange_on_shard(
            self.port,
            self.shard_id,
            key,
            start,
            end,
            count,
            self.tier_manager.as_ref(),
        ) {
            return Ok(entries);
        }
        let has_sealed =
            matches!(self.table.get_stream(key), Ok(Some(s)) if !s.sealed_chunks.is_empty());
        if !has_sealed {
            return self.table.xrange(key, start, end, count);
        }
        let tm = self.tier_manager.clone();
        let mut combined = Vec::new();
        if let Some(ref tm) = tm
            && let Ok(Some(stream)) = self.table.get_stream(key)
        {
            let chunks = stream.sealed_chunks.clone();
            for chunk in &chunks {
                if let Ok((_, payload)) = tm.read_ptr_sync(chunk.ptr)
                    && let Ok(entries) = crate::table::decode_stream_chunk(&payload)
                {
                    for (id, fields) in entries {
                        if start != "-"
                            && let Ok(sid) = crate::table::StreamId::parse_exact(start)
                            && id < sid
                        {
                            continue;
                        }
                        if end != "+"
                            && let Ok(eid) = crate::table::StreamId::parse_exact(end)
                            && id > eid
                        {
                            continue;
                        }
                        combined.push((id, fields));
                        if let Some(lim) = count
                            && combined.len() >= lim
                        {
                            return Ok(combined);
                        }
                    }
                }
            }
        }
        let remaining = count.map(|c| c.saturating_sub(combined.len()));
        if remaining != Some(0) {
            let mem = self.table.xrange(key, start, end, remaining)?;
            combined.extend(mem);
        }
        Ok(combined)
    }

    #[inline]
    pub fn xrevrange(
        &mut self,
        key: &[u8],
        end: &str,
        start: &str,
        count: Option<usize>,
    ) -> Result<Vec<(crate::table::StreamId, Vec<(Bytes, Bytes)>)>, &'static str> {
        self.table.xrevrange(key, end, start, count)
    }

    #[inline]
    pub fn xread(
        &mut self,
        keys: &[Bytes],
        ids: &[String],
        count: Option<usize>,
        maxcount: Option<usize>,
        maxsize: Option<usize>,
    ) -> Result<Vec<(Bytes, Vec<(crate::table::StreamId, Vec<(Bytes, Bytes)>)>)>, &'static str>
    {
        self.table.xread(keys, ids, count, maxcount, maxsize)
    }

    #[inline]
    pub fn xdel(
        &mut self,
        key: &[u8],
        ids: &[crate::table::StreamId],
    ) -> Result<usize, &'static str> {
        self.table.xdel(key, ids)
    }

    #[inline]
    pub fn xtrim(
        &mut self,
        key: &[u8],
        maxlen: Option<usize>,
        minid: Option<crate::table::StreamId>,
        approx: bool,
        trim_strategy: crate::table::StreamTrimStrategy,
        limit: Option<usize>,
    ) -> Result<usize, &'static str> {
        self.table
            .xtrim(key, maxlen, minid, approx, trim_strategy, limit)
    }

    #[inline]
    pub fn xcfgset(
        &mut self,
        key: &[u8],
        duration: Option<u64>,
        maxsize: Option<usize>,
    ) -> Result<(), &'static str> {
        self.table.xcfgset(key, duration, maxsize)
    }

    #[inline]
    pub fn xsetid(
        &mut self,
        key: &[u8],
        last_id: crate::table::StreamId,
        entries_added: Option<u64>,
        max_deleted_id: Option<crate::table::StreamId>,
    ) -> Result<(), &'static str> {
        self.table
            .xsetid(key, last_id, entries_added, max_deleted_id)
    }

    #[inline]
    pub fn xdelex(
        &mut self,
        key: &[u8],
        strategy: crate::table::StreamTrimStrategy,
        ids: &[crate::table::StreamId],
    ) -> (Vec<i64>, usize) {
        self.table.xdelex(key, strategy, ids)
    }

    #[inline]
    pub fn xackdel(
        &mut self,
        key: &[u8],
        group: &[u8],
        strategy: crate::table::StreamTrimStrategy,
        ids: &[crate::table::StreamId],
    ) -> (Vec<i64>, usize) {
        self.table.xackdel(key, group, strategy, ids)
    }

    #[inline]
    pub fn xidmprecord(
        &mut self,
        key: &[u8],
        pid: Bytes,
        iid: Bytes,
        id_raw: &[u8],
    ) -> Result<(), &'static str> {
        self.table.xidmprecord(key, pid, iid, id_raw)
    }

    #[inline]
    pub fn xinfo_stream(&mut self, key: &[u8]) -> Result<crate::table::StreamInfo, &'static str> {
        self.table.xinfo_stream(key)
    }

    #[inline]
    pub fn xinfo_stream_full(
        &mut self,
        key: &[u8],
        count: Option<usize>,
    ) -> Result<crate::table::StreamFullInfo, &'static str> {
        self.table.xinfo_stream_full(key, count)
    }

    #[inline]
    pub fn xinfo_groups(
        &mut self,
        key: &[u8],
    ) -> Result<Vec<crate::table::StreamGroupInfo>, &'static str> {
        self.table.xinfo_groups(key)
    }

    #[inline]
    pub fn xinfo_consumers(
        &mut self,
        key: &[u8],
        group: &[u8],
    ) -> Result<Vec<crate::table::StreamConsumerInfo>, &'static str> {
        self.table.xinfo_consumers(key, group)
    }

    /// Serializes this shard's keyspace into `buf`. Fails, with `buf` holding
    /// a partial chunk the caller must discard, if a tiered value can't be
    /// read back from disk.
    #[inline]
    pub fn save_rdb_chunk(&mut self, buf: &mut Vec<u8>) -> Result<(), TieredReadError> {
        let clock = RdbClock::now(self.port);
        if let Some(t0) = self.table_for_db(0) {
            for entry in t0.entries() {
                self.save_rdb_entry(entry, &clock, buf)?;
            }
        }
        self.save_extended_rdb_chunk(buf);
        self.save_other_dbs_rdb_chunk(&clock, buf)
    }

    fn save_other_dbs_rdb_chunk(
        &self,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
    ) -> Result<(), TieredReadError> {
        let max_db = self.max_db_len();
        let mut switched_db = false;
        for db_idx in 1..max_db {
            let Some(table) = self.table_for_db(db_idx) else {
                continue;
            };
            if table.is_empty() && table.hash_field_expires.is_empty() {
                continue;
            }
            crate::redis_rdb::write_selectdb(buf, db_idx);
            switched_db = true;
            for entry in table.entries() {
                self.save_rdb_entry(entry, clock, buf)?;
            }
            if !table.hash_field_expires.is_empty() {
                let mut records = Vec::new();
                Self::write_hash_field_expires_legacy(
                    &table.hash_field_expires,
                    clock,
                    &mut records,
                );
                crate::redis_rdb::write_ext_aux(buf, &records);
            }
        }
        if switched_db {
            crate::redis_rdb::write_selectdb(buf, 0);
        }
        Ok(())
    }

    fn write_hash_field_expires_legacy(
        hfe: &hashbrown::HashMap<Bytes, hashbrown::HashMap<Bytes, std::time::Instant>>,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
    ) {
        for (key, fmap) in hfe {
            // Passed deadlines too: the field itself is saved until it is
            // purged, and without its deadline it came back for good.
            let active: Vec<(&Bytes, u64)> = fmap
                .iter()
                .map(|(f, &exp)| {
                    (
                        f,
                        crate::table::instant_to_unix_ms(exp, clock.now, clock.unix),
                    )
                })
                .collect();
            if !active.is_empty() {
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.push(14u8);
                buf.extend_from_slice(&(active.len() as u32).to_le_bytes());
                for (field, exp_unix_ms) in active {
                    buf.extend_from_slice(&(field.len() as u32).to_le_bytes());
                    buf.extend_from_slice(field);
                    buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                }
            }
        }
    }

    fn save_rdb_entry(
        &self,
        entry: &crate::table::RudisEntry,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
    ) -> Result<(), TieredReadError> {
        Self::save_rdb_entry_with(entry, clock, buf, |ptr| self.hydrate_tiered(ptr))
    }

    /// [`Self::save_rdb_entry`] reading tiered values with `hydrate`.
    fn save_rdb_entry_with(
        entry: &crate::table::RudisEntry,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
        hydrate: impl FnOnce(crate::table::TieredPointer) -> Option<crate::table::RudisValue>,
    ) -> Result<(), TieredReadError> {
        if let Some(exp) = entry.expire_at()
            && exp <= clock.now
            && !clock.keep_expired
        {
            return Ok(());
        }
        // A tiered record holds the value in `serialize_val_payload` form
        // (see `RudisTable::get_value_for_spill`); it is decoded so it can
        // be written in the Redis encoding. A failed read fails the whole
        // snapshot: like Redis, a save that cannot write every key must not
        // produce (and rename into place) a file missing that key.
        let hydrated = match &entry.val {
            crate::table::RudisValue::Tiered(ptr) => match hydrate(**ptr) {
                Some(val) => Some(val),
                None => {
                    let err = TieredReadError {
                        key: bytes::Bytes::copy_from_slice(&entry.key),
                    };
                    tracing::error!("RDB save failed: {}", err);
                    return Err(err);
                }
            },
            _ => None,
        };
        Self::write_rdb_value(entry, hydrated.as_ref().unwrap_or(&entry.val), clock, buf);
        Ok(())
    }

    fn write_rdb_value(
        entry: &crate::table::RudisEntry,
        val: &crate::table::RudisValue,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
    ) {
        let expire_unix_ms = entry
            .expire_at()
            .map(|exp| crate::table::instant_to_unix_ms(exp, clock.now, clock.unix));
        crate::redis_rdb::write_record(buf, &entry.key, val, expire_unix_ms);
        let val = match val {
            crate::table::RudisValue::Cooled(cv) => &cv.val,
            v => v,
        };
        if let crate::table::RudisValue::Stream(s) = val
            && crate::redis_rdb::stream_has_extras(s)
        {
            let mut ext = Vec::new();
            crate::redis_rdb::encode_stream_extras(&entry.key, s, &mut ext);
            crate::redis_rdb::write_ext_aux(buf, &ext);
        }
    }

    /// Reads a tiered record's value payload, already in
    /// `serialize_val_payload` form. The record's CRC and header type are
    /// checked by the tier manager; the payload's own type tag must agree.
    fn read_tiered_payload(&self, ptr: crate::table::TieredPointer) -> Option<Vec<u8>> {
        read_tiered_payload_from(self.tier_manager.as_deref()?, ptr)
    }

    /// Reads and decodes a tiered value, for paths that need the value itself
    /// (such as the AOF rewrite).
    pub fn hydrate_tiered(
        &self,
        ptr: crate::table::TieredPointer,
    ) -> Option<crate::table::RudisValue> {
        let raw = self.read_tiered_payload(ptr)?;
        let (val, used) = crate::table::RudisTable::deserialize_val_payload(&raw).ok()?;
        (used == raw.len()).then_some(val)
    }

    /// Brings `cmd`'s keys that live on the tier (spilled to disk, or cooled)
    /// back to plain in-memory values before it runs: the data-type commands
    /// only understand in-memory values and would otherwise answer
    /// WRONGTYPE (or act on the wrong data) for a key auto-tiering spilled.
    /// GET/MGET are left alone, they stream cold values without promoting
    /// them; so are commands that don't read the value. A no-op unless the
    /// server has tiered or cooled keys.
    pub fn hydrate_cmd_keys(&mut self, cmd: &crate::resp::Command) {
        use crate::resp::Command;
        let Some(tm) = self.tier_manager.as_ref() else {
            return;
        };
        // Borrowed, not cloned: this runs for every command on every shard,
        // and an Arc clone/drop is two atomic RMWs on a counter all shards
        // share (3.5% of server time in a pipelined ZPOPMIN profile).
        let stats = &tm.stats;
        if stats.tiered_keys.load(Ordering::Relaxed) == 0
            && stats.cooled_keys.load(Ordering::Relaxed) == 0
        {
            return;
        }
        if matches!(
            cmd,
            Command::Get(_)
                | Command::Mget(_)
                | Command::Del(_)
                | Command::Unlink(_)
                | Command::Exists(_)
                | Command::Type(_)
        ) {
            return;
        }
        let mut keys: smallvec::SmallVec<[&[u8]; 4]> = smallvec::SmallVec::new();
        crate::connection::for_each_cmd_key(cmd, |k| keys.push(k));
        for key in keys {
            self.hydrate_key_unchecked(key);
        }
        self.drain_dropped_tier();
    }

    /// [`ShardDb::hydrate_cmd_keys`] for one key.
    #[inline]
    pub fn hydrate_key(&mut self, key: &[u8]) {
        let Some(tm) = self.tier_manager.as_ref() else {
            return;
        };
        if tm.stats.tiered_keys.load(Ordering::Relaxed) == 0
            && tm.stats.cooled_keys.load(Ordering::Relaxed) == 0
        {
            return;
        }
        self.hydrate_key_unchecked(key);
        self.drain_dropped_tier();
    }

    fn hydrate_key_unchecked(&mut self, key: &[u8]) {
        let Some(stats) = self.tier_manager.as_ref().map(|tm| tm.stats.clone()) else {
            return;
        };
        if let Some(ptr) = self.table.is_tiered(key) {
            let Some(val) = self.hydrate_tiered(ptr) else {
                return;
            };
            let payload_len = ptr.length as u64;
            if self.table.restore_tiered_value(key, val) {
                use std::sync::atomic::Ordering::Relaxed;
                stats.total_fetches.fetch_add(1, Relaxed);
                stats.tiered_keys.fetch_sub(1, Relaxed);
                stats.cooled_keys.fetch_add(1, Relaxed);
                let _ = stats
                    .ram_saved_bytes
                    .try_update(Relaxed, Relaxed, |v| Some(v.saturating_sub(payload_len)));
            }
        }
        self.table.warm_key(key);
    }

    /// Writes the state Redis has no encoding for (see
    /// [`crate::redis_rdb`]): legacy-format records wrapped in a
    /// `rudis-ext` AUX field, which Redis and Valkey skip.
    pub fn save_extended_rdb_chunk(&self, buf: &mut Vec<u8>) {
        let mut records = Vec::new();
        self.save_extended_legacy_records(&mut records);
        crate::redis_rdb::write_ext_aux(buf, &records);
    }

    /// The legacy-format records behind [`Self::save_extended_rdb_chunk`].
    fn save_extended_legacy_records(&self, buf: &mut Vec<u8>) {
        // 1-6. JSON documents, Bloom filters, vector indexes, Cuckoo
        // filters, Count-Min Sketches and Top-K trackers, one item each.
        for (kind, key) in self.ext_item_keys() {
            self.save_ext_item(kind, &key, buf);
        }
        self.save_extended_small_records(buf);
    }

    /// The extended structures written one at a time (JSON documents,
    /// probabilistic structures, vector indexes): each with its key, in the
    /// order [`Self::save_extended_legacy_records`] writes them.
    pub(crate) fn ext_item_keys(&self) -> Vec<(ExtKind, Bytes)> {
        let mut keys: Vec<(ExtKind, Bytes)> = Vec::new();
        keys.extend(
            self.json_store
                .iter()
                .map(|(k, _)| (ExtKind::Json, k.clone())),
        );
        let ps = &self.probabilistic_store;
        keys.extend(ps.bloom_filters.keys().map(|k| (ExtKind::Bloom, k.clone())));
        keys.extend(
            self.vector_indexes
                .keys()
                .map(|n| (ExtKind::Vector, Bytes::copy_from_slice(n.as_bytes()))),
        );
        keys.extend(
            ps.cuckoo_filters
                .keys()
                .map(|k| (ExtKind::Cuckoo, k.clone())),
        );
        keys.extend(ps.cms_sketches.keys().map(|k| (ExtKind::Cms, k.clone())));
        keys.extend(ps.topk_trackers.keys().map(|k| (ExtKind::Topk, k.clone())));
        keys
    }

    /// Writes the legacy record(s) of extended structure `key` of `kind`,
    /// if it exists.
    pub(crate) fn save_ext_item(&self, kind: ExtKind, key: &[u8], buf: &mut Vec<u8>) {
        let ps = &self.probabilistic_store;
        let mut put = |tag: u8, encode: &dyn Fn(&mut Vec<u8>)| {
            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            buf.extend_from_slice(key);
            buf.push(tag);
            encode(buf);
        };
        match kind {
            ExtKind::Json => {
                if let Some(val) = self.json_store.get(key) {
                    put(7, &|buf| {
                        let json_str = val.to_string();
                        buf.extend_from_slice(&(json_str.len() as u32).to_le_bytes());
                        buf.extend_from_slice(json_str.as_bytes());
                    });
                }
            }
            ExtKind::Bloom => {
                if let Some(bf) = ps.bloom_filters.get(key) {
                    put(8, &|buf| bf.encode(buf));
                }
            }
            ExtKind::Cuckoo => {
                if let Some(cf) = ps.cuckoo_filters.get(key) {
                    put(10, &|buf| cf.encode(buf));
                }
            }
            ExtKind::Cms => {
                if let Some(cms) = ps.cms_sketches.get(key) {
                    put(11, &|buf| cms.encode(buf));
                }
            }
            ExtKind::Topk => {
                if let Some(topk) = ps.topk_trackers.get(key) {
                    put(12, &|buf| topk.encode(buf));
                }
            }
            ExtKind::Vector => {
                let Ok(name_str) = std::str::from_utf8(key) else {
                    return;
                };
                if let Some((name, index)) = self.vector_indexes.get_key_value(name_str) {
                    for (key, &node_id) in &index.key_to_id {
                        if let Some(Some(node)) = index.nodes.get(node_id) {
                            let full_key = format!("vec:{}:{}", name, String::from_utf8_lossy(key));
                            buf.extend_from_slice(&(full_key.len() as u32).to_le_bytes());
                            buf.extend_from_slice(full_key.as_bytes());
                            buf.push(9u8);
                            buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
                            buf.extend_from_slice(name.as_bytes());
                            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                            buf.extend_from_slice(key);
                            buf.push((index.metric as u8) | 0x80);
                            let full_v = index.node_vector_cow(node);
                            buf.extend_from_slice(&(full_v.len() as u32).to_le_bytes());
                            for &coord in full_v.iter() {
                                buf.extend_from_slice(&coord.to_bits().to_le_bytes());
                            }
                            let mut vset_flags = 0u8;
                            if index.is_redis_vset {
                                vset_flags |= 0x01;
                            }
                            if node.quantized.is_some() {
                                vset_flags |= 0x02;
                            }
                            if node.pq.is_some() {
                                vset_flags |= 0x04;
                            }
                            if node.is_tiered {
                                vset_flags |= 0x08;
                            }
                            buf.push(vset_flags);
                            let quant_byte = match index.quant {
                                crate::vector::VQuant::NoQuant => 0u8,
                                crate::vector::VQuant::Q8 => 1u8,
                                crate::vector::VQuant::Bin => 2u8,
                            };
                            buf.push(quant_byte);
                            buf.extend_from_slice(&(index.m as u32).to_le_bytes());
                            if let Some(attr) = index.attributes.get(key) {
                                buf.extend_from_slice(&(attr.len() as u32).to_le_bytes());
                                buf.extend_from_slice(attr.as_bytes());
                            } else {
                                buf.extend_from_slice(&0u32.to_le_bytes());
                            }
                        }
                    }
                }
            }
        }
    }

    /// The extended state other than [`Self::ext_item_keys`]: CRDT state,
    /// DB 0's hash field deadlines, semantic caches, agent state, search
    /// index definitions, LLM quotas.
    fn save_extended_small_records(&self, buf: &mut Vec<u8>) {
        // 7. CRDT sync state
        let crdt_payload = self.crdt_store.export_sync_payload();
        if !crdt_payload.is_empty() {
            let crdt_marker = Bytes::from_static(b"__rudis_crdt_sync__");
            buf.extend_from_slice(&(crdt_marker.len() as u32).to_le_bytes());
            buf.extend_from_slice(&crdt_marker);
            buf.push(13u8);
            buf.extend_from_slice(&(crdt_payload.len() as u32).to_le_bytes());
            buf.extend_from_slice(&crdt_payload);
        }

        // 8. Hash field expirations (Redis 7.4 / Valkey 8 HEXPIRE) for DB 0
        if let Some(t0) = self.table_for_db(0)
            && !t0.hash_field_expires.is_empty()
        {
            let clock = RdbClock::now(self.port);
            Self::write_hash_field_expires_legacy(&t0.hash_field_expires, &clock, buf);
        }

        let write_bytes = |b: &mut Vec<u8>, slice: &[u8]| {
            b.extend_from_slice(&(slice.len() as u32).to_le_bytes());
            b.extend_from_slice(slice);
        };
        let write_opt_bytes = |b: &mut Vec<u8>, opt: Option<&Bytes>| {
            if let Some(s) = opt {
                b.push(1u8);
                write_bytes(b, s);
            } else {
                b.push(0u8);
            }
        };
        let write_f32_slice = |b: &mut Vec<u8>, v: &[f32]| {
            b.extend_from_slice(&(v.len() as u32).to_le_bytes());
            for &coord in v {
                b.extend_from_slice(&coord.to_bits().to_le_bytes());
            }
        };

        // 9. Semantic caches (SEMANTIC.*)
        if !self.semantic_caches.is_empty() {
            let now = crate::clock::now();
            let unix_now = crate::clock::system_now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            for (ns, cache) in &self.semantic_caches {
                #[allow(clippy::type_complexity)]
                let active_entries: Vec<(
                    &Bytes,
                    &crate::vector::SemanticEntry,
                    std::borrow::Cow<'_, [f32]>,
                    bool,
                    u64,
                )> = cache
                    .entries
                    .iter()
                    .filter_map(|(id, entry)| {
                        let exp_unix_ms = if let Some(exp) = entry.expire_at {
                            if exp <= now {
                                return None;
                            }
                            unix_now + exp.duration_since(now).as_millis().max(1) as u64
                        } else {
                            0
                        };
                        let &node_id = cache.index.key_to_id.get(id)?;
                        let node = cache.index.nodes.get(node_id)?.as_ref()?;
                        let vec = cache.index.node_vector_cow(node);
                        let quantize = node.quantized.is_some();
                        Some((id, entry, vec, quantize, exp_unix_ms))
                    })
                    .collect();
                if !active_entries.is_empty() || cache.hits > 0 || cache.misses > 0 {
                    write_bytes(buf, ns);
                    buf.push(15u8);
                    buf.extend_from_slice(&(cache.index.dim as u32).to_le_bytes());
                    buf.extend_from_slice(&cache.hits.to_le_bytes());
                    buf.extend_from_slice(&cache.misses.to_le_bytes());
                    buf.extend_from_slice(&cache.tokens_saved.to_le_bytes());
                    buf.extend_from_slice(&cache.evicted_expired.to_le_bytes());
                    buf.extend_from_slice(&(active_entries.len() as u32).to_le_bytes());
                    for (id, entry, vec, quantize, exp_unix_ms) in active_entries {
                        write_bytes(buf, id);
                        write_bytes(buf, &entry.prompt);
                        write_bytes(buf, &entry.response);
                        write_opt_bytes(buf, entry.scope.as_ref());
                        buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                        buf.extend_from_slice(&entry.tokens.to_le_bytes());
                        buf.push(u8::from(quantize));
                        write_f32_slice(buf, &vec);
                    }
                }
            }
        }

        // 10. Agent memory sessions (AGENT.MEM.*)
        for (sess_key, session) in &self.agent_memories {
            write_bytes(buf, sess_key);
            buf.push(16u8);
            buf.extend_from_slice(&session.next_turn_id.to_le_bytes());
            buf.extend_from_slice(&session.active_tokens.to_le_bytes());
            buf.extend_from_slice(&session.compactions.to_le_bytes());
            buf.extend_from_slice(&(session.turns.len() as u32).to_le_bytes());
            for turn in &session.turns {
                buf.extend_from_slice(&turn.id.to_le_bytes());
                write_bytes(buf, &turn.role);
                write_bytes(buf, &turn.content);
                buf.extend_from_slice(&turn.tokens.to_le_bytes());
                write_opt_bytes(buf, turn.meta.as_ref());
                buf.push(u8::from(turn.compacted));
                let vec_cow = session
                    .index
                    .as_ref()
                    .and_then(|idx| idx.get_vector_cow(&Bytes::from(turn.id.to_string())));
                if let Some(v) = vec_cow {
                    write_f32_slice(buf, &v);
                } else {
                    buf.extend_from_slice(&0u32.to_le_bytes());
                }
            }
        }

        // 11. Agent DAG checkpoints (AGENT.CHECKPOINT.*)
        for (ck_key, thread) in &self.agent_checkpoints {
            let ordered_nodes: Vec<&crate::agent::AgentCheckpointNode> = thread
                .order
                .iter()
                .filter_map(|step_id| thread.nodes.get(step_id))
                .collect();
            if !ordered_nodes.is_empty() {
                write_bytes(buf, ck_key);
                buf.push(17u8);
                buf.extend_from_slice(&thread.next_seq.to_le_bytes());
                write_opt_bytes(buf, thread.head_step_id.as_ref());
                buf.extend_from_slice(&(ordered_nodes.len() as u32).to_le_bytes());
                for node in ordered_nodes {
                    write_bytes(buf, &node.step_id);
                    write_opt_bytes(buf, node.parent_id.as_ref());
                    buf.extend_from_slice(&node.seq.to_le_bytes());
                    buf.extend_from_slice(&node.timestamp_ms.to_le_bytes());
                    write_bytes(buf, &node.state);
                    write_opt_bytes(buf, node.metadata.as_ref());
                }
            }
        }

        // 12. Agent tool registries (AGENT.TOOL.*)
        if !self.agent_tools.is_empty() {
            let now = crate::clock::now();
            let unix_now = crate::clock::system_now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            for (tool_key, reg) in &self.agent_tools {
                let active_calls: Vec<(&Bytes, &crate::agent::ToolCallEntry, u64, u64)> = reg
                    .calls
                    .iter()
                    .filter_map(|(call_id, entry)| {
                        let exp_unix_ms = if let Some(exp) = entry.expire_at {
                            if exp <= now {
                                return None;
                            }
                            unix_now + exp.duration_since(now).as_millis().max(1) as u64
                        } else {
                            0
                        };
                        let lease_unix_ms = if let Some(lease) = entry.lease_until
                            && lease > now
                        {
                            unix_now + lease.duration_since(now).as_millis().max(1) as u64
                        } else {
                            0
                        };
                        Some((call_id, entry, lease_unix_ms, exp_unix_ms))
                    })
                    .collect();
                if !active_calls.is_empty() {
                    write_bytes(buf, tool_key);
                    buf.push(18u8);
                    buf.extend_from_slice(&(active_calls.len() as u32).to_le_bytes());
                    for (call_id, entry, lease_unix_ms, exp_unix_ms) in active_calls {
                        write_bytes(buf, call_id);
                        write_opt_bytes(buf, entry.input.as_ref());
                        write_opt_bytes(buf, entry.output.as_ref());
                        buf.extend_from_slice(&entry.attempt.to_le_bytes());
                        buf.extend_from_slice(&lease_unix_ms.to_le_bytes());
                        buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                    }
                }
            }
        }

        // 13. Search index definitions (FT.CREATE), as their canonical
        // FT.CREATE command. Only the definition: the documents are this
        // shard's HASH/JSON keys, re-indexed once the load is done (see
        // `rebuild_search_indices`). Every shard writes the same records;
        // each shard loading the file keeps one copy of each.
        let mut names: Vec<&String> = self.search_indices.keys().collect();
        names.sort();
        for name in names {
            if let Some(schema) = &self.search_indices[name].schema {
                write_bytes(buf, name.as_bytes());
                buf.push(crate::redis_rdb::EXT_TYPE_SEARCH_INDEX);
                write_bytes(buf, &crate::aof::resp_argv(&schema.ft_create_args()));
            }
        }

        // 14. LLM quota buckets (LLM.QUOTA.*)
        if !self.llm_quotas.is_empty() {
            let now = crate::clock::now();
            let unix_now = crate::clock::system_now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            for (quota_key, bucket) in &self.llm_quotas {
                let active_reqs: Vec<(u64, u64)> = bucket
                    .requests
                    .iter()
                    .filter_map(|&(ts, tokens)| {
                        let elapsed = now.duration_since(ts).as_millis() as u64;
                        if elapsed < bucket.window_ms {
                            Some((unix_now + (bucket.window_ms - elapsed).max(1), tokens))
                        } else {
                            None
                        }
                    })
                    .collect();
                let mut active_res: Vec<(u64, u64, u64)> = bucket
                    .reservations
                    .iter()
                    .filter_map(|(&res_id, &(ts, est_tokens))| {
                        let elapsed = now.duration_since(ts).as_millis() as u64;
                        if elapsed < bucket.window_ms {
                            Some((
                                res_id,
                                unix_now + (bucket.window_ms - elapsed).max(1),
                                est_tokens,
                            ))
                        } else {
                            None
                        }
                    })
                    .collect();
                active_res.sort_by_key(|(id, _, _)| *id);
                if !active_reqs.is_empty()
                    || !active_res.is_empty()
                    || bucket.next_reservation_id > 1
                {
                    write_bytes(buf, quota_key);
                    buf.push(21u8);
                    buf.extend_from_slice(&bucket.window_ms.to_le_bytes());
                    buf.extend_from_slice(&bucket.next_reservation_id.to_le_bytes());
                    buf.extend_from_slice(&(active_reqs.len() as u32).to_le_bytes());
                    for (exp_unix_ms, tokens) in active_reqs {
                        buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                        buf.extend_from_slice(&tokens.to_le_bytes());
                    }
                    buf.extend_from_slice(&(active_res.len() as u32).to_le_bytes());
                    for (res_id, exp_unix_ms, est_tokens) in active_res {
                        buf.extend_from_slice(&res_id.to_le_bytes());
                        buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                        buf.extend_from_slice(&est_tokens.to_le_bytes());
                    }
                }
            }
        }
    }

    /// Loads a [`Self::save_rdb_chunk`] record stream, keeping every key.
    pub fn restore_rdb_chunk(&mut self, data: &[u8]) -> Result<(), String> {
        crate::redis_rdb::load_chunk(data, self).map_err(|e| e.to_string())?;
        self.rebuild_search_indices();
        Ok(())
    }

    pub(crate) fn restore_ai_native_rdb_record(
        &mut self,
        type_byte: u8,
        key: Bytes,
        data: &mut &[u8],
        unix_now: u64,
        is_owned: bool,
    ) -> Result<(), &'static str> {
        fn read_u8(d: &mut &[u8]) -> Result<u8, &'static str> {
            if d.is_empty() {
                return Err("Truncated RDB u8");
            }
            let v = d[0];
            *d = &d[1..];
            Ok(v)
        }
        fn read_u32(d: &mut &[u8]) -> Result<u32, &'static str> {
            if d.len() < 4 {
                return Err("Truncated RDB u32");
            }
            let v = u32::from_le_bytes(d[0..4].try_into().unwrap());
            *d = &d[4..];
            Ok(v)
        }
        fn read_u64(d: &mut &[u8]) -> Result<u64, &'static str> {
            if d.len() < 8 {
                return Err("Truncated RDB u64");
            }
            let v = u64::from_le_bytes(d[0..8].try_into().unwrap());
            *d = &d[8..];
            Ok(v)
        }
        fn read_bytes(d: &mut &[u8]) -> Result<Bytes, &'static str> {
            let len = read_u32(d)? as usize;
            if d.len() < len {
                return Err("Truncated RDB bytes");
            }
            let b = Bytes::copy_from_slice(&d[..len]);
            *d = &d[len..];
            Ok(b)
        }
        fn read_opt_bytes(d: &mut &[u8]) -> Result<Option<Bytes>, &'static str> {
            let has = read_u8(d)?;
            if has != 0 {
                Ok(Some(read_bytes(d)?))
            } else {
                Ok(None)
            }
        }
        fn read_f32_vec(d: &mut &[u8]) -> Result<Vec<f32>, &'static str> {
            let len = read_u32(d)? as usize;
            if d.len() < len * 4 {
                return Err("Truncated RDB f32 vector");
            }
            let mut v = Vec::with_capacity(len);
            for i in 0..len {
                let bits = u32::from_le_bytes(d[i * 4..(i + 1) * 4].try_into().unwrap());
                v.push(f32::from_bits(bits));
            }
            *d = &d[len * 4..];
            Ok(v)
        }

        match type_byte {
            15 => {
                let dim = read_u32(data)? as usize;
                let hits = read_u64(data)?;
                let misses = read_u64(data)?;
                let tokens_saved = read_u64(data)?;
                let mut evicted_expired = read_u64(data)?;
                let count = read_u32(data)? as usize;
                if is_owned {
                    let ns_str = String::from_utf8_lossy(&key).to_string();
                    self.semantic_caches
                        .entry(key.clone())
                        .or_insert_with(|| crate::vector::SemanticCache::new(ns_str, dim.max(1)));
                }
                for _ in 0..count {
                    let id = read_bytes(data)?;
                    let prompt = read_bytes(data)?;
                    let response = read_bytes(data)?;
                    let scope = read_opt_bytes(data)?;
                    let exp_unix_ms = read_u64(data)?;
                    let tokens = read_u64(data)?;
                    let quantize = read_u8(data)? != 0;
                    let vector = read_f32_vec(data)?;
                    if !is_owned {
                        continue;
                    }
                    if exp_unix_ms != 0 && exp_unix_ms <= unix_now {
                        // Saturating: the starting count comes from the file.
                        evicted_expired = evicted_expired.saturating_add(1);
                        continue;
                    }
                    let ttl = if exp_unix_ms > unix_now {
                        Some(std::time::Duration::from_millis(exp_unix_ms - unix_now))
                    } else {
                        None
                    };
                    let _ = self.semantic_set(
                        key.clone(),
                        id,
                        prompt,
                        response,
                        vector,
                        ttl,
                        scope,
                        quantize,
                        Some(tokens),
                    );
                }
                if is_owned && let Some(cache) = self.semantic_caches.get_mut(&key) {
                    cache.hits = hits;
                    cache.misses = misses;
                    cache.tokens_saved = tokens_saved;
                    cache.evicted_expired = evicted_expired;
                }
                Ok(())
            }
            16 => {
                let next_turn_id = read_u64(data)?;
                let active_tokens = read_u64(data)?;
                let compactions = read_u64(data)?;
                let turns_len = read_u32(data)? as usize;
                let sess_str = String::from_utf8_lossy(&key).to_string();
                let mut session = crate::agent::AgentMemorySession::new(sess_str.clone());
                session.next_turn_id = next_turn_id;
                session.active_tokens = active_tokens;
                session.compactions = compactions;
                for pos in 0..turns_len {
                    let id = read_u64(data)?;
                    let role = read_bytes(data)?;
                    let content = read_bytes(data)?;
                    let tokens = read_u64(data)?;
                    let meta = read_opt_bytes(data)?;
                    let compacted = read_u8(data)? != 0;
                    let vec = read_f32_vec(data)?;
                    if !is_owned {
                        continue;
                    }
                    if !vec.is_empty() {
                        let idx = session.index.get_or_insert_with(|| {
                            crate::vector::HnswIndex::new(
                                sess_str.clone(),
                                vec.len(),
                                crate::vector::VectorMetric::Cosine,
                            )
                        });
                        let _ = idx.add(Bytes::from(id.to_string()), vec);
                    }
                    session.turns.push(crate::agent::AgentTurn {
                        id,
                        role,
                        content,
                        tokens,
                        meta,
                        compacted,
                    });
                    session.id_to_pos.insert(id, pos);
                }
                if is_owned {
                    self.agent_memories.insert(key, session);
                }
                Ok(())
            }
            17 => {
                let next_seq = read_u64(data)?;
                let head_step_id = read_opt_bytes(data)?;
                let nodes_len = read_u32(data)? as usize;
                let mut thread = crate::agent::AgentCheckpointThread::new();
                thread.next_seq = next_seq;
                thread.head_step_id = head_step_id;
                for _ in 0..nodes_len {
                    let step_id = read_bytes(data)?;
                    let parent_id = read_opt_bytes(data)?;
                    let seq = read_u64(data)?;
                    let timestamp_ms = read_u64(data)?;
                    let state = read_bytes(data)?;
                    let metadata = read_opt_bytes(data)?;
                    if !is_owned {
                        continue;
                    }
                    thread.order.push(step_id.clone());
                    thread.nodes.insert(
                        step_id.clone(),
                        crate::agent::AgentCheckpointNode {
                            step_id,
                            parent_id,
                            seq,
                            timestamp_ms,
                            state,
                            metadata,
                        },
                    );
                }
                if is_owned {
                    self.agent_checkpoints.insert(key, thread);
                }
                Ok(())
            }
            18 => {
                let calls_len = read_u32(data)? as usize;
                let now = crate::clock::now();
                let mut reg = crate::agent::AgentToolRegistry::new();
                for _ in 0..calls_len {
                    let call_id = read_bytes(data)?;
                    let input = read_opt_bytes(data)?;
                    let output = read_opt_bytes(data)?;
                    let attempt = read_u64(data)?;
                    let lease_unix_ms = read_u64(data)?;
                    let exp_unix_ms = read_u64(data)?;
                    if !is_owned || (exp_unix_ms != 0 && exp_unix_ms <= unix_now) {
                        continue;
                    }
                    let lease_until = if lease_unix_ms > unix_now {
                        Some(now + std::time::Duration::from_millis(lease_unix_ms - unix_now))
                    } else {
                        None
                    };
                    let expire_at = if exp_unix_ms > unix_now {
                        Some(now + std::time::Duration::from_millis(exp_unix_ms - unix_now))
                    } else {
                        None
                    };
                    reg.calls.insert(
                        call_id,
                        crate::agent::ToolCallEntry {
                            input,
                            output,
                            attempt,
                            lease_until,
                            expire_at,
                        },
                    );
                }
                if is_owned && !reg.calls.is_empty() {
                    self.agent_tools.insert(key, reg);
                }
                Ok(())
            }
            21 => {
                let window_ms = read_u64(data)?.max(1);
                let next_reservation_id = read_u64(data)?;
                let reqs_len = read_u32(data)? as usize;
                let now = crate::clock::now();
                let mut bucket = crate::agent::LlmQuotaBucket::new(window_ms);
                bucket.next_reservation_id = next_reservation_id;
                for _ in 0..reqs_len {
                    let exp_unix_ms = read_u64(data)?;
                    let tokens = read_u64(data)?;
                    if !is_owned || exp_unix_ms <= unix_now {
                        continue;
                    }
                    let rem_ms = (exp_unix_ms - unix_now).min(window_ms);
                    let age_ms = window_ms.saturating_sub(rem_ms);
                    let ts = now
                        .checked_sub(std::time::Duration::from_millis(age_ms))
                        .unwrap_or(now);
                    bucket.requests.push_back((ts, tokens));
                }
                let res_len = read_u32(data)? as usize;
                for _ in 0..res_len {
                    let res_id = read_u64(data)?;
                    let exp_unix_ms = read_u64(data)?;
                    let est_tokens = read_u64(data)?;
                    if !is_owned || exp_unix_ms <= unix_now {
                        continue;
                    }
                    let rem_ms = (exp_unix_ms - unix_now).min(window_ms);
                    let age_ms = window_ms.saturating_sub(rem_ms);
                    let ts = now
                        .checked_sub(std::time::Duration::from_millis(age_ms))
                        .unwrap_or(now);
                    bucket.reservations.insert(res_id, (ts, est_tokens));
                }
                if is_owned {
                    self.llm_quotas.insert(key, bucket);
                }
                Ok(())
            }
            _ => Err("Unknown AI-native RDB record type"),
        }
    }

    #[inline]
    pub fn xgroup_create(
        &mut self,
        key: Bytes,
        group: Bytes,
        id_str: &str,
        mkstream: bool,
        entries_read: Option<u64>,
    ) -> Result<(), &'static str> {
        self.table
            .xgroup_create(key, group, id_str, mkstream, entries_read)
    }

    #[inline]
    pub fn xgroup_destroy(&mut self, key: &[u8], group: &[u8]) -> Result<bool, &'static str> {
        self.table.xgroup_destroy(key, group)
    }

    #[inline]
    pub fn xgroup_setid(
        &mut self,
        key: &[u8],
        group: &[u8],
        id_str: &str,
        entries_read: Option<u64>,
    ) -> Result<(), &'static str> {
        self.table.xgroup_setid(key, group, id_str, entries_read)
    }

    #[inline]
    pub fn xgroup_createconsumer(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
    ) -> Result<bool, &'static str> {
        self.table.xgroup_createconsumer(key, group, consumer)
    }

    #[inline]
    pub fn xgroup_delconsumer(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: &[u8],
    ) -> Result<Option<usize>, &'static str> {
        self.table.xgroup_delconsumer(key, group, consumer)
    }

    #[inline]
    pub fn xreadgroup(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
        id_str: &str,
        count: Option<usize>,
        noack: bool,
        claim: Option<u64>,
        max_bytes: usize,
        total_entries: &mut usize,
        total_bytes: &mut usize,
    ) -> Result<
        (
            Vec<(
                crate::table::StreamId,
                Vec<(Bytes, Bytes)>,
                Option<(u64, usize)>,
            )>,
            bool,
        ),
        &'static str,
    > {
        self.table.xreadgroup(
            key,
            group,
            consumer,
            id_str,
            count,
            noack,
            claim,
            max_bytes,
            total_entries,
            total_bytes,
        )
    }

    #[inline]
    pub fn xnack(
        &mut self,
        key: &[u8],
        group: &[u8],
        mode: crate::resp::XnackMode,
        ids: &[crate::table::StreamId],
        retrycount: Option<usize>,
        force: bool,
    ) -> Result<usize, &'static str> {
        self.table.xnack(key, group, mode, ids, retrycount, force)
    }

    #[inline]
    pub fn earliest_claim_wait_ms(
        &mut self,
        key: &[u8],
        group: &[u8],
        min_idle: u64,
    ) -> Option<u64> {
        self.table.earliest_claim_wait_ms(key, group, min_idle)
    }

    #[inline]
    pub fn xack(
        &mut self,
        key: &[u8],
        group: &[u8],
        ids: &[crate::table::StreamId],
    ) -> Result<usize, &'static str> {
        self.table.xack(key, group, ids)
    }

    #[inline]
    pub fn xpending_summary(
        &mut self,
        key: &[u8],
        group: &[u8],
    ) -> Result<
        (
            usize,
            Option<crate::table::StreamId>,
            Option<crate::table::StreamId>,
            Vec<(Bytes, usize)>,
        ),
        &'static str,
    > {
        self.table.xpending_summary(key, group)
    }

    #[inline]
    pub fn xpending_range(
        &mut self,
        key: &[u8],
        group: &[u8],
        start: std::ops::Bound<crate::table::StreamId>,
        end: std::ops::Bound<crate::table::StreamId>,
        count: usize,
        consumer: Option<&[u8]>,
        min_idle: Option<u64>,
    ) -> Result<Vec<(crate::table::StreamId, Bytes, i64, usize)>, &'static str> {
        self.table
            .xpending_range(key, group, start, end, count, consumer, min_idle)
    }

    // Vector operations
    pub fn vadd(
        &mut self,
        index_name: &str,
        key: Bytes,
        vector: Vec<f32>,
        metric: Option<crate::vector::VectorMetric>,
        quantize: bool,
        pq: bool,
        tiered: bool,
    ) -> Result<(), &'static str> {
        let dim = vector.len();
        let idx = self
            .vector_indexes
            .entry(index_name.to_string())
            .or_insert_with(|| {
                crate::vector::HnswIndex::new(
                    index_name.to_string(),
                    dim,
                    metric.unwrap_or(crate::vector::VectorMetric::Cosine),
                )
            });
        idx.add_quantized_ext(key, vector, quantize, pq, tiered)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn vadd_ext(
        &mut self,
        index_name: &str,
        element: Bytes,
        vector: Vec<f32>,
        metric: Option<crate::vector::VectorMetric>,
        quantize: bool,
        pq: bool,
        tiered: bool,
        reduce: Option<usize>,
        quant: Option<crate::vector::VQuant>,
        ef: Option<usize>,
        setattr: Option<String>,
        m: Option<usize>,
        is_redis_vset: bool,
    ) -> Result<bool, String> {
        if self.table.exists(index_name.as_bytes()) {
            return Err(errors::WRONGTYPE.to_string());
        }
        if vector.is_empty() {
            return Err("vector dimension must be greater than 0".to_string());
        }
        let target_dim = reduce.unwrap_or(vector.len());
        let is_new_index = !self.vector_indexes.contains_key(index_name);
        let idx = self
            .vector_indexes
            .entry(index_name.to_string())
            .or_insert_with(|| {
                let mut h = crate::vector::HnswIndex::new(
                    index_name.to_string(),
                    target_dim,
                    metric.unwrap_or(crate::vector::VectorMetric::Cosine),
                );
                if is_redis_vset {
                    h.is_redis_vset = true;
                    h.quant = quant.unwrap_or(crate::vector::VQuant::Q8);
                    if let Some(m_val) = m {
                        let m_clamped = m_val.max(2);
                        h.m = m_clamped;
                        h.m0 = m_clamped * 2;
                        h.ml = 1.0 / (m_clamped as f64).ln();
                    }
                    if let Some(ef_val) = ef {
                        h.ef_construction = ef_val.max(1);
                    }
                    if reduce.is_some() {
                        h.set_projection(vector.len());
                    }
                }
                h
            });
        if !is_new_index && is_redis_vset {
            if let Some(q) = quant
                && q != idx.quant
            {
                return Err("Quantization type mismatch".to_string());
            }
            if let Some(r) = reduce
                && (idx.projection.is_none() || r != idx.dim)
            {
                return Err("Projection dimension mismatch".to_string());
            }
            if vector.len() != idx.client_dim() {
                return Err("vector dimension mismatch".to_string());
            }
            if let Some(ef_val) = ef {
                idx.ef_construction = ef_val.max(1);
            }
        }
        let existed = idx.key_to_id.contains_key(&element);
        let projected = idx.project(&vector);
        idx.add_quantized_ext(
            element.clone(),
            projected,
            quantize || idx.quant == crate::vector::VQuant::Q8,
            pq,
            tiered,
        )
        .map_err(|e| e.to_string())?;
        if let Some(attr) = setattr {
            idx.set_attribute(element, attr);
        }
        Ok(!existed)
    }

    pub fn vquery(
        &self,
        index_name: &str,
        query: &[f32],
        k: usize,
        rerank: bool,
    ) -> Vec<(Bytes, f32)> {
        if let Some(idx) = self.vector_indexes.get(index_name) {
            let projected = idx.project(query);
            idx.search_tiered(&projected, k, rerank)
        } else {
            Vec::new()
        }
    }

    pub fn vsim(
        &self,
        index_name: &str,
        k1: &Bytes,
        k2: &Bytes,
        metric_override: Option<crate::vector::VectorMetric>,
    ) -> Result<f32, &'static str> {
        if let Some(idx) = self.vector_indexes.get(index_name) {
            let v1 = idx.get_vector_cow(k1).ok_or("vector 1 not found")?;
            let v2 = idx.get_vector_cow(k2).ok_or("vector 2 not found")?;
            let metric = metric_override.unwrap_or(idx.metric);
            Ok(crate::vector::compute_distance(&v1, &v2, metric))
        } else {
            Err("index not found")
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn vsim_ext(
        &mut self,
        index_name: &str,
        target: &crate::resp::VsimTarget,
        with_attribs: bool,
        count: usize,
        epsilon: Option<f32>,
        ef: Option<usize>,
        filter: Option<&str>,
        filter_ef: Option<usize>,
        truth: bool,
    ) -> Result<Vec<(Bytes, f32, Option<String>)>, String> {
        if self.table.exists(index_name.as_bytes()) {
            return Err(errors::WRONGTYPE.to_string());
        }
        let Some(idx) = self.vector_indexes.get(index_name) else {
            return Ok(Vec::new());
        };
        let query_vec: Vec<f32> = match target {
            crate::resp::VsimTarget::Element(elem) => idx
                .get_vector_cow(elem)
                .ok_or_else(|| "Element not found".to_string())?
                .into_owned(),
            crate::resp::VsimTarget::Vector(v) => {
                if v.len() != idx.client_dim() {
                    return Err("vector dimension mismatch".to_string());
                }
                idx.project(v)
            }
        };
        let parsed_attrs_ref = &idx.parsed_attributes;
        let prepared_filter = filter.map(crate::vector::PreparedVsetFilter::parse);
        let filter_closure = |elem: &Bytes| -> bool {
            let Some(ref pf) = prepared_filter else {
                return true;
            };
            pf.matches_value(parsed_attrs_ref.get(elem))
        };
        let filter_opt: Option<&dyn Fn(&Bytes) -> bool> = if filter.is_some() {
            Some(&filter_closure)
        } else {
            None
        };
        let rerank = idx.quant == crate::vector::VQuant::NoQuant;
        let raw_hits = if truth {
            idx.search_exact(&query_vec, count, filter_opt)
        } else if filter.is_some() {
            let eff_ef = filter_ef.or(Some(count.saturating_mul(2).max(16)));
            let mut hits = idx.search_filtered(&query_vec, count, eff_ef, rerank, filter_opt);
            if hits.len() < count {
                hits = idx.search_exact(&query_vec, count, filter_opt);
            }
            hits
        } else {
            idx.search_ext(&query_vec, count, ef, rerank)
        };
        let mut out = Vec::with_capacity(raw_hits.len());
        for (elem, dist) in raw_hits {
            let score = (1.0 - dist / 2.0).clamp(0.0, 1.0);
            if let Some(ep) = epsilon
                && score < 1.0 - ep - 1e-6
            {
                continue;
            }
            let attr = if with_attribs {
                idx.attributes.get(&elem).cloned()
            } else {
                None
            };
            out.push((elem, score, attr));
        }
        Ok(out)
    }

    pub fn vdel(&mut self, index_name: &str, key: &Bytes) -> bool {
        let mut empty = false;
        let removed = if let Some(idx) = self.vector_indexes.get_mut(index_name) {
            idx.remove_attribute(key);
            let r = idx.remove(key);
            empty = idx.is_empty();
            r
        } else {
            false
        };
        if empty {
            self.vector_indexes.remove(index_name);
        }
        removed
    }

    pub fn vinfo(&self, index_name: &str) -> Option<(usize, usize, &'static str, usize)> {
        self.vector_indexes
            .get(index_name)
            .map(|idx| (idx.len(), idx.dim, idx.metric.as_str(), idx.max_layer))
    }

    pub fn vsetattr(
        &mut self,
        index_name: &str,
        element: &Bytes,
        attr: String,
    ) -> Result<bool, String> {
        if self.table.exists(index_name.as_bytes()) {
            return Err(errors::WRONGTYPE.to_string());
        }
        let Some(idx) = self.vector_indexes.get_mut(index_name) else {
            return Ok(false);
        };
        if !idx.key_to_id.contains_key(element) {
            return Ok(false);
        }
        idx.set_attribute(element.clone(), attr);
        Ok(true)
    }

    pub fn vgetattr(
        &mut self,
        index_name: &str,
        element: &Bytes,
    ) -> Result<Option<String>, String> {
        if self.table.exists(index_name.as_bytes()) {
            return Err(errors::WRONGTYPE.to_string());
        }
        let Some(idx) = self.vector_indexes.get(index_name) else {
            return Ok(None);
        };
        Ok(idx.attributes.get(element).cloned())
    }

    // Semantic Cache operations
    #[allow(clippy::too_many_arguments)]
    pub fn semantic_set(
        &mut self,
        namespace: Bytes,
        id: Bytes,
        prompt: Bytes,
        response: Bytes,
        vector: Vec<f32>,
        ttl: Option<Duration>,
        scope: Option<Bytes>,
        quantize: bool,
        tokens: Option<u64>,
    ) -> Result<(), String> {
        let dim = vector.len();
        let ns_str = String::from_utf8_lossy(&namespace).into_owned();
        let cache = self
            .semantic_caches
            .entry(namespace)
            .or_insert_with(|| crate::vector::SemanticCache::new(ns_str, dim));
        cache.set(id, prompt, response, vector, ttl, scope, quantize, tokens)
    }

    pub fn semantic_get(
        &mut self,
        namespace: &Bytes,
        query: &[f32],
        threshold: f32,
        scope: Option<&[u8]>,
    ) -> Result<Option<crate::vector::SemanticHit>, String> {
        let Some(cache) = self.semantic_caches.get_mut(namespace) else {
            return Ok(None);
        };
        cache.get(query, threshold, scope)
    }

    pub fn semantic_del(&mut self, namespace: &Bytes, ids: &[Bytes]) -> usize {
        let Some(cache) = self.semantic_caches.get_mut(namespace) else {
            return 0;
        };
        let mut removed = 0;
        for id in ids {
            if cache.del(id) {
                removed += 1;
            }
        }
        removed
    }

    pub fn semantic_flush(&mut self, namespace: &Bytes) {
        if let Some(cache) = self.semantic_caches.get_mut(namespace) {
            cache.flush();
        }
    }

    pub fn semantic_info(&mut self, namespace: &Bytes) -> (usize, usize, u64, u64, u64, u64) {
        let Some(cache) = self.semantic_caches.get_mut(namespace) else {
            return (0, 0, 0, 0, 0, 0);
        };
        cache.purge_expired();
        (
            cache.entries.len(),
            cache.index.dim,
            cache.hits,
            cache.misses,
            cache.tokens_saved,
            cache.evicted_expired,
        )
    }

    // Agent Memory operations
    pub fn agent_mem_add(
        &mut self,
        session: Bytes,
        role: Bytes,
        content: Bytes,
        tokens: Option<u64>,
        vector: Option<Vec<f32>>,
        meta: Option<Bytes>,
    ) -> Result<u64, String> {
        let sid = String::from_utf8_lossy(&session).into_owned();
        let mem = self
            .agent_memories
            .entry(session)
            .or_insert_with(|| crate::agent::AgentMemorySession::new(sid));
        mem.add(role, content, tokens, vector, meta)
    }

    pub fn agent_mem_context(
        &self,
        session: &Bytes,
        max_tokens: u64,
        query: Option<&[f32]>,
        recall_k: usize,
    ) -> Result<crate::agent::AgentContextResult, String> {
        let Some(mem) = self.agent_memories.get(session) else {
            return Ok(crate::agent::AgentContextResult {
                recent_turns: Vec::new(),
                recalled_episodes: Vec::new(),
            });
        };
        mem.context(max_tokens, query, recall_k)
    }

    pub fn agent_mem_compact(
        &mut self,
        session: &Bytes,
        keep_recent: usize,
        summary: Bytes,
        tokens: Option<u64>,
        vector: Option<Vec<f32>>,
    ) -> Result<usize, String> {
        let Some(mem) = self.agent_memories.get_mut(session) else {
            return Ok(0);
        };
        mem.compact(keep_recent, summary, tokens, vector)
    }

    pub fn agent_mem_info(&self, session: &Bytes) -> (usize, usize, u64, usize, usize, u64) {
        let Some(mem) = self.agent_memories.get(session) else {
            return (0, 0, 0, 0, 0, 0);
        };
        mem.info()
    }

    pub fn agent_mem_clear(&mut self, session: &Bytes) -> bool {
        self.agent_memories.remove(session).is_some()
    }

    // LLM Quota Governor operations
    pub fn llm_quota_reserve(
        &mut self,
        key: Bytes,
        rpm: usize,
        tpm: u64,
        est_tokens: u64,
        window_ms: Option<u64>,
    ) -> crate::agent::LlmReserveResult {
        let bucket = self
            .llm_quotas
            .entry(key)
            .or_insert_with(|| crate::agent::LlmQuotaBucket::new(window_ms.unwrap_or(60_000)));
        bucket.reserve(rpm, tpm, est_tokens, window_ms)
    }

    pub fn llm_quota_settle(
        &mut self,
        key: &Bytes,
        reservation_id: u64,
        actual_tokens: u64,
    ) -> (bool, i64) {
        let Some(bucket) = self.llm_quotas.get_mut(key) else {
            return (false, 0);
        };
        bucket.settle(reservation_id, actual_tokens)
    }

    pub fn llm_quota_info(&mut self, key: &Bytes) -> (usize, u64, u64, usize, u64) {
        let Some(bucket) = self.llm_quotas.get_mut(key) else {
            return (0, 0, 0, 0, 60_000);
        };
        bucket.info()
    }

    // Agent Checkpoint DAG & Tool Lease operations
    pub fn agent_checkpoint_put(
        &mut self,
        key: Bytes,
        step_id: Bytes,
        parent_id: Option<Bytes>,
        state: Bytes,
        metadata: Option<Bytes>,
    ) -> u64 {
        self.agent_checkpoints
            .entry(key)
            .or_default()
            .put(step_id, parent_id, state, metadata)
    }

    pub fn agent_checkpoint_get(
        &self,
        key: &Bytes,
        step_id: Option<&Bytes>,
    ) -> Option<crate::agent::AgentCheckpointNode> {
        self.agent_checkpoints.get(key)?.get(step_id).cloned()
    }

    pub fn agent_checkpoint_history(
        &self,
        key: &Bytes,
        from_step: Option<&Bytes>,
        limit: usize,
    ) -> Vec<crate::agent::AgentCheckpointNode> {
        let Some(thread) = self.agent_checkpoints.get(key) else {
            return Vec::new();
        };
        thread.history(from_step, limit)
    }

    pub fn agent_tool_claim(
        &mut self,
        key: Bytes,
        call_id: Bytes,
        ttl_ms: u64,
        input: Option<Bytes>,
    ) -> crate::agent::ToolClaimResult {
        self.agent_tools
            .entry(key)
            .or_default()
            .claim(call_id, ttl_ms, input)
    }

    pub fn agent_tool_complete(
        &mut self,
        key: Bytes,
        call_id: Bytes,
        output: Bytes,
        ttl_ms: Option<u64>,
    ) -> bool {
        self.agent_tools
            .entry(key)
            .or_default()
            .complete(call_id, output, ttl_ms)
    }

    // Active-Active CRDT operations
    pub fn crdt_set(&mut self, key: Bytes, val: Bytes) -> crate::crdt::HlcTimestamp {
        self.crdt_store.set(key, val)
    }

    pub fn crdt_get(&self, key: &Bytes) -> Option<Bytes> {
        self.crdt_store.get(key)
    }

    pub fn crdt_del(&mut self, key: &Bytes) -> bool {
        self.crdt_store.del(key)
    }

    pub fn crdt_incrby(&mut self, key: Bytes, delta: i64) -> Result<i64, &'static str> {
        self.crdt_store.counter_incr(key, delta)
    }

    pub fn crdt_counter_get(&self, key: &Bytes) -> i64 {
        self.crdt_store.counter_get(key)
    }

    pub fn crdt_sadd(&mut self, key: Bytes, member: Bytes) -> bool {
        self.crdt_store.set_add(key, member)
    }

    pub fn crdt_smembers(&self, key: &Bytes) -> Vec<Bytes> {
        self.crdt_store.set_members(key)
    }

    /// Returns the add timestamps the removal tombstoned (empty if `member`
    /// was not in the set).
    pub fn crdt_srem(&mut self, key: &Bytes, member: &Bytes) -> Vec<crate::crdt::HlcTimestamp> {
        self.crdt_store.set_rem(key, member)
    }

    pub fn crdt_dump(&self) -> Vec<u8> {
        self.crdt_store.export_sync_payload()
    }

    pub fn crdt_merge(&mut self, payload: &[u8]) -> Result<usize, String> {
        self.crdt_store.merge_sync_payload(payload)
    }

    /// Prunes tombstones from before `cutoff_ms` (see `GcHorizon::cutoff_ms`).
    pub fn crdt_gc(&mut self, cutoff_ms: u64) -> (usize, usize) {
        self.crdt_store.gc_tombstones(cutoff_ms)
    }
}

#[cfg(test)]
#[path = "shard_tests.rs"]
mod tests;
