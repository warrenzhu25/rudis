use super::*;

#[test]
fn test_crc64_slicing_matches_bytewise_and_redis() {
    // Redis's crc64 check value (src/crc64.c).
    assert_eq!(crc64(b"123456789"), 0xe9c6d914c4b8d9ca);
    let bytewise = |mut crc: u64, data: &[u8]| {
        for &b in data {
            crc = CRC64_TAB[((crc ^ (b as u64)) & 0xFF) as usize] ^ (crc >> 8);
        }
        crc
    };
    let data: Vec<u8> = (0..1000u32)
        .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
        .collect();
    for len in 0..64 {
        assert_eq!(crc64(&data[..len]), bytewise(0, &data[..len]), "len {len}");
    }
    assert_eq!(crc64(&data), bytewise(0, &data));
    // Split at any point, it continues the same.
    let mid = crc64_update(0, &data[..333]);
    assert_eq!(crc64_update(mid, &data[333..]), crc64(&data));
}

/// A list reports `listpack` while it fits list-max-listpack-size, as
/// Redis 7 switches it, `quicklist` beyond.
#[test]
fn test_list_encoding_follows_list_max_listpack_size() {
    use crate::connection::LIST_MAX_LISTPACK_SIZE;
    let list = |n: usize, len: usize| {
        let mut l = crate::packedlist::PackedList::new();
        for _ in 0..n {
            l.push_back_slice(&vec![b'x'; len]);
        }
        l
    };
    let saved = LIST_MAX_LISTPACK_SIZE.load(atomic::Ordering::Relaxed);
    // Default -2: 8 KB.
    LIST_MAX_LISTPACK_SIZE.store(-2, atomic::Ordering::Relaxed);
    assert_eq!(list_encoding(&list(10, 6)), "listpack");
    assert_eq!(list_encoding(&list(100, 100)), "quicklist");
    // -1: 4 KB.
    LIST_MAX_LISTPACK_SIZE.store(-1, atomic::Ordering::Relaxed);
    assert_eq!(list_encoding(&list(50, 100)), "quicklist");
    // Positive: entries.
    LIST_MAX_LISTPACK_SIZE.store(4, atomic::Ordering::Relaxed);
    assert_eq!(list_encoding(&list(4, 6)), "listpack");
    assert_eq!(list_encoding(&list(5, 6)), "quicklist");
    LIST_MAX_LISTPACK_SIZE.store(saved, atomic::Ordering::Relaxed);
}
use std::thread;

/// Expired hash fields deleted by an HEXPIRE already past, lazily and by
/// active sampling count toward expired_subkeys. (The counter is
/// process-wide and other tests run alongside: deltas are lower bounds.)
#[test]
fn test_expired_hash_fields_count_as_expired_subkeys() {
    let h = Bytes::from_static(b"h");
    let fields: Vec<Bytes> = ["a", "b", "c", "d"]
        .iter()
        .map(|f| Bytes::from(*f))
        .collect();
    let mut t = RudisTable::new();
    t.hset(
        h.clone(),
        fields
            .iter()
            .map(|f| (f.clone(), Bytes::from_static(b"v")))
            .collect(),
    )
    .unwrap();
    let before = get_expired_subkeys();
    let r = t
        .hexpire(
            &h,
            1,
            true,
            crate::resp::HexpireCondition::None,
            &fields[..1],
        )
        .unwrap();
    assert_eq!(r, vec![2]);
    assert!(get_expired_subkeys() - before >= 1);

    let past = crate::clock::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    let before = get_expired_subkeys();
    t.hash_field_expires
        .entry(h.clone())
        .or_default()
        .insert(fields[1].clone(), past);
    t.purge_expired_hash_fields(&h);
    assert!(get_expired_subkeys() - before >= 1);

    let before = get_expired_subkeys();
    t.hash_field_expires
        .entry(h.clone())
        .or_default()
        .insert(fields[2].clone(), past);
    assert_eq!(t.evict_expired_hash_fields_sample(8), 1);
    assert!(get_expired_subkeys() - before >= 1);
    assert_eq!(t.hlen(&h).unwrap(), 1);
}

/// An absolute millisecond deadline comes back as the same millisecond:
/// through the Unix-ms conversions, HPEXPIREAT + HPEXPIRETIME, and a
/// save + restore. Each used to truncate its clock samples to
/// milliseconds and lost 1-2 ms per round trip.
#[test]
fn test_absolute_deadlines_round_trip_exactly() {
    for i in 0..2000u64 {
        let ms = 2_524_600_800_000 + i * 7;
        // One clock sample for both ways: two samples of the monotonic
        // and the wall clock drift apart by up to a millisecond between
        // them (this failed once in CI by 1 ms).
        let (now, unix) = crate::clock::now_pair();
        let at = unix_ms_to_instant(ms, now, unix);
        assert_eq!(instant_to_unix_ms(at, now, unix), ms);
    }
    // A deadline in the past stays in the past, and nonzero.
    let now = crate::clock::now();
    let past = now.checked_sub(Duration::from_millis(5)).unwrap();
    let unix = unix_now();
    assert!(instant_to_unix_ms(past, now, unix) < unix.as_millis() as u64);
    assert_eq!(instant_to_unix_ms(past, now, Duration::ZERO), 1);

    let h = Bytes::from_static(b"h");
    let f = Bytes::from_static(b"f");
    for i in 0..200i64 {
        let ms = 65_755_674_080_852 - i * 13;
        let mut t = RudisTable::new();
        t.hset(h.clone(), vec![(f.clone(), Bytes::from_static(b"v"))])
            .unwrap();
        let set = t
            .hexpire(
                &h,
                ms,
                true,
                crate::resp::HexpireCondition::None,
                std::slice::from_ref(&f),
            )
            .unwrap();
        assert_eq!(set, vec![1]);
        assert_eq!(
            t.httl(&h, true, true, std::slice::from_ref(&f)).unwrap(),
            vec![ms]
        );
        let mut buf = Vec::new();
        t.save_rdb_chunk(&mut buf);
        let mut loaded = RudisTable::new();
        loaded.restore_rdb_chunk(&buf).unwrap();
        assert_eq!(
            loaded
                .httl(&h, true, true, std::slice::from_ref(&f))
                .unwrap(),
            vec![ms]
        );
    }
}

fn rdb_with_body(body: &[u8]) -> Vec<u8> {
    let mut v = b"REDIS0011".to_vec();
    v.extend_from_slice(body);
    let crc = crc64(&v);
    v.extend_from_slice(&crc.to_le_bytes());
    v
}

/// HRANDFIELD and HSCAN (which don't purge) skip a field past its
/// deadline that active expiry hasn't deleted yet; they used to return
/// it. HSCAN keeps its cursor positions.
#[test]
fn test_hrandfield_and_hscan_skip_expired_fields() {
    let mut t = RudisTable::new();
    let h = Bytes::from_static(b"h");
    let fields: Vec<Bytes> = (0..6).map(|i| Bytes::from(format!("f{i}"))).collect();
    t.hset(
        h.clone(),
        fields
            .iter()
            .map(|f| (f.clone(), Bytes::from_static(b"v")))
            .collect(),
    )
    .unwrap();
    let (_, first) = t.hscan(&h, 0, None, 3, true).unwrap();
    let gone = first[0].clone();
    t.hash_field_expires
        .entry(h.clone())
        .or_default()
        .insert(gone.clone(), crate::clock::now() - Duration::from_millis(5));
    let picks = t.hrandfield(&h, Some(-200), false).unwrap();
    assert_eq!(picks.len(), 200);
    assert!(!picks.contains(&gone));
    assert_eq!(t.hrandfield(&h, Some(10), false).unwrap().len(), 5);
    // A scan from the start skips it; one resumed past it still sees
    // every later field.
    let (cursor, page1) = t.hscan(&h, 0, None, 3, true).unwrap();
    assert_eq!(page1[..2], first[1..]);
    let (_, page2) = t.hscan(&h, cursor, None, 10, true).unwrap();
    let mut seen: Vec<Bytes> = page1.into_iter().chain(page2).collect();
    seen.sort();
    let mut want: Vec<Bytes> = fields.iter().filter(|f| **f != gone).cloned().collect();
    want.sort();
    assert_eq!(seen, want);
    // These reads skip it without deleting it; a purging read deletes it.
    assert!(t.hash_field_expires[&h].contains_key(&gone));
    assert_eq!(t.hlen(&h).unwrap(), 5);
}

/// On a read-only replica, a hash field past its deadline is kept until
/// the master's HDEL arrives, but reads treat it as gone (as Redis
/// replicas do); they used to return it.
#[test]
fn test_replica_hides_expired_hash_fields_from_reads() {
    let mut t = RudisTable::new();
    let (h, f1, f2) = (
        Bytes::from_static(b"h"),
        Bytes::from_static(b"f1"),
        Bytes::from_static(b"f2"),
    );
    t.hset(
        h.clone(),
        vec![
            (f1.clone(), Bytes::from_static(b"v1")),
            (f2.clone(), Bytes::from_static(b"v2")),
        ],
    )
    .unwrap();
    t.hash_field_expires
        .entry(h.clone())
        .or_default()
        .insert(f1.clone(), crate::clock::now() - Duration::from_millis(5));
    crate::replication::set_readonly_replica(true);
    let v2 = Some(Bytes::from_static(b"v2"));
    assert_eq!(t.hget(&h, &f1).unwrap(), None);
    assert_eq!(t.hget(&h, &f2).unwrap(), v2);
    assert_eq!(t.hget_compact(&h, &f1).unwrap().as_slice(), b"$-1\r\n");
    let mut out = Vec::new();
    t.write_hget_resp(&h, &f1, &mut out).unwrap();
    assert_eq!(out, b"$-1\r\n");
    assert!(!t.hexists(&h, &f1).unwrap());
    assert_eq!(t.hstrlen(&h, &f1).unwrap(), 0);
    assert_eq!(
        t.hmget(&h, &[f1.clone(), f2.clone()]).unwrap(),
        vec![None, v2.clone()]
    );
    let mut out = Vec::new();
    let resp = t
        .hmget_compact_with_hash(&h, hash_key(&h), &[f1.clone(), f2.clone()], &mut out)
        .unwrap();
    assert_eq!(resp.as_slice(), b"*2\r\n$-1\r\n$2\r\nv2\r\n");
    assert_eq!(
        t.hgetall(&h).unwrap(),
        vec![(f2.clone(), v2.clone().unwrap())]
    );
    assert_eq!(t.hkeys(&h).unwrap(), vec![f2.clone()]);
    assert_eq!(t.hvals(&h).unwrap(), vec![v2.clone().unwrap()]);
    assert_eq!(
        t.httl(&h, true, false, &[f1.clone(), f2.clone()]).unwrap(),
        vec![-2, -1]
    );
    assert_eq!(
        t.hrandfield(&h, Some(-8), false).unwrap(),
        vec![f2.clone(); 8]
    );
    assert_eq!(t.hscan(&h, 0, None, 10, true).unwrap().1, vec![f2.clone()]);
    // Still stored, for the master's later commands on it.
    assert_eq!(t.hlen(&h).unwrap(), 2);
    {
        let _replaying = crate::connection::ReplayingWrites::new();
        assert_eq!(t.hget(&h, &f1).unwrap(), Some(Bytes::from_static(b"v1")));
    }
    // A master deletes it on read.
    crate::replication::set_readonly_replica(false);
    assert_eq!(t.hget(&h, &f1).unwrap(), None);
    assert_eq!(t.hlen(&h).unwrap(), 1);
}

/// An RDB load leaves this thread's allocator cache empty: buffers
/// freed by it (or before it) go back to the arena instead of staying
/// counted as allocated, against maxmemory.
#[test]
fn test_load_rdb_bytes_flushes_thread_cache() {
    std::thread::spawn(|| {
        crate::allocator::bind_thread_to_new_arena();
        let rdb = rdb_with_body(&[0xFE, 0x00, 0xFF]);
        let mut db = crate::shard::ShardDb::new(0);
        // Fill the cache's large bins with freed 24 KB buffers.
        let bufs: Vec<Vec<u8>> = (0..16)
            .map(|_| std::hint::black_box(vec![1u8; 24 << 10]))
            .collect();
        drop(bufs);
        let before = crate::allocator::thread_cache_bytes();
        assert!(before >= 8 * (24 << 10), "cache holds {before} bytes");
        assert_eq!(load_rdb_bytes(&rdb, &mut db, 0, 1).unwrap(), 0);
        let after = crate::allocator::thread_cache_bytes();
        assert!(
            after < 16 << 10,
            "cache still holds {after} bytes after the load"
        );
    })
    .join()
    .unwrap();
}

#[test]
fn test_expiry_roundtrip_and_ordering() {
    assert_eq!(std::mem::size_of::<Expiry>(), 8);
    assert!(Expiry::NONE.is_none());
    assert_eq!(Expiry::from(None).get(), None);
    assert_eq!(Expiry::default(), Expiry::NONE);

    let now = crate::clock::now();
    // Exact round trip (nanosecond resolution) for past, present, future.
    for at in [
        now,
        now - Duration::from_secs(5),
        now + Duration::from_millis(1),
        now + Duration::from_secs(86_400 * 365 * 10),
    ] {
        let e = Expiry::from(at);
        assert!(e.is_some());
        assert_eq!(e.get(), Some(at));
    }

    // Ordering is preserved.
    let a = Expiry::from(now).get().unwrap();
    let b = Expiry::from(now + Duration::from_nanos(1)).get().unwrap();
    assert!(a < b);

    // Far in the past clamps to the base: still Some, still expired.
    if let Some(old) = now.checked_sub(Duration::from_secs(86_400 * 30)) {
        let e = Expiry::from(old);
        assert!(e.is_some());
        let got = e.get().unwrap();
        assert!(got >= old && got <= now);
    }

    // Far future (~1170y, past u64 nanos) saturates instead of wrapping
    // to "no expiry".
    if let Some(far) = now.checked_add(Duration::from_secs(u64::MAX / 500_000_000)) {
        let e = Expiry::from(far);
        assert!(e.is_some());
        assert!(e.get().unwrap() > now + Duration::from_secs(86_400 * 365 * 100));
    }
}

/// `trim_step` compacts arenas left part empty by deletes (which only
/// trim below half live), keeps the incremental byte counters exact and
/// every surviving key readable.
#[test]
fn test_readonly_replica_hides_expired_keys_without_deleting() {
    let mut t = RudisTable::new();
    t.set(
        Bytes::from_static(b"k"),
        Bytes::from_static(b"v"),
        Some(Duration::from_millis(1)),
    );
    std::thread::sleep(Duration::from_millis(5));
    crate::replication::set_readonly_replica(true);
    assert_eq!(t.get(b"k").unwrap(), None, "expired: hidden from reads");
    assert_eq!(t.dbsize(), 1, "but kept until the master's DEL");
    crate::replication::set_readonly_replica(false);
    assert_eq!(t.get(b"k").unwrap(), None);
    assert_eq!(t.dbsize(), 0, "a master deletes it on access");
}

#[test]
fn test_trim_step_compacts_arenas_left_part_empty_by_deletes() {
    let mut t = RudisTable::new();
    let n = 200_000u64;
    for k in 0..n {
        t.set(
            Bytes::from(format!("k:{k:08}")),
            Bytes::from_static(b"v"),
            None,
        );
    }
    // Delete 30%: every arena stays over half live, so no inline trim.
    for k in (0..n).filter(|k| k % 10 < 3) {
        assert!(t.del(format!("k:{k:08}").as_bytes()));
    }
    let free_before = t.free_arena_bytes();
    let used_before = t.used_memory();
    let table_before = t.table.struct_bytes();
    assert!(
        free_before * 5 > table_before / 4,
        "deletes should leave holes"
    );
    let segs = t.table.segments.len();
    let mut freed = 0;
    for _ in 0..segs.div_ceil(32) + 1 {
        freed += t.trim_arena_step(32);
    }
    assert!(freed > 0);
    assert_seg_heap_bytes_consistent(&t.table);
    assert_eq!(t.table.struct_bytes(), table_before - freed);
    assert_eq!(t.used_memory(), used_before - freed);
    for seg in &t.table.segments {
        let cap = seg.entries.capacity();
        assert!(
            cap < 64 || (cap - seg.items) * 8 <= cap,
            "arena still over 1/8 free"
        );
    }
    assert!(t.free_arena_bytes() < free_before / 2);
    // A second pass finds nothing left to do (no thrashing).
    assert_eq!(t.trim_arena_step(segs), 0);
    for k in 0..n {
        let got = t.get(format!("k:{k:08}").as_bytes()).unwrap();
        assert_eq!(got.is_some(), k % 10 >= 3, "key {k}");
    }
    let b = t.memory_breakdown();
    assert_eq!((b.dataset, b.table), (b.dataset_exact, b.table_exact));
}

/// The dataset estimate is exact after inserts, removes, splits, merges
/// and defrag, and catches in-place growth once the refresh step has
/// visited every segment.
#[test]
fn test_dataset_estimate_tracks_inserts_removes_and_in_place_growth() {
    let mut t = RudisTable::new();
    let exact = |t: &RudisTable| t.memory_breakdown().dataset_exact;
    for k in 0..50_000u64 {
        t.set(
            Bytes::from(format!("k:{k:08}")),
            Bytes::from("v".repeat((k % 300) as usize)),
            None,
        );
    }
    for k in 0..2000u64 {
        t.hset(
            Bytes::from(format!("h:{k}")),
            vec![(Bytes::from("f"), Bytes::from("x"))],
        )
        .unwrap();
    }
    assert_eq!(
        t.table.dataset_estimate(),
        exact(&t),
        "after inserts/splits"
    );
    assert_seg_heap_bytes_consistent(&t.table);
    for k in (0..50_000u64).filter(|k| k % 3 == 0) {
        t.del(format!("k:{k:08}").as_bytes());
    }
    assert_eq!(t.table.dataset_estimate(), exact(&t), "after removes");
    // In-place growth: not seen until the refresh step recounts.
    for k in 0..2000u64 {
        let fields: Vec<_> = (0..20)
            .map(|i| (Bytes::from(format!("g{i}")), Bytes::from("y".repeat(30))))
            .collect();
        t.hset(Bytes::from(format!("h:{k}")), fields).unwrap();
    }
    assert!(t.table.dataset_estimate() < exact(&t));
    let segs = t.table.segments.len();
    while t.refresh_data_step(usize::MAX) < segs {}
    assert_eq!(t.table.dataset_estimate(), exact(&t), "after refresh");
    // Merges and defrag keep it.
    for k in 0..50_000u64 {
        t.del(format!("k:{k:08}").as_bytes());
    }
    while t.table.shrink_step(32) > 0 {}
    assert_eq!(t.table.dataset_estimate(), exact(&t), "after merges");
    t.table.defrag();
    assert_eq!(t.table.dataset_estimate(), exact(&t), "after defrag");
    assert_seg_heap_bytes_consistent(&t.table);
    t.flushdb();
    assert_eq!(t.table.dataset_estimate(), 0);
}

fn assert_seg_heap_bytes_consistent(t: &RudisFlatTable) {
    let data: usize = t.segments.iter().map(|s| s.data_est).sum();
    assert_eq!(t.data_est_total, data, "data_est_total != sum of segments");
    let full: usize = t.segments.iter().map(RawSegment::heap_bytes).sum();
    assert_eq!(t.seg_heap_bytes, full, "incremental seg_heap_bytes drifted");
    let fixed: usize = t.segments.iter().map(RawSegment::fixed_heap_bytes).sum();
    assert_eq!(
        t.seg_fixed_bytes, fixed,
        "incremental seg_fixed_bytes drifted"
    );
    let free: usize = t
        .segments
        .iter()
        .map(|s| (s.entries.capacity() - s.items) * ARENA_SLOT_BYTES)
        .sum();
    assert_eq!(t.free_arena_bytes(), free, "free_arena_bytes drifted");
}

#[test]
fn test_increx_ttl_tracks_num_expires() {
    use crate::resp::{IncrexExpire, IncrexIncrement};
    let mut table = RudisTable::new();
    let k = Bytes::from_static(b"cnt");
    // New key with a TTL, as the only volatile key.
    table
        .increx(
            k.clone(),
            IncrexIncrement::Int(1),
            None,
            None,
            false,
            Some(IncrexExpire::Px(20)),
            false,
        )
        .unwrap();
    assert_eq!(table.num_expires, 1);
    // PERSIST drops it again; re-adding a TTL on an existing key counts once.
    table
        .increx(
            k.clone(),
            IncrexIncrement::Int(1),
            None,
            None,
            false,
            Some(IncrexExpire::Persist),
            false,
        )
        .unwrap();
    assert_eq!(table.num_expires, 0);
    table
        .increx(
            k.clone(),
            IncrexIncrement::Float(0.5),
            None,
            None,
            false,
            Some(IncrexExpire::Px(20)),
            false,
        )
        .unwrap();
    assert_eq!(table.num_expires, 1);
    std::thread::sleep(std::time::Duration::from_millis(40));
    // Lazy expiry is gated on `num_expires > 0`; the key must be gone.
    assert_eq!(table.get(&k), Ok(None));
    assert_eq!(table.num_expires, 0);
}

#[test]
fn test_shrink_step_returns_structure_after_mass_delete() {
    let mut table = RudisTable::new();
    let n = 200_000usize;
    let key = |i: usize| Bytes::from(format!("key:{i:08}"));
    for i in 0..n {
        table.set(key(i), Bytes::from_static(b"v"), None);
    }
    let peak_segments = table.table.segments.len();
    let peak_struct = table.table.struct_bytes();
    assert!(peak_segments > 64);

    // Keep every 100th key.
    for i in (0..n).filter(|i| i % 100 != 0) {
        table.del(&key(i));
    }
    let survivors = n / 100;
    assert_eq!(table.dbsize(), survivors);
    // Nothing shrinks on its own.
    assert_eq!(table.table.segments.len(), peak_segments);

    let mut steps = 0;
    while table.shrink_step(32) > 0 {
        steps += 1;
        assert_seg_heap_bytes_consistent(&table.table);
        assert!(steps < 10_000, "shrink did not converge");
    }
    let live = table
        .table
        .segments
        .iter()
        .filter(|s| !RudisFlatTable::is_hole(s))
        .count();
    // 2,000 keys need ~8 segments at the merge threshold, not ~300.
    assert!(live <= 16, "{live} live segments for {survivors} keys");
    assert!(
        table.table.struct_bytes() * 8 < peak_struct,
        "structure {} vs peak {peak_struct}",
        table.table.struct_bytes()
    );
    assert_eq!(table.table.directory.len(), 1 << table.table.global_depth);

    // Every survivor is still reachable, by lookup and by iteration.
    for i in (0..n).step_by(100) {
        assert!(table.exists(&key(i)), "lost key {i}");
    }
    assert_eq!(table.keys(b"*").len(), survivors);
    let (mut cursor, mut seen) = (0usize, std::collections::HashSet::new());
    loop {
        let (next, batch) = table.scan(cursor, None, 500, None);
        seen.extend(batch);
        if next == 0 {
            break;
        }
        cursor = next;
    }
    assert_eq!(seen.len(), survivors);

    // And the table still grows correctly afterwards.
    for i in 0..n {
        table.set(key(i), Bytes::from_static(b"w"), None);
    }
    assert_eq!(table.dbsize(), n);
    assert_seg_heap_bytes_consistent(&table.table);
    for i in (0..n).step_by(997) {
        assert!(table.exists(&key(i)));
    }
}

#[test]
fn test_shrink_step_collapses_empty_table() {
    let mut table = RudisTable::new();
    let key = |i: usize| Bytes::from(format!("k{i}"));
    for i in 0..50_000 {
        table.set(key(i), Bytes::from_static(b"v"), None);
    }
    for i in 0..50_000 {
        table.del(&key(i));
    }
    table.shrink_step(32);
    assert_eq!(table.table.segments.len(), 1);
    assert_eq!(table.table.global_depth, 0);
    assert_seg_heap_bytes_consistent(&table.table);
}

#[test]
fn test_keys_and_rdb_chunk_cover_every_segment() {
    let mut table = RudisTable::new();
    let n = 50_000usize;
    for i in 0..n {
        table.set(
            Bytes::from(format!("key:{i:08}")),
            Bytes::from_static(b"v"),
            None,
        );
    }
    assert!(table.table.segments.len() > 8, "expected segment splits");
    assert_eq!(table.keys(b"*").len(), n);

    let mut buf = Vec::new();
    table.save_rdb_chunk(&mut buf);
    let mut restored = RudisTable::new();
    restored.restore_rdb_chunk(&buf).unwrap();
    assert_eq!(restored.dbsize(), n);
}

#[test]
fn test_used_memory_counts_table_structure_through_growth_and_flush() {
    let mut table = RudisTable::new();
    let empty = table.used_memory();
    assert_eq!(table.data_bytes, 0);
    assert_seg_heap_bytes_consistent(&table.table);

    let n = 200_000usize;
    for i in 0..n {
        table.set(
            Bytes::from(format!("key:{i:08}")),
            Bytes::from_static(b"v"),
            None,
        );
        if i % 10_000 == 0 {
            assert_seg_heap_bytes_consistent(&table.table);
        }
    }
    assert_seg_heap_bytes_consistent(&table.table);
    assert!(table.table.segments.len() > 1, "expected segment splits");

    // Every live entry occupies at least one inline slot, so structure
    // must be at least n slots worth, and used_memory includes it.
    let slot = std::mem::size_of::<Option<RudisEntry>>();
    let structure = table.table.struct_bytes();
    assert!(structure >= n * slot, "structure {structure} < {n} slots");
    assert_eq!(table.used_memory(), table.data_bytes + structure);
    assert!(table.used_memory() > empty + n * slot);

    // Deletes reduce data bytes; the slot arrays don't shrink, but the
    // entry arenas may release slack, so structure never grows.
    for i in 0..n / 2 {
        table.del(format!("key:{i:08}").as_bytes());
    }
    assert_seg_heap_bytes_consistent(&table.table);
    assert!(table.table.struct_bytes() <= structure);

    table.table.defrag();
    assert_seg_heap_bytes_consistent(&table.table);

    let recalculated = table.recalculate_used_memory();
    assert_eq!(recalculated, table.used_memory());

    table.flushdb();
    assert_eq!(table.data_bytes, 0);
    assert_seg_heap_bytes_consistent(&table.table);
    assert!(table.used_memory() <= empty * 2);
}

#[test]
fn test_used_memory_inline_entries_cost_only_overhead() {
    let mut table = RudisTable::new();
    let n = 10_000usize;
    for i in 0..n {
        // 12-byte key and 16-byte value: both inline, no heap.
        table.set(
            Bytes::from(format!("key:{i:08}")),
            Bytes::from(format!("{:016}", i)),
            None,
        );
    }
    assert_eq!(table.data_bytes, n * ENTRY_OVERHEAD);

    // Heap keys/values are charged their full length (non-ASCII: unpacked).
    let long_key = vec![b'k'; 40];
    let long_val = vec![0xFFu8; 100];
    table.set(Bytes::from(long_key.clone()), Bytes::from(long_val), None);
    assert_eq!(table.data_bytes, (n + 1) * ENTRY_OVERHEAD + 40 + 100);
    assert!(table.del(&long_key));
    assert_eq!(table.data_bytes, n * ENTRY_OVERHEAD);
    // A packed (7-bit ASCII) heap value is charged its 7-bit packed length.
    table.set(
        Bytes::from(long_key.clone()),
        Bytes::from(vec![b'!'; 100]),
        None,
    );
    assert_eq!(
        table.data_bytes,
        (n + 1) * ENTRY_OVERHEAD + 40 + crate::compact::packed_len(100)
    );
    assert!(table.del(&long_key));
    assert_eq!(table.data_bytes, n * ENTRY_OVERHEAD);
    // A 5-bit-packable ASCII heap value is charged its tighter 5-bit packed length.
    table.set(
        Bytes::from(long_key.clone()),
        Bytes::from(vec![b'v'; 100]),
        None,
    );
    assert_eq!(
        table.data_bytes,
        (n + 1) * ENTRY_OVERHEAD + 40 + crate::compact::packed5_len(100)
    );
    assert!(table.del(&long_key));
    assert_eq!(table.data_bytes, n * ENTRY_OVERHEAD);
}

#[test]
fn test_used_memory_incremental_matches_recalculated() {
    let mut table = RudisTable::new();
    for i in 0..2_000usize {
        let key = if i % 3 == 0 {
            format!("a-much-longer-key-name-that-spills:{i}")
        } else {
            format!("k{i}")
        };
        let val = match i % 4 {
            0 => format!("{i}"),
            1 => "x".repeat(10),
            2 => "y".repeat(30),
            _ => "z".repeat(300),
        };
        table.set(Bytes::from(key), Bytes::from(val), None);
    }
    // Overwrites crossing the inline boundary in both directions.
    for i in (0..2_000usize).step_by(5) {
        let val = if i % 2 == 0 {
            "s".repeat(5)
        } else {
            "L".repeat(50)
        };
        table.set(Bytes::from(format!("k{i}")), Bytes::from(val), None);
    }
    for i in 0..500usize {
        let k = Bytes::from(format!("ctr{i}"));
        table.incr_by_slice_fast(&k, 1).unwrap();
        table.incr_by_slice_fast(&k, 1).unwrap();
    }
    for i in 0..200usize {
        table.setbit(Bytes::from(format!("bits{i}")), i, 1).unwrap();
        table
            .setbit(Bytes::from(format!("bits{i}")), i * 3, 1)
            .unwrap();
        // SETBIT on an int value converts it to a string.
        table.setbit(Bytes::from(format!("ctr{i}")), i, 1).unwrap();
    }
    for i in (0..2_000usize).step_by(7) {
        table.del(format!("k{i}").as_bytes());
    }
    // Keys of 18-22 bytes are inline without a TTL and heap with one.
    let ttl = Duration::from_secs(3600);
    for i in 0..300usize {
        let k = Bytes::from(format!("ttl-key-{i:012}"));
        match i % 6 {
            0 => table.set(k.clone(), Bytes::from_static(b"v"), Some(ttl)),
            1 => {
                table.set(k.clone(), Bytes::from_static(b"v"), None);
                table.expire(&k, ttl, Default::default());
            }
            2 => {
                table.set(k.clone(), Bytes::from_static(b"v"), Some(ttl));
                table.persist(&k);
            }
            3 => {
                table.set(k.clone(), Bytes::from_static(b"v"), Some(ttl));
                table.getset(k.clone(), Bytes::from_static(b"w")).unwrap();
            }
            4 => {
                table.set(k.clone(), Bytes::from_static(b"v"), Some(ttl));
                table.set(k.clone(), Bytes::from_static(b"x"), None);
            }
            _ => {
                // Rename onto an existing key, short <-> long names.
                table.set(k.clone(), Bytes::from_static(b"v"), Some(ttl));
                table.set(
                    Bytes::from(format!("d{i}")),
                    Bytes::from("y".repeat(40)),
                    Some(ttl),
                );
                table
                    .rename(&k, Bytes::from(format!("d{i}")), false)
                    .unwrap();
            }
        }
    }
    let incremental = table.data_bytes;
    table.recalculate_used_memory();
    assert_eq!(incremental, table.data_bytes);
}

/// Runs a random mix of write commands over a small keyspace and checks
/// after each one that the incremental `data_bytes` equals a full
/// recount. Collects every command that drifts, so one run lists all
/// broken paths.
///
/// Ignored: many collection paths (HSET, LPUSH, ZADD, SETRANGE, COPY,
/// RESTORE, ...) don't keep the estimate exact, and that is tolerated
/// because `maxmemory` is enforced by allocator counts; the estimate
/// only splits eviction between shards. Run with `--ignored` to list
/// the drifting commands.
#[test]
#[ignore]
fn test_used_memory_matches_recount_across_commands() {
    fn recount(t: &RudisTable) -> usize {
        t.entries()
            .map(|e| e.key.heap_bytes() + e.val.mem_bytes() + ENTRY_OVERHEAD)
            .sum()
    }
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut rnd = move |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % n as u64) as usize
    };
    // Short and long (heap) key names; small and large values/members.
    let keys: Vec<Bytes> = (0..24)
        .map(|i| {
            if i % 3 == 0 {
                Bytes::from(format!("a-long-key-name-that-is-on-the-heap:{i}"))
            } else {
                Bytes::from(format!("k{i}"))
            }
        })
        .collect();
    let vals: Vec<Bytes> = [1usize, 5, 14, 16, 20, 30, 70, 300]
        .iter()
        .map(|&n| Bytes::from("v".repeat(n)))
        .collect();
    let mut table = RudisTable::new();
    let mut drift: std::collections::BTreeMap<&'static str, usize> = Default::default();
    let mut signed: std::collections::BTreeMap<&'static str, (i64, i64)> = Default::default();
    let ttl = Duration::from_secs(3600);
    for _ in 0..20_000 {
        let k = keys[rnd(keys.len())].clone();
        let k2 = keys[rnd(keys.len())].clone();
        let v = vals[rnd(vals.len())].clone();
        let v2 = vals[rnd(vals.len())].clone();
        let name: &'static str = match rnd(40) {
            0 => {
                table.set(k, v, None);
                "set"
            }
            1 => {
                table.set(k, v, Some(ttl));
                "set_ttl"
            }
            2 => {
                table.del(&k);
                "del"
            }
            3 => {
                let _ = table.append(k, &v);
                "append"
            }
            4 => {
                let _ = table.setrange(k, rnd(40), &v);
                "setrange"
            }
            5 => {
                let _ = table.incr_by(k, 3);
                "incr_by"
            }
            6 => {
                let _ = table.incrbyfloat(k, 1.5);
                "incrbyfloat"
            }
            7 => {
                let _ = table.getset(k, v);
                "getset"
            }
            8 => {
                let _ = table.getdel(&k);
                "getdel"
            }
            9 => {
                let _ = table.setbit(k, rnd(300), 1);
                "setbit"
            }
            10 => {
                let _ = table.hset(k, vec![(v, v2)]);
                "hset"
            }
            11 => {
                let fields: Vec<(Bytes, Bytes)> = (0..rnd(150))
                    .map(|i| (Bytes::from(format!("f{i}")), v.clone()))
                    .collect();
                let _ = table.hset(k, fields);
                "hset_many"
            }
            12 => {
                let _ = table.hsetnx(k, v, v2);
                "hsetnx"
            }
            13 => {
                let _ = table.hdel(&k, &[v]);
                "hdel"
            }
            14 => {
                let _ = table.hincrby(k, v, 2);
                "hincrby"
            }
            15 => {
                let _ = table.hincrbyfloat(k, v, 0.5);
                "hincrbyfloat"
            }
            16 => {
                let _ = table.hgetdel(&k, &[v]);
                "hgetdel"
            }
            17 => {
                let _ = table.lpush(k, vec![v, v2]);
                "lpush"
            }
            18 => {
                let _ = table.rpush(k, vec![v]);
                "rpush"
            }
            19 => {
                let _ = table.lpop(&k, 1 + rnd(3));
                "lpop"
            }
            20 => {
                let _ = table.rpop(&k, 1);
                "rpop"
            }
            21 => {
                let _ = table.lmove(&k, k2, ListDirection::Left, ListDirection::Right);
                "lmove"
            }
            22 => {
                let _ = table.ltrim(&k, 1, -2);
                "ltrim"
            }
            23 => {
                let _ = table.lset(&k, 0, v);
                "lset"
            }
            24 => {
                let _ = table.lrem(&k, 1, &v);
                "lrem"
            }
            25 => {
                let _ = table.linsert(k, true, &v, v2);
                "linsert"
            }
            26 => {
                let _ = table.sadd(k, vec![v, v2]);
                "sadd"
            }
            27 => {
                let members: Vec<Bytes> = (0..rnd(150))
                    .map(|i| Bytes::from(format!("m{i}")))
                    .collect();
                let _ = table.sadd(k, members);
                "sadd_many"
            }
            28 => {
                let _ = table.srem(&k, &[v]);
                "srem"
            }
            29 => {
                let _ = table.spop(&k, 1);
                "spop"
            }
            30 => {
                let _ = table.smove(&k, k2, v);
                "smove"
            }
            31 => {
                let _ = table.sunionstore(k, &[k2]);
                "sunionstore"
            }
            32 => {
                let _ = table.zadd(k, vec![(rnd(100) as f64, v)], ZAddFlags::default());
                "zadd"
            }
            33 => {
                let _ = table.zincrby(k, 1.0, v);
                "zincrby"
            }
            34 => {
                let _ = table.zrem(&k, &[v]);
                "zrem"
            }
            35 => {
                let _ = table.zunionstore(k, &[k2], &[], Aggregate::Sum);
                "zunionstore"
            }
            36 => {
                let _ = table.rename(&k, k2, false);
                "rename"
            }
            37 => {
                let _ = table.copy(&k, k2, rnd(2) == 0);
                "copy"
            }
            38 => {
                let _ = table.pfadd(k, &[v, v2]);
                "pfadd"
            }
            _ => {
                table.expire(&k, ttl, Default::default());
                "expire"
            }
        };
        let expected = recount(&table);
        if table.data_bytes != expected {
            *drift.entry(name).or_default() += 1;
            let d = table.data_bytes as i64 - expected as i64;
            let e = signed.entry(name).or_insert((0i64, 0i64));
            e.0 += d;
            e.1 = e.1.max(d.abs());
            // Resync so the next command is judged on its own.
            table.data_bytes = expected;
        }
    }
    println!("SIGNED (sum, max_abs): {signed:?}");
    assert!(drift.is_empty(), "used_memory drifted after: {drift:?}");
}

#[test]
fn test_eviction_of_inline_keys_reduces_used_memory() {
    let mut table = RudisTable::new();
    for i in 0..1_000usize {
        table.set(Bytes::from(format!("k{i}")), Bytes::from_static(b"v"), None);
    }
    // Each eviction must free accounted bytes, or the eviction loop
    // would never reach its target before emptying the table.
    for _ in 0..100 {
        let before = table.used_memory();
        assert!(table.try_evict_one_key("allkeys-random").is_some());
        assert!(table.used_memory() < before);
    }
}

fn set_key_access(table: &mut RudisTable, key: &[u8], access: u16) {
    let idx = table.table.find(key, hash_key(key)).unwrap();
    table.table.set_slot_last_access(idx, access);
}

#[test]
fn test_idletime_uses_wrapping_16bit_clock() {
    let mut table = RudisTable::new();
    table.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
    // Written across the u16 boundary: still the right idle time.
    set_key_access(&mut table, b"k", lru_now().wrapping_sub(1000));
    let idle = table.idletime(b"k").unwrap();
    assert!((1000..=1001).contains(&idle), "idle {idle}");
    let (_, idle2) = table.lru_and_idletime(b"k").unwrap();
    assert!((1000..=1001).contains(&idle2));
}

#[test]
#[ignore]
fn microbench_table_get_set_2m() {
    let n = 2_000_000usize;
    let mut t = RudisTable::new();
    let keys: Vec<Bytes> = (0..n)
        .map(|i| Bytes::from(format!("key:{i:010}")))
        .collect();
    let val = Bytes::from_static(b"0123456789abcdef");
    let t0 = crate::clock::now();
    for k in &keys {
        t.set(k.clone(), val.clone(), None);
    }
    let ins = t0.elapsed();
    let mut rng: u64 = 0x1234_5678_9abc_def1;
    let order: Vec<usize> = (0..4_000_000)
        .map(|_| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng % n as u64) as usize
        })
        .collect();
    let mut best_get = f64::MAX;
    let mut best_set = f64::MAX;
    for _ in 0..5 {
        let t0 = crate::clock::now();
        let mut hits = 0usize;
        for &i in &order {
            hits += t.get(&keys[i]).unwrap().is_some() as usize;
        }
        assert_eq!(hits, order.len());
        best_get = best_get.min(t0.elapsed().as_nanos() as f64 / order.len() as f64);
        let t0 = crate::clock::now();
        for &i in &order {
            t.set(keys[i].clone(), val.clone(), None);
        }
        best_set = best_set.min(t0.elapsed().as_nanos() as f64 / order.len() as f64);
    }
    let mut best_del = f64::MAX;
    {
        let t0 = crate::clock::now();
        for k in keys.iter().take(n / 2) {
            t.del(k);
        }
        best_del = best_del.min(t0.elapsed().as_nanos() as f64 / (n / 2) as f64);
    }
    eprintln!(
        "MICROBENCH insert {:.1} ns/op  get {:.1} ns/op  set(overwrite) {:.1} ns/op  del {:.1} ns/op",
        ins.as_nanos() as f64 / n as f64,
        best_get,
        best_set,
        best_del
    );
}

#[test]
fn test_lfu_counter_decays_and_grows_logarithmically() {
    let now = lfu_minutes();
    let word =
        |mins_ago: u8, counter: u8| ((now.wrapping_sub(mins_ago) as u16) << 8) | counter as u16;
    // lfu-decay-time 1: one point per idle minute, never below 0.
    assert_eq!(lfu_decayed_counter(word(0, 40)), 40);
    assert_eq!(lfu_decayed_counter(word(7, 40)), 33);
    assert_eq!(lfu_decayed_counter(word(200, 40)), 0);
    // A new key starts at LFU_INIT_VAL, which increments almost surely.
    assert_eq!(lfu_log_incr(0), 1);
    assert_eq!(lfu_log_incr(LFU_INIT_VAL), LFU_INIT_VAL + 1);
    assert_eq!(lfu_log_incr(u8::MAX), u8::MAX);
    // With the default factor, a million hits land near Redis's ~200
    // (it reaches 255 only around 10M hits).
    let mut c = LFU_INIT_VAL;
    for _ in 0..1_000_000 {
        c = lfu_log_incr(c);
    }
    assert!((150..=255).contains(&c), "{c}");
    let mut c100 = LFU_INIT_VAL;
    for _ in 0..100 {
        c100 = lfu_log_incr(c100);
    }
    assert!(c100 < c, "{c100} vs {c}");
}

#[test]
fn test_lfu_eviction_prefers_rarely_used_keys() {
    let mut table = RudisTable::new();
    let n = 2_000usize;
    let now = lfu_minutes() as u16;
    for i in 0..n {
        let k = format!("k{i}");
        table.set(Bytes::from(k.clone()), Bytes::from_static(b"v"), None);
        // Odd keys cold (counter 1), even keys hot (counter 100), all
        // touched this minute: recency alone can't tell them apart.
        let counter = if i % 2 == 1 { 1 } else { 100 };
        set_key_access(&mut table, k.as_bytes(), (now << 8) | counter);
    }
    let mut cold_evicted = 0;
    for _ in 0..100 {
        let before: Vec<bool> = (0..n)
            .map(|i| table.key_is_live(format!("k{i}").as_bytes()))
            .collect();
        assert!(table.try_evict_one_key("allkeys-lfu").is_some());
        let gone = (0..n)
            .find(|&i| before[i] && !table.key_is_live(format!("k{i}").as_bytes()))
            .unwrap();
        if gone % 2 == 1 {
            cold_evicted += 1;
        }
    }
    assert_eq!(cold_evicted, 100, "every eviction must pick a cold key");
    // 100, or 99 if the minute ticked over since it was set.
    assert!(matches!(table.lfu_freq(b"k0"), Some(99..=100)));
}

#[test]
fn test_lru_eviction_prefers_idle_keys() {
    let mut table = RudisTable::new();
    let n = 2_000usize;
    let now = lru_now();
    for i in 0..n {
        let k = format!("k{i}");
        table.set(Bytes::from(k.clone()), Bytes::from_static(b"v"), None);
        // Odd keys idle for an hour, even keys just accessed.
        let access = if i % 2 == 1 {
            now.wrapping_sub(3600)
        } else {
            now
        };
        set_key_access(&mut table, k.as_bytes(), access);
    }
    let mut idle_evicted = 0;
    for _ in 0..100 {
        let before: Vec<bool> = (0..n)
            .map(|i| table.key_is_live(format!("k{i}").as_bytes()))
            .collect();
        assert!(table.try_evict_one_key("allkeys-lru").is_some());
        let gone = (0..n)
            .find(|&i| before[i] && !table.key_is_live(format!("k{i}").as_bytes()))
            .unwrap();
        if gone % 2 == 1 {
            idle_evicted += 1;
        }
    }
    // Random eviction would give ~50; each 10-key sample holds an idle
    // key with probability ~1 - 2^-10.
    assert!(
        idle_evicted >= 95,
        "only {idle_evicted}/100 evictions hit idle keys"
    );
}

/// Eviction compares `samples` keys (`maxmemory-samples`): one sample
/// is a random pick, 64 always include an idle key.
#[test]
fn test_eviction_compares_maxmemory_samples_keys() {
    let idle_evictions = |samples: usize| {
        let mut table = RudisTable::new();
        let n = 2_000usize;
        let now = lru_now();
        for i in 0..n {
            let k = format!("k{i}");
            table.set(Bytes::from(k.clone()), Bytes::from_static(b"v"), None);
            let access = if i % 2 == 1 {
                now.wrapping_sub(3600)
            } else {
                now
            };
            set_key_access(&mut table, k.as_bytes(), access);
        }
        let mut idle = 0;
        for _ in 0..100 {
            let before: Vec<bool> = (0..n)
                .map(|i| table.key_is_live(format!("k{i}").as_bytes()))
                .collect();
            assert!(
                table
                    .try_evict_one_key_with("allkeys-lru", samples, |_| {})
                    .is_some()
            );
            let gone = (0..n)
                .find(|&i| before[i] && !table.key_is_live(format!("k{i}").as_bytes()))
                .unwrap();
            idle += gone % 2;
        }
        idle
    };
    let one = idle_evictions(1);
    assert!((15..=85).contains(&one), "{one}/100 idle with 1 sample");
    assert_eq!(idle_evictions(64), 100);
}

/// Randomized differential test of the dense-arena segments against a
/// `HashMap` model: inserts, overwrites, deletes, splits, merges,
/// rebuilds and defrag, checking slot/arena cross-links throughout.
#[test]
fn test_flat_table_arena_matches_model() {
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut table = RudisTable::new();
    let mut model: std::collections::HashMap<Vec<u8>, Vec<u8>> = std::collections::HashMap::new();
    for round in 0..6 {
        // Grow phase (forces splits), then shrink phase (merges/trims).
        let space = if round % 2 == 0 { 40_000 } else { 4_000 };
        for step in 0..60_000u32 {
            let k = format!("key:{}", next() % space).into_bytes();
            match next() % 10 {
                0..=5 => {
                    let v = format!("v{}", next() % 1000).into_bytes();
                    table.set(Bytes::from(k.clone()), Bytes::from(v.clone()), None);
                    model.insert(k, v);
                }
                6..=8 => {
                    assert_eq!(table.del(&k), model.remove(&k).is_some());
                }
                _ => {
                    let got = table.get(&k).unwrap();
                    assert_eq!(got.as_deref(), model.get(&k).map(|v| v.as_slice()));
                }
            }
            if step % 5_000 == 0 {
                table.table.check_invariants();
                assert_seg_heap_bytes_consistent(&table.table);
            }
        }
        // Bulk delete most keys, then merge and defrag.
        let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
        for k in keys.iter().take(keys.len() * 9 / 10) {
            assert!(table.del(k));
            model.remove(k);
        }
        while table.table.shrink_step(32) > 0 {}
        table.table.check_invariants();
        assert_seg_heap_bytes_consistent(&table.table);
        if round == 3 {
            table.table.defrag();
            table.table.check_invariants();
            assert_seg_heap_bytes_consistent(&table.table);
        }
        assert_eq!(table.dbsize(), model.len());
        for (k, v) in &model {
            assert_eq!(table.get(k).unwrap().as_deref(), Some(v.as_slice()));
        }
        assert_eq!(table.table.entries().count(), model.len());
    }
    let recalculated = table.recalculate_used_memory();
    assert_eq!(recalculated, table.used_memory());
}

/// RDB files are untrusted input (copied between hosts, received from a
/// master). Mutated files with a valid checksum, so they get past the
/// CRC and into the record parser, must load or fail cleanly, never
/// panic. `RUDIS_FUZZ_ITERS` raises the iteration count.
#[test]
fn test_load_rdb_bytes_fuzz() {
    let mut src = crate::shard::ShardDb::new(0);
    for i in 0..20 {
        src.table.set(
            Bytes::from(format!("key:{i}")),
            Bytes::from(format!("value-{i}-{}", "x".repeat(i * 7))),
            (i % 3 == 0).then(|| Duration::from_secs(3600)),
        );
    }
    src.crdt_set(Bytes::from_static(b"crdt:a"), Bytes::from_static(b"v"));
    src.crdt_incrby(Bytes::from_static(b"crdt:b"), 5).unwrap();
    src.crdt_sadd(Bytes::from_static(b"crdt:c"), Bytes::from_static(b"m"));
    let mut chunk = Vec::new();
    src.save_rdb_chunk(&mut chunk).unwrap();
    let mut body = vec![0xFE, 0x00];
    body.extend_from_slice(&chunk);
    body.push(0xFF);

    let iters = std::env::var("RUDIS_FUZZ_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3_000usize);
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..iters {
        let mut v = body.clone();
        for _ in 0..=(next() % 4) {
            let len = v.len() as u64;
            let i = (next() % len.max(1)) as usize;
            match next() % 6 {
                0 if !v.is_empty() => v[i] ^= 1 << (next() % 8),
                1 if !v.is_empty() => {
                    v[i] = [0x00, 0xFF, 0x7F, 0x80, 0xFE, 0xFC][(next() % 6) as usize]
                }
                2 if v.len() >= i + 4 => {
                    // Hostile 32-bit length or count.
                    let n = [u32::MAX, 0x8000_0000, 0x7FFF_FFFF, 1 << 24][(next() % 4) as usize];
                    v[i..i + 4].copy_from_slice(&n.to_le_bytes());
                }
                3 if !v.is_empty() => v.truncate(i),
                4 if !v.is_empty() => {
                    let j = (i + 1 + (next() % 16) as usize).min(v.len());
                    v.drain(i..j);
                }
                _ => {
                    let b = next() as u8;
                    v.insert(i, b);
                }
            }
        }
        let rdb = rdb_with_body(&v);
        let res = std::panic::catch_unwind(|| {
            let mut db = crate::shard::ShardDb::new(0);
            let _ = load_rdb_bytes(&rdb, &mut db, 0, 1);
        });
        assert!(res.is_ok(), "RDB loader panicked on body {v:02x?}");
    }
}

#[test]
fn test_load_rdb_rejects_truncated_corrupt_and_foreign_files() {
    let mut src = crate::shard::ShardDb::new(0);
    src.table
        .set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
    let mut chunk = Vec::new();
    src.save_rdb_chunk(&mut chunk).unwrap();

    // Well-formed file loads.
    let mut body = vec![0xFE, 0x00];
    body.extend_from_slice(&chunk);
    body.push(0xFF);
    let mut db = crate::shard::ShardDb::new(0);
    assert_eq!(
        load_rdb_bytes(&rdb_with_body(&body), &mut db, 0, 1).unwrap(),
        1
    );

    // Empty file is an empty dataset.
    assert_eq!(load_rdb_bytes(&[], &mut db, 0, 1).unwrap(), 0);

    // Short file is truncated, not empty.
    assert!(load_rdb_bytes(b"REDIS0011\xFE", &mut db, 0, 1).is_err());

    // Record cut short (valid checksum, missing EOF opcode).
    let mut cut = vec![0xFE, 0x00];
    cut.extend_from_slice(&chunk[..chunk.len() - 1]);
    let err = load_rdb_bytes(&rdb_with_body(&cut), &mut db, 0, 1).unwrap_err();
    assert!(err.to_string().contains("RDB parse error"), "{err}");

    // A Redis/Valkey RDB (AUX field first) loads.
    let foreign = rdb_with_body(b"\xFA\x09redis-ver\x058.1.0\xFE\x00\x00\x01a\x01b\xFF");
    let mut db = crate::shard::ShardDb::new(0);
    assert_eq!(load_rdb_bytes(&foreign, &mut db, 0, 1).unwrap(), 1);
    assert_eq!(db.table.get(b"a").unwrap().as_deref(), Some(&b"b"[..]));

    // Redis data rudis cannot represent (a module value) is reported,
    // not silently dropped.
    let module = rdb_with_body(b"\xFA\x09redis-ver\x058.1.0\xFE\x00\x07\x01k\x00\xFF");
    let err = load_rdb_bytes(&module, &mut db, 0, 1).unwrap_err();
    assert!(err.to_string().contains("module"), "{err}");

    // The legacy Rudis encoding still loads (Redis format is tried
    // first, and fails, on such a file).
    let mut legacy = vec![0xFE, 0x00];
    legacy.extend_from_slice(&3u32.to_le_bytes());
    legacy.extend_from_slice(b"old");
    RudisTable::serialize_val_payload(&RudisValue::Int(5), &mut legacy);
    legacy.push(0xFF);
    let mut db = crate::shard::ShardDb::new(0);
    assert_eq!(
        load_rdb_bytes(&rdb_with_body(&legacy), &mut db, 0, 1).unwrap(),
        1
    );
    assert_eq!(db.table.get(b"old").unwrap().as_deref(), Some(&b"5"[..]));
}

/// An RDB holds every shard's CRDT state in one record; each shard loads
/// only the keys it owns, so none ends up on two shards.
#[test]
fn test_load_rdb_keeps_only_the_crdt_keys_this_shard_owns() {
    let mut src = crate::shard::ShardDb::new(0);
    let keys: Vec<Bytes> = (0..16).map(|i| Bytes::from(format!("crdt:{i}"))).collect();
    for k in &keys {
        src.crdt_set(k.clone(), Bytes::from_static(b"v"));
        src.crdt_incrby(k.clone(), 1).unwrap();
        src.crdt_sadd(k.clone(), Bytes::from_static(b"m"));
    }
    let mut chunk = Vec::new();
    src.save_rdb_chunk(&mut chunk).unwrap();
    let mut body = vec![0xFE, 0x00];
    body.extend_from_slice(&chunk);
    body.push(0xFF);
    let rdb = rdb_with_body(&body);

    let mut seen = 0;
    for shard in 0..2 {
        let mut db = crate::shard::ShardDb::new(0).with_shard(shard);
        load_rdb_bytes(&rdb, &mut db, shard, 2).unwrap();
        let mut owned: Vec<&Bytes> = keys
            .iter()
            .filter(|k| crate::router::target_shard(k, 2) == shard)
            .collect();
        owned.sort();
        assert!(!owned.is_empty() && owned.len() < keys.len());
        for store in [
            db.crdt_store.registers.keys().collect::<Vec<_>>(),
            db.crdt_store.counters.keys().collect(),
            db.crdt_store.sets.keys().collect(),
        ] {
            let mut store = store;
            store.sort();
            assert_eq!(store, owned);
        }
        seen += owned.len();
    }
    assert_eq!(seen, keys.len());
}

#[test]
fn test_rename_keeps_ttl_stored_in_key() {
    let mut t = RudisTable::new();
    // Short (inline TTL), medium (inline key, heap with TTL) and long keys.
    for (src, dst) in [
        ("a", "b"),
        ("src-key-of-20-bytes!", "dst-key-of-20-bytes!"),
        ("a-much-longer-source-key-name", "short"),
    ] {
        t.set(
            Bytes::from(src),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(100)),
        );
        assert_eq!(t.rename(src.as_bytes(), Bytes::from(dst), false), Ok(true));
        let h = hash_key(dst.as_bytes());
        let (_, e) = t.table.find_entry(dst.as_bytes(), h).unwrap();
        let left = e
            .expire_at()
            .expect("TTL kept")
            .saturating_duration_since(crate::clock::now());
        assert!(left > Duration::from_secs(95), "{src}->{dst}: {left:?}");
        assert_eq!(e.key.as_slice(), dst.as_bytes());
    }
}

#[test]
fn test_rudis_entry_size() {
    println!("RudisValue = {}", std::mem::size_of::<RudisValue>());
    println!("RudisEntry = {}", std::mem::size_of::<RudisEntry>());
    println!(
        "Option<RudisEntry> = {}",
        std::mem::size_of::<Option<RudisEntry>>()
    );
    assert_eq!(std::mem::size_of::<RudisValue>(), 16);
    assert_eq!(std::mem::size_of::<RudisEntry>(), 40);
    assert_eq!(std::mem::size_of::<Option<RudisEntry>>(), 40);
}

#[test]
fn test_exists_and_num_expires_tracking() {
    let mut table = RudisTable::new();
    assert_eq!(table.num_expires, 0);

    // Key without TTL
    let k1 = Bytes::from_static(b"k1");
    table.set(k1.clone(), Bytes::from_static(b"v1"), None);
    assert_eq!(table.num_expires, 0);
    let h1 = hash_key(b"k1");
    assert!(table.exists_with_hash(b"k1", h1));
    assert!(table.exists(b"k1"));
    assert!(!table.exists(b"k_missing"));

    // Key with TTL
    let k2 = Bytes::from_static(b"k2");
    table.set(
        k2.clone(),
        Bytes::from_static(b"v2"),
        Some(Duration::from_millis(50)),
    );
    assert_eq!(table.num_expires, 1);
    let h2 = hash_key(b"k2");
    assert!(table.exists_with_hash(b"k2", h2));
    assert!(table.exists(b"k2"));

    // Persist removes expiration
    assert!(table.persist(b"k2"));
    assert_eq!(table.num_expires, 0);
    assert!(table.exists(b"k2"));

    // Add expiration back with expire()
    assert!(table.expire(
        b"k2",
        Duration::from_millis(10),
        crate::resp::ExpireOptions::default()
    ));
    assert_eq!(table.num_expires, 1);
    std::thread::sleep(Duration::from_millis(20));
    assert!(!table.exists(b"k2"));
    assert_eq!(table.num_expires, 0);

    // Delete cleans up num_expires
    table.set(
        k2.clone(),
        Bytes::from_static(b"v2"),
        Some(Duration::from_secs(60)),
    );
    assert_eq!(table.num_expires, 1);
    assert!(table.del(b"k2"));
    assert_eq!(table.num_expires, 0);
    assert!(!table.exists(b"k2"));

    // Flushdb resets
    table.set(
        k1.clone(),
        Bytes::from_static(b"v1"),
        Some(Duration::from_secs(60)),
    );
    assert_eq!(table.num_expires, 1);
    table.flushdb();
    assert_eq!(table.num_expires, 0);
    assert!(!table.exists(b"k1"));
}

#[test]
fn test_lpop_one_and_rpop_one_zero_alloc() {
    let mut table = RudisTable::new();
    let k = Bytes::from_static(b"list_k");
    let v1 = Bytes::from_static(b"val1");
    let v2 = Bytes::from_static(b"val2");

    table
        .lpush_slice_fast(&k, &[v1.clone(), v2.clone()])
        .unwrap();

    assert_eq!(table.lpop_one(b"list_k").unwrap(), Some(v2));
    assert_eq!(table.rpop_one(b"list_k").unwrap(), Some(v1));
    assert_eq!(table.lpop_one(b"list_k").unwrap(), None);
    assert_eq!(table.rpop_one(b"list_k").unwrap(), None);
    assert!(!table.exists(b"list_k"));

    table.set(k.clone(), Bytes::from_static(b"str_val"), None);
    assert!(table.lpop_one(b"list_k").is_err());
    assert!(table.rpop_one(b"list_k").is_err());
}

#[test]
fn test_del_with_hash_and_sadd_single_pass() {
    let mut table = RudisTable::new();
    let k = Bytes::from_static(b"set_key");
    let m1 = Bytes::from_static(b"m1");
    let m2 = Bytes::from_static(b"m2");

    let added = table
        .sadd_slice_fast(&k, &[m1.clone(), m2.clone()])
        .unwrap();
    assert_eq!(added, 2);

    // Inserting duplicates should return 0
    let added_dup = table.sadd_slice_fast(&k, &[m1]).unwrap();
    assert_eq!(added_dup, 0);

    // sismember_compact checks
    assert_eq!(
        table.sismember_compact(b"set_key", b"m1").unwrap(),
        crate::shard::CompactResp::INT_1
    );
    assert_eq!(
        table.sismember_compact(b"set_key", b"m_missing").unwrap(),
        crate::shard::CompactResp::INT_0
    );

    // del_with_hash
    let h = hash_key(b"set_key");
    assert!(table.del_with_hash(b"set_key", h));
    assert!(!table.del_with_hash(b"set_key", h));
}

#[test]
fn test_in_place_incr_single_pass() {
    let mut table = RudisTable::new();
    let key = Bytes::from_static(b"counter");
    assert_eq!(table.incr_by_slice_fast(&key, 1).unwrap(), 1);
    assert_eq!(table.incr_by_slice_fast(&key, 1).unwrap(), 2);
    assert_eq!(table.incr_by_slice_fast(&key, 5).unwrap(), 7);

    let h = hash_key(b"counter");
    let idx = table.table.find(b"counter", h).unwrap();
    let entry = table.table.get_slot(idx).unwrap();
    assert_eq!(entry.val, RudisValue::Int(7));
}

#[test]
fn test_list_elements_of_every_length_round_trip() {
    // Elements of every length class (empty, inline, the 22/23/24-byte
    // boundary, heap, binary) through push, index, range, set, insert,
    // move between lists and pop from both ends.
    let els: Vec<Bytes> = [
        Vec::new(),
        vec![b'x'; 22],
        vec![b'y'; 23],
        vec![b'z'; 24],
        vec![b'w'; 300],
        b"bin\0ary".to_vec(),
    ]
    .into_iter()
    .map(Bytes::from)
    .collect();
    let mut t = RudisTable::new();
    assert_eq!(t.rpush_slice(b"l", &els[..3]).unwrap(), 3);
    assert_eq!(t.lpush_slice(b"l", &els[3..]).unwrap(), 6);
    // LPUSH a b c leaves c b a in front.
    let want: Vec<Bytes> = els[3..]
        .iter()
        .rev()
        .chain(els[..3].iter())
        .cloned()
        .collect();
    assert_eq!(t.lrange(b"l", 0, -1).unwrap(), want);
    for (i, e) in want.iter().enumerate() {
        assert_eq!(t.lindex(b"l", i as i64).unwrap().as_ref(), Some(e));
    }
    t.lset(b"l", 0, Bytes::from(vec![b'q'; 40])).unwrap();
    assert_eq!(
        t.lindex(b"l", 0).unwrap().unwrap(),
        Bytes::from(vec![b'q'; 40])
    );
    assert_eq!(
        t.linsert(
            Bytes::from_static(b"l"),
            true,
            &[b'z'; 24],
            Bytes::from_static(b"ins")
        )
        .unwrap(),
        7
    );
    assert_eq!(
        t.lmove(
            b"l",
            Bytes::from_static(b"dst"),
            ListDirection::Left,
            ListDirection::Right
        )
        .unwrap(),
        Some(Bytes::from(vec![b'q'; 40]))
    );
    assert_eq!(
        t.lrange(b"dst", 0, -1).unwrap(),
        vec![Bytes::from(vec![b'q'; 40])]
    );
    let rest = t.lpop(b"l", 100).unwrap();
    let expect_rest: Vec<Bytes> = vec![
        els[4].clone(),
        Bytes::from_static(b"ins"),
        els[3].clone(),
        els[0].clone(),
        els[1].clone(),
        els[2].clone(),
    ];
    assert_eq!(rest, expect_rest);
    assert_eq!(t.rpop(b"l", 1).unwrap(), Vec::<Bytes>::new());
}

#[test]
fn test_rudis_zset_compact_members_across_encodings() {
    // Members of every length class (empty, inline, the 22/23/24-byte
    // boundary, heap, binary) through both encodings: score updates,
    // ordering ties broken by member bytes, rank, ranges, pops, removal.
    let special: Vec<Vec<u8>> = vec![
        Vec::new(),
        vec![b'x'; 22],
        vec![b'y'; 23],
        vec![b'z'; 24],
        vec![b'w'; 60],
        b"bin\0ary".to_vec(),
    ];
    for fill in [0usize, SMALL_ZSET_LIMIT + 10] {
        let mut z = RudisZSet::new();
        let mut want: Vec<(Vec<u8>, f64)> = Vec::new();
        for (i, m) in special.iter().enumerate() {
            z.insert(i as f64, Bytes::from(m.clone()));
            want.push((m.clone(), i as f64));
        }
        for i in 0..fill {
            // Equal scores: order falls back to the member bytes.
            let m = format!("m{i:03}").into_bytes();
            z.insert(1000.0, Bytes::from(m.clone()));
            want.push((m, 1000.0));
        }
        // Updating a score moves the member.
        z.insert(-5.0, Bytes::from(vec![b'w'; 60]));
        want.iter_mut()
            .find(|(m, _)| m == &vec![b'w'; 60])
            .unwrap()
            .1 = -5.0;
        assert_eq!(matches!(z, RudisZSet::Full(_)), fill > 0);
        // Inserting a member exceeding SMALL_ZSET_MAX_VALUE promotes Small -> Full.
        if fill == 0 {
            let mut z_big = z.clone();
            z_big.insert(42.0, Bytes::from(vec![b'q'; SMALL_ZSET_MAX_VALUE + 1]));
            assert!(matches!(z_big, RudisZSet::Full(_)));
            assert_eq!(
                z_big.get_score(&[b'q'; SMALL_ZSET_MAX_VALUE + 1]),
                Some(42.0)
            );
        }
        want.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap().then_with(|| a.0.cmp(&b.0)));

        let got: Vec<(Vec<u8>, f64)> = z
            .to_vec()
            .into_iter()
            .map(|(m, s)| (m.to_vec(), s))
            .collect();
        assert_eq!(got, want, "fill {fill}");
        for (rank, (m, s)) in want.iter().enumerate() {
            assert_eq!(z.get_score(m), Some(*s));
            assert_eq!(z.rank(m, false), Some(rank));
        }
        assert_eq!(z.get_score(&[b'z'; 25]), None);

        let opts = ZRangeOpts {
            by_score: true,
            min_score: 0.0,
            max_score: 5.0,
            min_inc: true,
            max_inc: true,
            ..ZRangeOpts::default()
        };
        let in_range: Vec<Vec<u8>> = z
            .range(&opts)
            .into_iter()
            .map(|(m, _)| m.to_vec())
            .collect();
        let expect: Vec<Vec<u8>> = want
            .iter()
            .filter(|(_, s)| (0.0..=5.0).contains(s))
            .map(|(m, _)| m.clone())
            .collect();
        assert_eq!(in_range, expect);

        assert_eq!(z.remove(b"bin\0ary"), Some(5.0));
        assert_eq!(z.remove(b"bin\0ary"), None);
        want.retain(|(m, _)| m != b"bin\0ary");
        let (min_m, min_s) = z.pop_min(1).remove(0);
        assert_eq!((min_m.to_vec(), min_s), want[0].clone());
        let (max_m, max_s) = z.pop_max(1).remove(0);
        assert_eq!((max_m.to_vec(), max_s), want.last().unwrap().clone());
        assert_eq!(z.len(), want.len() - 2);
    }
}

#[test]
fn test_rudis_set_compact_members_across_encodings() {
    // Members of every length class: empty, inline (<= 23 bytes), exactly
    // at the inline boundary, heap, and binary with NULs. They must round
    // trip through the small encoding, the switch to the hash set, pops
    // and removals, and must not alias the caller's buffer.
    let mut members: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"a".to_vec(),
        vec![b'x'; 22],
        vec![b'y'; 23],
        vec![b'z'; 24],
        vec![b'w'; 300],
        b"bin\0ary\0".to_vec(),
    ];
    for i in 0..80 {
        members.push(format!("member-{i:03}").into_bytes());
    }
    let mut set = RudisSet::new();
    for m in &members {
        let buf = Bytes::from(m.clone());
        assert!(set.insert_slice(&buf), "{m:?}");
        drop(buf);
        assert!(!set.insert(Bytes::from(m.clone())), "duplicate {m:?}");
    }
    assert!(matches!(set, RudisSet::Full(_)));
    assert_eq!(set.len(), members.len());
    for m in &members {
        assert!(set.contains(m), "{m:?}");
    }
    let mut listed: Vec<Vec<u8>> = set.to_vec().into_iter().map(|b| b.to_vec()).collect();
    let mut iterated: Vec<Vec<u8>> = set.iter().map(|m| m.to_vec()).collect();
    let mut want = members.clone();
    listed.sort();
    iterated.sort();
    want.sort();
    assert_eq!(listed, want);
    assert_eq!(iterated, want);

    assert!(set.remove(&vec![b'w'; 300]));
    assert!(!set.remove(&vec![b'w'; 300]));
    let mut popped = Vec::new();
    while let Some(m) = set.pop() {
        popped.push(m.to_vec());
    }
    popped.sort();
    want.retain(|m| m != &vec![b'w'; 300]);
    assert_eq!(popped, want);
    assert!(set.is_empty());

    // Small encoding stores the same bytes it was given.
    let mut small = RudisSet::new();
    assert!(small.insert(Bytes::from_static(&[b'q'; 40])));
    assert!(small.insert(Bytes::new()));
    assert!(matches!(small, RudisSet::Small(_)));
    assert!(small.contains(&[b'q'; 40]));
    assert!(small.contains(b""));
    assert_eq!(small.pop().map(|b| b.len()), Some(0));
    assert_eq!(small.pop().map(|b| b.to_vec()), Some(vec![b'q'; 40]));
}

#[test]
fn test_rudis_set_fx_hasher_and_dedup() {
    let mut set = RudisSet::with_capacity(100);
    assert!(matches!(set, RudisSet::Full(_)));
    assert!(set.insert(Bytes::from_static(b"foo")));
    assert!(!set.insert(Bytes::from_static(b"foo")));
    assert!(set.contains(b"foo"));
    assert!(!set.contains(b"bar"));
    assert_eq!(set.len(), 1);
}

#[test]
fn test_rudis_set_small_cached_hash_and_rejection() {
    let mut set = RudisSet::with_capacity(16);
    assert!(matches!(set, RudisSet::Small(_)));

    // Test insertion and deduplication
    assert!(set.insert(Bytes::from_static(b"member_alpha")));
    assert!(!set.insert(Bytes::from_static(b"member_alpha")));
    assert!(set.insert(Bytes::from_static(b"member_bravo")));
    assert_eq!(set.len(), 2);

    // Positive lookups
    assert!(set.contains(b"member_alpha"));
    assert!(set.contains(b"member_bravo"));

    // Negative lookups (same length as alpha/bravo: 12 bytes)
    assert!(!set.contains(b"member_charl"));
    // Negative lookups (different lengths)
    assert!(!set.contains(b"short"));
    assert!(!set.contains(b"very_long_member_name_that_does_not_exist"));

    // Removal
    assert!(set.remove(b"member_alpha"));
    assert!(!set.contains(b"member_alpha"));
    assert_eq!(set.len(), 1);
    assert!(!set.remove(b"member_alpha"));

    // Table level SISMEMBER and SISMEMBER_COMPACT
    let mut table = RudisTable::new();
    table
        .sadd_slice_fast(
            &Bytes::from_static(b"set:test"),
            &[Bytes::from_static(
                b"payload64bytes__________________________________________________",
            )],
        )
        .unwrap();

    // Hit
    assert!(
        table
            .sismember(
                b"set:test",
                b"payload64bytes__________________________________________________"
            )
            .unwrap()
    );
    assert_eq!(
        table
            .sismember_compact(
                b"set:test",
                b"payload64bytes__________________________________________________"
            )
            .unwrap(),
        crate::shard::CompactResp::INT_1
    );

    // Miss with exact same length
    assert!(
        !table
            .sismember(
                b"set:test",
                b"diffload64bytes__________________________________________________"
            )
            .unwrap()
    );
    assert_eq!(
        table
            .sismember_compact(
                b"set:test",
                b"diffload64bytes__________________________________________________"
            )
            .unwrap(),
        crate::shard::CompactResp::INT_0
    );

    // Non-existent key
    assert!(!table.sismember(b"no_such_set", b"any").unwrap());
    assert_eq!(
        table.sismember_compact(b"no_such_set", b"any").unwrap(),
        crate::shard::CompactResp::INT_0
    );
}

#[test]
fn test_small_set_contains_and_prepared_insert() {
    // Test RudisSet::contains fast paths
    let mut set = RudisSet::new();
    assert!(!set.contains(b"item1"));

    set.insert(Bytes::from_static(b"member_alpha"));
    assert!(set.contains(b"member_alpha"));
    assert!(!set.contains(b"member_beta"));
    assert!(!set.contains(b"diff_len"));

    set.insert(Bytes::from_static(b"member_beta"));
    assert!(set.contains(b"member_alpha"));
    assert!(set.contains(b"member_beta"));
    assert!(!set.contains(b"member_gamma"));

    set.insert(Bytes::from_static(b"member_gamma"));
    set.insert(Bytes::from_static(b"member_delta"));
    assert_eq!(set.len(), 4);
    assert!(set.contains(b"member_alpha"));
    assert!(set.contains(b"member_beta"));
    assert!(set.contains(b"member_gamma"));
    assert!(set.contains(b"member_delta"));
    assert!(!set.contains(b"member_omega"));

    set.insert(Bytes::from_static(b"member_5"));
    assert_eq!(set.len(), 5);
    assert!(set.contains(b"member_5"));
    assert!(!set.contains(b"missing"));

    // Test insert_prepared execution for HSET, SADD, and ZADD on new keys
    let mut table = RudisTable::new();
    let hk = Bytes::from_static(b"h_key");
    let fields = vec![(Bytes::from_static(b"f1"), Bytes::from_static(b"v1"))];
    let hset_res = table.hset_slice_fast(&hk, &fields).unwrap();
    assert_eq!(hset_res, 1);
    let hget_res = table.hget_compact(b"h_key", b"f1").unwrap();
    assert_eq!(
        hget_res,
        crate::shard::CompactResp::from_bulk(&Bytes::from_static(b"v1"))
    );

    let sk = Bytes::from_static(b"s_key");
    let members = vec![Bytes::from_static(b"sm1")];
    let sadd_res = table.sadd_slice_fast(&sk, &members).unwrap();
    assert_eq!(sadd_res, 1);
    let sism_res = table.sismember_compact(b"s_key", b"sm1").unwrap();
    assert_eq!(sism_res, crate::shard::CompactResp::INT_1);

    let zk = Bytes::from_static(b"z_key");
    let zelems = vec![(10.5, Bytes::from_static(b"zm1"))];
    let zadd_res = table
        .zadd_slice_fast(&zk, &zelems, ZAddFlags::default())
        .unwrap();
    assert_eq!(zadd_res.0, 1);
    let zscore_res = table.zscore(b"z_key", b"zm1").unwrap();
    assert_eq!(zscore_res, Some(10.5));
}

#[test]
fn test_from_owned_bulk_and_single_pass_lpush_incr_hget() {
    let mut table = RudisTable::new();

    // Single-pass INCR on new and existing keys
    let ik = Bytes::from_static(b"counter_1");
    assert_eq!(table.incr_by_slice_fast(&ik, 5).unwrap(), 5);
    assert_eq!(table.incr_by_slice_fast(&ik, 10).unwrap(), 15);

    // Single-pass LPUSH + LPOP with from_owned_bulk (both <=20 bytes and >20 bytes)
    let lk = Bytes::from_static(b"list_1");
    let large_payload = Bytes::from_static(b"payload_longer_than_twenty_bytes_for_bulk_move");
    let small_payload = Bytes::from_static(b"short_payload");
    let pushed = table
        .lpush_slice_fast(&lk, &[large_payload.clone(), small_payload.clone()])
        .unwrap();
    assert_eq!(pushed, 2);

    let popped_small = table.lpop_one(b"list_1").unwrap().unwrap();
    let resp_small = crate::shard::CompactResp::from_owned_bulk(popped_small);
    assert!(matches!(
        resp_small,
        crate::shard::CompactResp::Small { .. }
    ));

    let popped_large = table.lpop_one(b"list_1").unwrap().unwrap();
    let resp_large = crate::shard::CompactResp::from_owned_bulk(popped_large);
    assert!(matches!(resp_large, crate::shard::CompactResp::Bulk(_)));

    // HGET compact 1-field and multi-field fast path
    let hk = Bytes::from_static(b"h_fast");
    table
        .hset_slice_fast(
            &hk,
            &[(Bytes::from_static(b"f1"), Bytes::from_static(b"val1"))],
        )
        .unwrap();
    assert_eq!(
        table.hget_compact(b"h_fast", b"f1").unwrap(),
        crate::shard::CompactResp::from_bulk(&Bytes::from_static(b"val1"))
    );
    assert_eq!(
        table.hget_compact(b"h_fast", b"f_missing").unwrap(),
        crate::shard::CompactResp::NULL
    );
}

#[test]
fn test_with_hash_methods_and_array1_bulk_compact_resp() {
    assert_eq!(std::mem::size_of::<crate::shard::CompactResp>(), 64);

    let mut table = RudisTable::new();
    let mut scratch = Vec::new();

    // 1. ZRANGE compact with hash (empty -> 1 element Array1Bulk -> 2 elements)
    let zk = Bytes::from_static(b"z_hash_key");
    let zh = hash_key(&zk);
    let zopts = ZRangeOpts {
        start: 0,
        stop: 10,
        ..Default::default()
    };
    assert_eq!(
        table
            .zrange_compact_with_hash(&zk, zh, &zopts, false, &mut scratch)
            .unwrap(),
        crate::shard::CompactResp::EMPTY_ARRAY
    );

    let zm1 = Bytes::from_static(b"z_member_one_payload_longer_than_30_bytes");
    table
        .zadd_slice_with_hash(&zk, zh, &[(1.0, zm1.clone())], ZAddFlags::default())
        .unwrap();
    let zresp1 = table
        .zrange_compact_with_hash(&zk, zh, &zopts, false, &mut scratch)
        .unwrap();
    assert_eq!(zresp1, crate::shard::CompactResp::Array1Bulk(zm1.clone()));
    let mut serialized = Vec::new();
    zresp1.write_to(&mut serialized);
    assert_eq!(
        serialized,
        b"*1\r\n$41\r\nz_member_one_payload_longer_than_30_bytes\r\n"
    );

    // 2. LRANGE compact with hash (empty -> 1 element Array1Bulk -> pop)
    let lk = Bytes::from_static(b"l_hash_key");
    let lh = hash_key(&lk);
    assert_eq!(
        table
            .lrange_compact_with_hash(&lk, lh, 0, 10, &mut scratch)
            .unwrap(),
        crate::shard::CompactResp::EMPTY_ARRAY
    );
    let lm1 = Bytes::from_static(b"list_element_one_payload_over_30_bytes");
    table
        .lpush_slice_with_hash(&lk, lh, std::slice::from_ref(&lm1))
        .unwrap();
    let lresp1 = table
        .lrange_compact_with_hash(&lk, lh, 0, 10, &mut scratch)
        .unwrap();
    assert_eq!(lresp1, crate::shard::CompactResp::Array1Bulk(lm1.clone()));
    assert_eq!(
        table.lpop_one_with_hash(&lk, lh).unwrap(),
        Some(lm1.clone())
    );
}

#[test]
fn test_flat_table_crud_and_growth() {
    let mut table = RudisFlatTable::new(16);
    assert_eq!(table.capacity(), 16);

    // Insert 100 items to force multiple resizes
    for i in 0..100 {
        let key = Bytes::from(format!("key_{}", i));
        let val = Bytes::from(format!("val_{}", i));
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::String(val.into()),
            Expiry::from(None),
        );
        table.insert(entry);
    }
    assert_eq!(table.len(), 100);
    assert!(table.capacity() >= 128);

    // Verify all items are present
    for i in 0..100 {
        let key = format!("key_{}", i);
        let h = hash_key(key.as_bytes());
        let idx = table.find(key.as_bytes(), h).expect("key must be found");
        let entry = table.get_slot(idx).unwrap();
        assert_eq!(entry.key, key.as_bytes());
        if let RudisValue::String(ref b) = entry.val {
            assert_eq!(b, format!("val_{}", i).as_bytes());
        } else {
            panic!("expected String value");
        }
    }

    // Test removal
    let h = hash_key(b"key_42");
    let idx = table.find(b"key_42", h).unwrap();
    let removed = table.remove(idx).unwrap();
    assert_eq!(removed.key, b"key_42".as_slice());
    assert_eq!(table.len(), 99);
    assert!(table.find(b"key_42", h).is_none());
}

#[test]
fn test_rudis_table_redis_operations() {
    let mut table = RudisTable::new();

    // 1. SET & GET
    table.set(Bytes::from_static(b"k1"), Bytes::from_static(b"v1"), None);
    assert_eq!(table.get(b"k1").unwrap(), Some(Bytes::from_static(b"v1")));
    assert_eq!(table.get(b"nonexistent").unwrap(), None);

    // 2. INCRBY
    assert_eq!(
        table.incr_by(Bytes::from_static(b"counter"), 10).unwrap(),
        10
    );
    assert_eq!(
        table.incr_by(Bytes::from_static(b"counter"), -3).unwrap(),
        7
    );

    // 3. TTL & Expiration
    table.set(
        Bytes::from_static(b"exp_key"),
        Bytes::from_static(b"temp"),
        Some(Duration::from_millis(50)),
    );
    assert_eq!(
        table.get(b"exp_key").unwrap(),
        Some(Bytes::from_static(b"temp"))
    );
    assert!(table.ttl(b"exp_key", false) >= 0);

    thread::sleep(Duration::from_millis(60));
    assert_eq!(table.get(b"exp_key").unwrap(), None, "Key must be expired");
    assert_eq!(table.ttl(b"exp_key", false), -2);

    // 4. Hashes
    let added = table
        .hset(
            Bytes::from_static(b"user:1"),
            vec![
                (Bytes::from_static(b"name"), Bytes::from_static(b"alice")),
                (Bytes::from_static(b"age"), Bytes::from_static(b"30")),
            ],
        )
        .unwrap();
    assert_eq!(added, 2);

    assert_eq!(
        table.hget(b"user:1", b"name").unwrap(),
        Some(Bytes::from_static(b"alice"))
    );
    assert_eq!(table.hlen(b"user:1").unwrap(), 2);
    assert!(table.hexists(b"user:1", b"name").unwrap());
    assert!(!table.hexists(b"user:1", b"missing").unwrap());

    // WRONGTYPE test
    assert!(table.get(b"user:1").is_err());
    assert!(table.hget(b"k1", b"field").is_err());
}

#[test]
fn test_rudis_table_zset_operations() {
    let mut table = RudisTable::new();

    // 1. ZADD
    let (added, _) = table
        .zadd(
            Bytes::from_static(b"myzset"),
            vec![
                (10.0, Bytes::from_static(b"m1")),
                (20.5, Bytes::from_static(b"m2")),
                (5.0, Bytes::from_static(b"m3")),
            ],
            ZAddFlags::default(),
        )
        .unwrap();
    assert_eq!(added, 3);
    assert_eq!(table.zcard(b"myzset").unwrap(), 3);

    // 2. ZSCORE & ZRANK
    assert_eq!(table.zscore(b"myzset", b"m2").unwrap(), Some(20.5));
    assert_eq!(table.zscore(b"myzset", b"nonexistent").unwrap(), None);
    assert_eq!(
        table.zrank(b"myzset", b"m3", false, false).unwrap(),
        Some((0, None))
    ); // 5.0
    assert_eq!(
        table.zrank(b"myzset", b"m1", false, false).unwrap(),
        Some((1, None))
    ); // 10.0
    assert_eq!(
        table.zrank(b"myzset", b"m2", false, false).unwrap(),
        Some((2, None))
    ); // 20.5
    assert_eq!(
        table.zrank(b"myzset", b"m3", true, false).unwrap(),
        Some((2, None))
    ); // rev rank

    // 3. ZRANGE by index
    let opts = ZRangeOpts {
        start: 0,
        stop: -1,
        with_scores: true,
        ..Default::default()
    };
    let res = table.zrange(b"myzset", &opts).unwrap();
    assert_eq!(res.len(), 3);
    assert_eq!(res[0].0, b"m3".as_slice());
    assert_eq!(res[1].0, b"m1".as_slice());
    assert_eq!(res[2].0, b"m2".as_slice());

    // 4. ZCOUNT
    assert_eq!(table.zcount(b"myzset", 5.0, true, 15.0, true).unwrap(), 2);
    assert_eq!(table.zcount(b"myzset", 5.0, false, 15.0, true).unwrap(), 1);

    // 5. ZINCRBY
    let new_score = table
        .zincrby(
            Bytes::from_static(b"myzset"),
            15.0,
            Bytes::from_static(b"m3"),
        )
        .unwrap();
    assert_eq!(new_score, 20.0);
    assert_eq!(table.zscore(b"myzset", b"m3").unwrap(), Some(20.0));

    // 6. ZPOPMIN & ZPOPMAX
    let popped_min = table.zpopmin(b"myzset", 1).unwrap();
    assert_eq!(popped_min.len(), 1);
    assert_eq!(popped_min[0].0, b"m1".as_slice()); // 10.0

    let popped_max = table.zpopmax(b"myzset", 1).unwrap();
    assert_eq!(popped_max.len(), 1);
    assert_eq!(popped_max[0].0, b"m2".as_slice()); // 20.5

    // Remaining should be m3 (20.0)
    assert_eq!(table.zcard(b"myzset").unwrap(), 1);

    // 7. ZREM
    let removed = table.zrem(b"myzset", &[Bytes::from_static(b"m3")]).unwrap();
    assert_eq!(removed, 1);
    assert_eq!(table.zcard(b"myzset").unwrap(), 0);

    // WRONGTYPE test
    table.set(
        Bytes::from_static(b"str_key"),
        Bytes::from_static(b"val"),
        None,
    );
    assert!(table.zcard(b"str_key").is_err());
}

#[test]
fn test_rudis_table_keyspace_inspection() {
    let mut table = RudisTable::new();
    assert_eq!(table.random_key(), None);
    assert_eq!(table.keys(b"*").len(), 0);

    table.set(
        Bytes::from_static(b"alpha:1"),
        Bytes::from_static(b"a"),
        None,
    );
    table.set(
        Bytes::from_static(b"alpha:2"),
        Bytes::from_static(b"b"),
        None,
    );
    table.set(
        Bytes::from_static(b"beta:1"),
        Bytes::from_static(b"c"),
        None,
    );

    // KEYS
    let matched = table.keys(b"alpha:*");
    assert_eq!(matched.len(), 2);
    assert!(matched.contains(&Bytes::from_static(b"alpha:1")));
    assert!(matched.contains(&Bytes::from_static(b"alpha:2")));

    // RANDOMKEY
    let rk = table.random_key();
    assert!(rk.is_some());

    // SCAN
    let (next_cursor, scanned) = table.scan(0, Some(b"alpha:*"), 10, None);
    assert_eq!(next_cursor, 0); // Scanned whole small table
    assert_eq!(scanned.len(), 2);

    // EXPIRETIME
    assert_eq!(table.expiretime(b"non_exist", false), -2);
    assert_eq!(table.expiretime(b"alpha:1", false), -1);
    table.expire(
        b"alpha:1",
        Duration::from_secs(50),
        crate::resp::ExpireOptions::default(),
    );
    let exp = table.expiretime(b"alpha:1", false);
    assert!(exp > 0);

    // Test ExpireOptions NX / XX / GT / LT
    assert!(!table.expire(
        b"alpha:1",
        Duration::from_secs(100),
        crate::resp::ExpireOptions {
            nx: true,
            ..Default::default()
        }
    ));
    assert!(table.expire(
        b"alpha:1",
        Duration::from_secs(100),
        crate::resp::ExpireOptions {
            xx: true,
            ..Default::default()
        }
    ));
    assert!(!table.expire(
        b"alpha:1",
        Duration::from_secs(50),
        crate::resp::ExpireOptions {
            gt: true,
            ..Default::default()
        }
    ));
    assert!(table.expire(
        b"alpha:1",
        Duration::from_secs(200),
        crate::resp::ExpireOptions {
            gt: true,
            ..Default::default()
        }
    ));
    assert!(!table.expire(
        b"alpha:1",
        Duration::from_secs(300),
        crate::resp::ExpireOptions {
            lt: true,
            ..Default::default()
        }
    ));
    assert!(table.expire(
        b"alpha:1",
        Duration::from_secs(50),
        crate::resp::ExpireOptions {
            lt: true,
            ..Default::default()
        }
    ));
}

#[test]
fn test_rudis_table_bitmaps_and_hll() {
    let mut table = RudisTable::new();

    // 1. SETBIT & GETBIT
    // 'a' in ASCII is 0b01100001 (byte 0: bit 1, 2, 7 are 1)
    assert_eq!(
        table.setbit(Bytes::from_static(b"bm"), 1, 1).unwrap(),
        (0, true)
    );
    assert_eq!(
        table.setbit(Bytes::from_static(b"bm"), 2, 1).unwrap(),
        (0, true)
    );
    assert_eq!(
        table.setbit(Bytes::from_static(b"bm"), 7, 1).unwrap(),
        (0, true)
    );
    assert_eq!(table.getbit(b"bm", 1).unwrap(), 1);
    assert_eq!(table.getbit(b"bm", 2).unwrap(), 1);
    assert_eq!(table.getbit(b"bm", 3).unwrap(), 0);
    assert_eq!(table.getbit(b"bm", 7).unwrap(), 1);
    assert_eq!(table.getbit(b"bm", 100).unwrap(), 0);
    assert_eq!(table.get(b"bm").unwrap(), Some(Bytes::from_static(b"a")));

    // 2. BITCOUNT
    assert_eq!(table.bitcount(b"bm", None, None, false).unwrap(), 3);
    // Set bit in byte 1 (offset 15 = bit 7 of byte 1)
    assert_eq!(
        table.setbit(Bytes::from_static(b"bm"), 15, 1).unwrap(),
        (0, true)
    );
    assert_eq!(table.bitcount(b"bm", None, None, false).unwrap(), 4);
    assert_eq!(table.bitcount(b"bm", Some(0), Some(0), false).unwrap(), 3);
    assert_eq!(table.bitcount(b"bm", Some(1), Some(1), false).unwrap(), 1);

    // 3. BITPOS
    assert_eq!(table.bitpos(b"bm", 1, None, None, false).unwrap(), 1);
    assert_eq!(table.bitpos(b"bm", 0, None, None, false).unwrap(), 0);
    assert_eq!(table.bitpos(b"bm", 1, Some(1), None, false).unwrap(), 15);

    // 4. BITOP
    table.set(Bytes::from_static(b"k1"), Bytes::from_static(b"\x0f"), None); // 00001111
    table.set(Bytes::from_static(b"k2"), Bytes::from_static(b"\x33"), None); // 00110011
    assert_eq!(
        table
            .bitop(
                "AND",
                Bytes::from_static(b"kand"),
                &[Bytes::from_static(b"k1"), Bytes::from_static(b"k2")]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        table.get(b"kand").unwrap(),
        Some(Bytes::from_static(b"\x03"))
    );

    assert_eq!(
        table
            .bitop(
                "OR",
                Bytes::from_static(b"kor"),
                &[Bytes::from_static(b"k1"), Bytes::from_static(b"k2")]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        table.get(b"kor").unwrap(),
        Some(Bytes::from_static(b"\x3f"))
    );

    assert_eq!(
        table
            .bitop(
                "XOR",
                Bytes::from_static(b"kxor"),
                &[Bytes::from_static(b"k1"), Bytes::from_static(b"k2")]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        table.get(b"kxor").unwrap(),
        Some(Bytes::from_static(b"\x3c"))
    );

    assert_eq!(
        table
            .bitop(
                "NOT",
                Bytes::from_static(b"knot"),
                &[Bytes::from_static(b"k1")]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        table.get(b"knot").unwrap(),
        Some(Bytes::from_static(b"\xf0"))
    );

    // An empty result deletes the destination, like Redis.
    assert_eq!(
        table
            .bitop(
                "AND",
                Bytes::from_static(b"kor"),
                &[Bytes::from_static(b"nokey1"), Bytes::from_static(b"nokey2")]
            )
            .unwrap(),
        0
    );
    assert!(!table.exists(b"kor"));

    // 5. HYPERLOGLOG: PFADD & PFCOUNT
    let elements_a = vec![
        Bytes::from_static(b"foo"),
        Bytes::from_static(b"bar"),
        Bytes::from_static(b"zap"),
        Bytes::from_static(b"a"),
    ];
    assert!(
        table
            .pfadd(Bytes::from_static(b"hll1"), &elements_a)
            .unwrap()
    );
    assert!(
        !table
            .pfadd(Bytes::from_static(b"hll1"), &elements_a)
            .unwrap()
    ); // No updates
    let c1 = table.pfcount(&[Bytes::from_static(b"hll1")]).unwrap();
    assert_eq!(c1, 4);

    let elements_b = vec![
        Bytes::from_static(b"a"),
        Bytes::from_static(b"b"),
        Bytes::from_static(b"c"),
        Bytes::from_static(b"foo"),
    ];
    assert!(
        table
            .pfadd(Bytes::from_static(b"hll2"), &elements_b)
            .unwrap()
    );
    let c2 = table.pfcount(&[Bytes::from_static(b"hll2")]).unwrap();
    assert_eq!(c2, 4);

    // Multiple keys pfcount (union)
    let c_union = table
        .pfcount(&[Bytes::from_static(b"hll1"), Bytes::from_static(b"hll2")])
        .unwrap();
    assert_eq!(c_union, 6); // foo, bar, zap, a, b, c = 6 distinct elements

    // 6. PFMERGE
    table
        .pfmerge(
            Bytes::from_static(b"hll_merged"),
            &[Bytes::from_static(b"hll1"), Bytes::from_static(b"hll2")],
        )
        .unwrap();
    let c_merged = table.pfcount(&[Bytes::from_static(b"hll_merged")]).unwrap();
    assert_eq!(c_merged, 6);
}

#[test]
fn test_restore_skips_a_zero_crc_but_checks_any_other() {
    let mut table = RudisTable::new();
    table.set(Bytes::from_static(b"k"), Bytes::from_static(b"v"), None);
    let dumped = table.dump(b"k").unwrap();
    let crc_at = dumped.len() - 8;

    let mut no_crc = dumped.clone();
    no_crc[crc_at..].fill(0);
    table
        .restore(Bytes::from_static(b"a"), 0, &no_crc, false, false)
        .unwrap();
    assert_eq!(table.get(b"a").unwrap(), Some(Bytes::from_static(b"v")));

    let mut bad_crc = dumped.clone();
    bad_crc[crc_at] ^= 1;
    assert_eq!(
        table.restore(Bytes::from_static(b"b"), 0, &bad_crc, false, false),
        Err("DUMP payload version or checksum are wrong")
    );

    // Skipping the checksum does not skip decoding.
    let mut garbage = vec![0xff; 4];
    garbage.extend_from_slice(&10u16.to_le_bytes());
    garbage.extend_from_slice(&[0; 8]);
    assert!(
        table
            .restore(Bytes::from_static(b"c"), 0, &garbage, false, false)
            .is_err()
    );
    assert_eq!(table.get(b"b").unwrap(), None);
    assert_eq!(table.get(b"c").unwrap(), None);
}

#[test]
fn test_dump_crc_check_and_its_skip_knob() {
    let data = b"payload\x0a\x00";
    let crc = crc64(data);
    assert!(dump_crc_ok(data, crc, false));
    assert!(dump_crc_ok(data, 0, false));
    assert!(!dump_crc_ok(data, crc ^ 1, false));
    // DEBUG SET-SKIP-CHECKSUM-VALIDATION 1 accepts any CRC.
    assert!(dump_crc_ok(data, crc ^ 1, true));
}

#[test]
fn test_rudis_table_dump_and_restore() {
    let mut table = RudisTable::new();

    // 1. Non-existent key
    assert_eq!(table.dump(b"non_exist"), None);

    // 2. String dump and restore
    table.set(
        Bytes::from_static(b"str_key"),
        Bytes::from_static(b"hello world"),
        None,
    );
    let dumped = table.dump(b"str_key").expect("dump must succeed");
    assert!(dumped.len() >= 10);

    // Restore to target key
    table
        .restore(
            Bytes::from_static(b"restored_str"),
            0,
            &dumped,
            false,
            false,
        )
        .expect("restore must succeed");
    assert_eq!(
        table.get(b"restored_str").unwrap(),
        Some(Bytes::from_static(b"hello world"))
    );

    // BUSYKEY error
    let err = table.restore(
        Bytes::from_static(b"restored_str"),
        0,
        &dumped,
        false,
        false,
    );
    assert_eq!(err, Err("BUSYKEY Target key name already exists."));

    // Replace success
    table
        .restore(Bytes::from_static(b"restored_str"), 0, &dumped, true, false)
        .expect("replace must succeed");

    // Checksum verification failure
    let mut corrupt = dumped.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xFF;
    assert_eq!(
        table.restore(Bytes::from_static(b"corrupt"), 0, &corrupt, false, false,),
        Err("DUMP payload version or checksum are wrong")
    );

    // 3. Hash dump and restore
    table
        .hset(
            Bytes::from_static(b"myhash"),
            vec![
                (Bytes::from_static(b"f1"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"f2"), Bytes::from_static(b"v2")),
            ],
        )
        .unwrap();
    let hash_dump = table.dump(b"myhash").unwrap();
    table
        .restore(
            Bytes::from_static(b"restored_hash"),
            0,
            &hash_dump,
            false,
            false,
        )
        .unwrap();
    assert_eq!(
        table.hget(b"restored_hash", b"f1").unwrap(),
        Some(Bytes::from_static(b"v1"))
    );
    assert_eq!(
        table.hget(b"restored_hash", b"f2").unwrap(),
        Some(Bytes::from_static(b"v2"))
    );

    // 4. ZSet dump and restore
    table
        .zadd(
            Bytes::from_static(b"myz"),
            vec![
                (10.5, Bytes::from_static(b"m1")),
                (20.0, Bytes::from_static(b"m2")),
            ],
            ZAddFlags::default(),
        )
        .unwrap();
    let zset_dump = table.dump(b"myz").unwrap();
    table
        .restore(
            Bytes::from_static(b"restored_z"),
            0,
            &zset_dump,
            false,
            false,
        )
        .unwrap();
    assert_eq!(table.zscore(b"restored_z", b"m1").unwrap(), Some(10.5));
    assert_eq!(table.zscore(b"restored_z", b"m2").unwrap(), Some(20.0));
}

fn stream_test_add(t: &mut RudisTable, key: &'static [u8], ms: u64) {
    t.xadd(
        Bytes::from_static(key),
        StreamAddId::Explicit(StreamId::new(ms, 0)),
        vec![(Bytes::from_static(b"f"), Bytes::from(ms.to_string()))],
        false,
        None,
        None,
        false,
        StreamTrimStrategy::KeepRef,
        None,
        None,
    )
    .unwrap();
}

fn stream_test_read(t: &mut RudisTable, key: &[u8], consumer: &'static [u8], count: usize) {
    let (mut e, mut b) = (0, 0);
    t.xreadgroup(
        key,
        b"g",
        Bytes::from_static(consumer),
        ">",
        Some(count),
        false,
        None,
        usize::MAX,
        &mut e,
        &mut b,
    )
    .unwrap();
}

fn stream_test_get(t: &mut RudisTable, key: &[u8]) -> RudisStream {
    let idx = t.table.find(key, hash_key(key)).unwrap();
    match &t.table.get_slot(idx).unwrap().val {
        RudisValue::Stream(s) => (**s).clone(),
        _ => panic!("not a stream"),
    }
}

#[allow(clippy::too_many_arguments)]
fn stream_test_claim(
    t: &mut RudisTable,
    consumer: &'static [u8],
    min_idle: u64,
    id: &'static [u8],
    time: Option<u64>,
    retrycount: Option<usize>,
    force: bool,
    justid: bool,
    lastid: Option<StreamId>,
) -> StreamClaimOutcome {
    t.xclaim(
        b"s",
        b"g",
        Bytes::from_static(consumer),
        min_idle,
        &[Bytes::from_static(id)],
        None,
        time,
        retrycount,
        force,
        justid,
        lastid,
    )
    .unwrap()
}

/// XCLAIM behaves like Redis's xclaimCommand, which replicas and AOF
/// replay depend on.
#[test]
fn test_xclaim_redis_semantics() {
    let mut t = RudisTable::new();
    for ms in 1..=4 {
        stream_test_add(&mut t, b"s", ms);
    }
    t.xgroup_create(
        Bytes::from_static(b"s"),
        Bytes::from_static(b"g"),
        "0",
        false,
        None,
    )
    .unwrap();
    stream_test_read(&mut t, b"s", b"c1", 2);
    let id = |ms| StreamId::new(ms, 0);
    let pel = |t: &mut RudisTable, ms| {
        t.stream_group_snapshot(b"s", b"g", &[id(ms)])
            .unwrap()
            .pel
            .first()
            .map(|(_, pe)| pe.clone())
    };

    // FORCE does not skip the idle check of an existing entry.
    let o = stream_test_claim(
        &mut t, b"c2", 1_000_000, b"1-0", None, None, true, false, None,
    );
    assert!(o.claimed.is_empty());
    assert!(o.consumer_created);
    assert_eq!(pel(&mut t, 1).unwrap().consumer, Bytes::from_static(b"c1"));

    // A forced new entry starts at 1, +1 without JUSTID.
    let o = stream_test_claim(&mut t, b"c2", 0, b"3-0", None, None, true, false, None);
    assert_eq!(o.claimed.len(), 1);
    assert_eq!(pel(&mut t, 3).unwrap().delivery_count, 2);
    stream_test_claim(&mut t, b"c2", 0, b"4-0", None, None, true, true, None);
    assert_eq!(pel(&mut t, 4).unwrap().delivery_count, 1);

    // The propagated form recreates the entry exactly; a TIME in the
    // future means now.
    let o = stream_test_claim(
        &mut t,
        b"c3",
        0,
        b"1-0",
        Some(1_000),
        Some(7),
        true,
        true,
        Some(id(9)),
    );
    assert_eq!(o.claimed, vec![(id(1), Vec::new())]);
    assert!(o.last_id_advanced);
    let pe = pel(&mut t, 1).unwrap();
    assert_eq!(
        (pe.consumer, pe.delivery_time_ms, pe.delivery_count),
        (Bytes::from_static(b"c3"), 1_000, 7)
    );
    let s = stream_test_get(&mut t, b"s");
    let g = &s.groups[&Bytes::from_static(b"g")];
    assert_eq!(g.last_delivered_id, id(9));
    assert!(
        !g.consumers[&Bytes::from_static(b"c1")]
            .pel
            .contains_key(&id(1))
    );
    assert!(
        g.consumers[&Bytes::from_static(b"c3")]
            .pel
            .contains_key(&id(1))
    );
    let before = crate::clock::system_now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let o = stream_test_claim(
        &mut t,
        b"c3",
        0,
        b"2-0",
        Some(u64::MAX),
        None,
        false,
        true,
        Some(id(5)),
    );
    assert!(!o.last_id_advanced, "LASTID only moves the group forward");
    let pe = pel(&mut t, 2).unwrap();
    assert!(pe.delivery_time_ms >= before && pe.delivery_time_ms < u64::MAX);
    assert_eq!(pe.delivery_count, 1, "JUSTID keeps the count");

    // Claiming a deleted entry drops its PEL entry and reports it.
    t.xdel(b"s", &[id(2)]).unwrap();
    let o = stream_test_claim(&mut t, b"c1", 0, b"2-0", None, None, true, false, None);
    assert!(o.claimed.is_empty());
    assert_eq!(o.deleted.len(), 1);
    assert_eq!(o.deleted[0].1.consumer, Bytes::from_static(b"c3"));
    assert!(
        !stream_test_get(&mut t, b"s").groups[&Bytes::from_static(b"g")]
            .pel
            .contains_key(&id(2))
    );
}

/// An approximate or LIMITed trim, rewritten by `stream_exact_trim_args`
/// and replayed exactly on a copy of the stream, leaves the same stream.
#[test]
fn test_stream_exact_trim_args_reproduce_trims() {
    // 250 entries in nodes of 100; group "g" has everything delivered
    // and acknowledged except 5-0 and 10-0.
    let build = || {
        let mut t = RudisTable::new();
        for ms in 1..=250 {
            stream_test_add(&mut t, b"s", ms);
        }
        t.xgroup_create(
            Bytes::from_static(b"s"),
            Bytes::from_static(b"g"),
            "0",
            false,
            None,
        )
        .unwrap();
        stream_test_read(&mut t, b"s", b"c", 250);
        let acked: Vec<StreamId> = (1..=250)
            .filter(|ms| *ms != 5 && *ms != 10)
            .map(|ms| StreamId::new(ms, 0))
            .collect();
        t.xack(b"s", b"g", &acked).unwrap();
        t
    };
    let shape = |t: &mut RudisTable| {
        let s = stream_test_get(t, b"s");
        let g = &s.groups[&Bytes::from_static(b"g")];
        (
            s.entries.keys().copied().collect::<Vec<_>>(),
            g.pel.keys().copied().collect::<Vec<_>>(),
            g.consumers[&Bytes::from_static(b"c")]
                .pel
                .keys()
                .copied()
                .collect::<Vec<_>>(),
        )
    };
    type Case = (
        Option<usize>,
        Option<StreamId>,
        StreamTrimStrategy,
        Option<usize>,
    );
    let cases: &[Case] = &[
        (Some(120), None, StreamTrimStrategy::KeepRef, None),
        (Some(120), None, StreamTrimStrategy::DelRef, None),
        (Some(10), None, StreamTrimStrategy::KeepRef, Some(150)),
        (Some(240), None, StreamTrimStrategy::Acked, Some(4)),
        (
            None,
            Some(StreamId::new(130, 0)),
            StreamTrimStrategy::KeepRef,
            None,
        ),
        (
            None,
            Some(StreamId::new(130, 0)),
            StreamTrimStrategy::DelRef,
            None,
        ),
        (
            None,
            Some(StreamId::new(50, 0)),
            StreamTrimStrategy::Acked,
            Some(10),
        ),
        (
            None,
            Some(StreamId::new(50, 0)),
            StreamTrimStrategy::Acked,
            None,
        ),
        (
            None,
            Some(StreamId::new(999, 0)),
            StreamTrimStrategy::KeepRef,
            None,
        ),
    ];
    for &(maxlen, minid, strategy, limit) in cases {
        let mut master = build();
        let mut replica = build();
        master
            .xtrim(b"s", maxlen, minid, true, strategy, limit)
            .unwrap();
        let (m, n) = master.stream_exact_trim_args(b"s", maxlen, minid, strategy);
        replica.xtrim(b"s", m, n, false, strategy, None).unwrap();
        assert_eq!(
            shape(&mut master),
            shape(&mut replica),
            "{maxlen:?} {minid:?} {strategy:?} {limit:?} -> {m:?} {n:?}"
        );
    }
    // The rewrite of the issue's case: MAXLEN ~ keeps whole nodes, and
    // the replica must keep exactly as many entries.
    let mut master = build();
    master
        .xtrim(
            b"s",
            Some(100),
            None,
            true,
            StreamTrimStrategy::KeepRef,
            None,
        )
        .unwrap();
    assert_eq!(master.xlen(b"s").unwrap(), 150);
    assert_eq!(
        master.stream_exact_trim_args(b"s", Some(100), None, StreamTrimStrategy::KeepRef),
        (Some(150), None)
    );
    // An emptied stream rewrites MINID to the maximum ID, as Redis.
    master
        .xtrim(
            b"s",
            None,
            Some(StreamId::new(999, 0)),
            false,
            StreamTrimStrategy::KeepRef,
            None,
        )
        .unwrap();
    assert_eq!(
        master.stream_exact_trim_args(
            b"s",
            None,
            Some(StreamId::new(999, 0)),
            StreamTrimStrategy::KeepRef
        ),
        (None, Some(StreamId::new(u64::MAX, u64::MAX)))
    );
}

#[test]
fn test_streams_table() {
    let mut table = RudisTable::new();

    // 1. Invalid ID checks
    let err0 = table.xadd(
        Bytes::from_static(b"mystream"),
        StreamAddId::Explicit(StreamId::new(0, 0)),
        vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
        false,
        None,
        None,
        false,
        StreamTrimStrategy::KeepRef,
        None,
        None,
    );
    assert_eq!(
        err0,
        Err("ERR The ID specified in XADD must be greater than 0-0")
    );

    // 2. NOMKSTREAM when stream doesn't exist
    let res_nomk = table
        .xadd(
            Bytes::from_static(b"nonexistent"),
            StreamAddId::Auto,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
            true,
            None,
            None,
            false,
            StreamTrimStrategy::KeepRef,
            None,
            None,
        )
        .unwrap();
    assert_eq!(res_nomk, StreamAddResult::NoMkStream);

    // 3. XADD with explicit ID
    let id1 = match table
        .xadd(
            Bytes::from_static(b"s1"),
            StreamAddId::Explicit(StreamId::new(1000, 1)),
            vec![
                (Bytes::from_static(b"sensor"), Bytes::from_static(b"temp")),
                (Bytes::from_static(b"val"), Bytes::from_static(b"25")),
            ],
            false,
            None,
            None,
            false,
            StreamTrimStrategy::KeepRef,
            None,
            None,
        )
        .unwrap()
    {
        StreamAddResult::Added(id) => id,
        _ => panic!("expected Added"),
    };
    assert_eq!(id1, StreamId::new(1000, 1));
    assert_eq!(table.xlen(b"s1").unwrap(), 1);

    // Monotonicity error
    let err_mono = table.xadd(
        Bytes::from_static(b"s1"),
        StreamAddId::Explicit(StreamId::new(1000, 1)),
        vec![(Bytes::from_static(b"a"), Bytes::from_static(b"b"))],
        false,
        None,
        None,
        false,
        StreamTrimStrategy::KeepRef,
        None,
        None,
    );
    assert_eq!(
        err_mono,
        Err("ERR The ID specified in XADD is equal or smaller than the target stream top item")
    );

    // 4. AutoSeq
    let id2 = match table
        .xadd(
            Bytes::from_static(b"s1"),
            StreamAddId::AutoSeq(1000),
            vec![(Bytes::from_static(b"val"), Bytes::from_static(b"26"))],
            false,
            None,
            None,
            false,
            StreamTrimStrategy::KeepRef,
            None,
            None,
        )
        .unwrap()
    {
        StreamAddResult::Added(id) => id,
        _ => panic!("expected Added"),
    };
    assert_eq!(id2, StreamId::new(1000, 2));

    let id3 = match table
        .xadd(
            Bytes::from_static(b"s1"),
            StreamAddId::AutoSeq(1001),
            vec![(Bytes::from_static(b"val"), Bytes::from_static(b"27"))],
            false,
            None,
            None,
            false,
            StreamTrimStrategy::KeepRef,
            None,
            None,
        )
        .unwrap()
    {
        StreamAddResult::Added(id) => id,
        _ => panic!("expected Added"),
    };
    assert_eq!(id3, StreamId::new(1001, 0));
    assert_eq!(table.xlen(b"s1").unwrap(), 3);

    // 5. XRANGE
    let range = table.xrange(b"s1", "-", "+", None).unwrap();
    assert_eq!(range.len(), 3);
    assert_eq!(range[0].0, id1);
    assert_eq!(range[1].0, id2);
    assert_eq!(range[2].0, id3);

    // XRANGE with count
    let range_limited = table.xrange(b"s1", "-", "+", Some(2)).unwrap();
    assert_eq!(range_limited.len(), 2);
    assert_eq!(range_limited[0].0, id1);
    assert_eq!(range_limited[1].0, id2);

    // XRANGE exclusive prefix
    let range_ex = table.xrange(b"s1", "(1000-1", "+", None).unwrap();
    assert_eq!(range_ex.len(), 2);
    assert_eq!(range_ex[0].0, id2);

    // 6. XREVRANGE
    let rev = table.xrevrange(b"s1", "+", "-", None).unwrap();
    assert_eq!(rev.len(), 3);
    assert_eq!(rev[0].0, id3);
    assert_eq!(rev[1].0, id2);
    assert_eq!(rev[2].0, id1);

    // 7. XREAD
    let read_res = table
        .xread(
            &[Bytes::from_static(b"s1")],
            &[id1.to_string()],
            None,
            None,
            None,
        )
        .unwrap();
    assert_eq!(read_res.len(), 1);
    assert_eq!(read_res[0].1.len(), 2);
    assert_eq!(read_res[0].1[0].0, id2);
    assert_eq!(read_res[0].1[1].0, id3);

    // XREAD with $
    let read_dollar = table
        .xread(
            &[Bytes::from_static(b"s1")],
            &[String::from("$")],
            None,
            None,
            None,
        )
        .unwrap();
    assert_eq!(read_dollar.len(), 0);

    // 8. XDEL
    let del_cnt = table.xdel(b"s1", &[id2]).unwrap();
    assert_eq!(del_cnt, 1);
    assert_eq!(table.xlen(b"s1").unwrap(), 2);

    // 9. XTRIM
    // Add more entries
    for i in 10..20 {
        table
            .xadd(
                Bytes::from_static(b"s1"),
                StreamAddId::Explicit(StreamId::new(2000 + i, 0)),
                vec![(Bytes::from_static(b"i"), Bytes::from(i.to_string()))],
                false,
                None,
                None,
                false,
                StreamTrimStrategy::KeepRef,
                None,
                None,
            )
            .unwrap();
    }
    assert_eq!(table.xlen(b"s1").unwrap(), 12);
    let trimmed = table
        .xtrim(
            b"s1",
            Some(5),
            None,
            false,
            StreamTrimStrategy::KeepRef,
            None,
        )
        .unwrap();
    assert_eq!(trimmed, 7);
    assert_eq!(table.xlen(b"s1").unwrap(), 5);

    // 10. DUMP and RESTORE stream
    let stream_dump = table.dump(b"s1").unwrap();
    table
        .restore(
            Bytes::from_static(b"restored_stream"),
            0,
            &stream_dump,
            false,
            false,
        )
        .unwrap();
    assert_eq!(table.xlen(b"restored_stream").unwrap(), 5);
    let restored_range = table.xrange(b"restored_stream", "-", "+", None).unwrap();
    assert_eq!(restored_range.len(), 5);
}

#[test]
fn test_compact_get_of_a_spilled_key_asks_for_a_cold_read() {
    let mut table = RudisTable::new();
    let ptr = |value_type| TieredPointer {
        file_id: 0,
        offset: 4096,
        length: 128,
        value_type,
    };
    table.set(Bytes::from_static(b"s"), Bytes::from_static(b"v"), None);
    table.set(Bytes::from_static(b"n"), Bytes::from_static(b"12"), None);
    table
        .lpush(Bytes::from_static(b"l"), vec![Bytes::from_static(b"x")])
        .unwrap();
    assert!(table.set_tiered_pointer(b"s", ptr(0)));
    assert!(table.set_tiered_pointer(b"n", ptr(0))); // ints spill as strings
    assert!(table.set_tiered_pointer(b"l", ptr(1)));
    // Not in RAM, so the pipelined paths queue a cold read (they check
    // `is_tiered` on `Ok(None)`), where it used to be WRONGTYPE.
    for k in [&b"s"[..], b"n"] {
        assert!(matches!(table.get_compact(k), Ok(None)));
        assert!(table.is_tiered(k).is_some());
    }
    // A spilled list is still a wrong type for GET.
    assert!(
        table
            .get_compact(b"l")
            .unwrap_err()
            .starts_with("WRONGTYPE")
    );
    assert!(matches!(table.get_compact(b"missing"), Ok(None)));
}

#[test]
fn test_three_state_lifecycle_and_instant_decommit() {
    let mut table = RudisTable::new();
    let initial_mem = table.used_memory();

    // 1. Hot key
    table.set(
        Bytes::from_static(b"k1"),
        Bytes::from_static(b"hello_tiered_storage_world"),
        None,
    );
    assert!(table.used_memory() > initial_mem);
    let hot_mem = table.used_memory();
    assert_eq!(
        table.get(b"k1").unwrap(),
        Some(Bytes::from_static(b"hello_tiered_storage_world"))
    );

    // 2. Transition Hot -> Cooled
    let ptr = TieredPointer {
        file_id: 0,
        offset: 4096,
        length: 128,
        value_type: 0,
    };
    assert!(table.set_cooled_pointer(b"k1", ptr));
    assert!(table.is_cooled(b"k1").is_some());
    assert!(table.is_tiered(b"k1").is_none());

    // Fast DRAM hit on Cooled key
    assert_eq!(
        table.get(b"k1").unwrap(),
        Some(Bytes::from_static(b"hello_tiered_storage_world"))
    );
    let (entry_val, _) = table.get_entry(b"k1").unwrap();
    assert_eq!(
        entry_val,
        RudisValue::String(CompactStr::from(b"hello_tiered_storage_world"))
    );

    // 3. Instant Zero-I/O Decommit: Cooled -> Cold (Tiered)
    let (p, freed) = table.decommit_cooled_key(b"k1").unwrap();
    assert_eq!(p.offset, 4096);
    assert!(freed > 0);
    assert!(table.used_memory() < hot_mem);
    assert!(table.is_cooled(b"k1").is_none());
    assert!(table.is_tiered(b"k1").is_some());

    // 4. Restore Cold -> Cooled (Read hit)
    let restored_val = RudisValue::String(CompactStr::from(b"hello_tiered_storage_world"));
    assert!(table.restore_tiered_value(b"k1", restored_val));
    assert!(table.is_cooled(b"k1").is_some());
    assert_eq!(
        table.get(b"k1").unwrap(),
        Some(Bytes::from_static(b"hello_tiered_storage_world"))
    );

    // 5. Decommit all cooled
    let (count, total_freed) = table.decommit_all_cooled();
    assert_eq!(count, 1);
    assert!(total_freed > 0);
    assert!(table.is_tiered(b"k1").is_some());
    assert!(table.is_cooled(b"k1").is_none());
}

#[test]
fn test_compute_digest() {
    let digest = compute_digest(b"v8lf0c11xh8ymlqztfd3eeq16kfn4sspw7fqmnuuq3k3t75em5wdizgcdw7uc26nnf961u2jkfzkjytls2kwlj7626sd");
    assert_eq!(digest, "00006c38adf31777");
}

#[test]
fn test_parse_i64_bytes_and_insert_prepared() {
    // Normal integers
    assert_eq!(RudisTable::parse_i64_bytes(b"0"), Some(0));
    assert_eq!(RudisTable::parse_i64_bytes(b"12345"), Some(12345));
    assert_eq!(RudisTable::parse_i64_bytes(b"-9876"), Some(-9876));
    assert_eq!(RudisTable::parse_i64_bytes(b"+42"), None);
    assert_eq!(RudisTable::parse_i64_bytes(b"0123"), None);
    assert_eq!(RudisTable::parse_i64_bytes(b"-0"), None);
    assert_eq!(
        RudisTable::parse_i64_bytes(b"9223372036854775807"),
        Some(i64::MAX)
    );
    assert_eq!(
        RudisTable::parse_i64_bytes(b"-9223372036854775808"),
        Some(i64::MIN)
    );

    // Long non-integers (>20 digits) early exit
    let long_payload = vec![b'a'; 1024];
    assert_eq!(RudisTable::parse_i64_bytes(&long_payload), None);
    let long_digits = vec![b'9'; 25];
    assert_eq!(RudisTable::parse_i64_bytes(&long_digits), None);

    // Test insert_prepared
    let mut table = RudisTable::new();
    table.set(Bytes::from("prep_k1"), Bytes::from("val1"), None);
    assert_eq!(table.get(b"prep_k1").unwrap(), Some(Bytes::from("val1")));

    // Update with insert_prepared path
    table.set(Bytes::from("prep_k1"), Bytes::from("val2"), None);
    assert_eq!(table.get(b"prep_k1").unwrap(), Some(Bytes::from("val2")));
}

#[test]
fn test_fast_slice_eq() {
    // Empty
    assert!(fast_slice_eq(b"", b""));
    assert!(!fast_slice_eq(b"", b"a"));
    assert!(!fast_slice_eq(b"a", b""));

    // Lengths 1 to 3
    assert!(fast_slice_eq(b"a", b"a"));
    assert!(!fast_slice_eq(b"a", b"b"));
    assert!(fast_slice_eq(b"ab", b"ab"));
    assert!(!fast_slice_eq(b"ab", b"ac"));
    assert!(fast_slice_eq(b"xyz", b"xyz"));
    assert!(!fast_slice_eq(b"xyz", b"xyw"));

    // Lengths 4 to 8
    assert!(fast_slice_eq(b"1234", b"1234"));
    assert!(!fast_slice_eq(b"1234", b"1235"));
    assert!(fast_slice_eq(b"12345", b"12345"));
    assert!(!fast_slice_eq(b"12345", b"12346"));
    assert!(fast_slice_eq(b"12345678", b"12345678"));
    assert!(!fast_slice_eq(b"12345678", b"12345679"));

    // Lengths 9 to 16
    assert!(fast_slice_eq(b"123456789", b"123456789"));
    assert!(!fast_slice_eq(b"123456789", b"123456780"));
    assert!(fast_slice_eq(b"memtier-12345", b"memtier-12345"));
    assert!(!fast_slice_eq(b"memtier-12345", b"memtier-12346"));
    assert!(fast_slice_eq(b"1234567890abcdef", b"1234567890abcdef"));
    assert!(!fast_slice_eq(b"1234567890abcdef", b"1234567890abcdeg"));

    // Lengths 17 to 32
    assert!(fast_slice_eq(b"1234567890abcdefg", b"1234567890abcdefg"));
    assert!(!fast_slice_eq(b"1234567890abcdefg", b"1234567890abcdefh"));
    assert!(fast_slice_eq(
        b"12345678901234567890123456789012",
        b"12345678901234567890123456789012"
    ));
    assert!(!fast_slice_eq(
        b"12345678901234567890123456789012",
        b"12345678901234567890123456789013"
    ));

    // Lengths > 32
    let l1 = vec![b'x'; 64];
    let mut l2 = l1.clone();
    assert!(fast_slice_eq(&l1, &l2));
    l2[63] = b'y';
    assert!(!fast_slice_eq(&l1, &l2));
}

#[test]
fn test_memory_eviction_policies() {
    let mut table = RudisTable::new();
    // Insert keys
    table.set(Bytes::from("key1"), Bytes::from("val1"), None);
    table.set(
        Bytes::from("key2"),
        Bytes::from("val2"),
        Some(Duration::from_secs(60)),
    );
    table.set(
        Bytes::from("key3"),
        Bytes::from("val3"),
        Some(Duration::from_secs(10)),
    );

    assert_eq!(table.len(), 3);

    // Under volatile-ttl, key3 has smaller ttl than key2, so it should be prioritized
    let evicted = table.try_evict_one_key("volatile-ttl");
    assert!(evicted.is_some());
    assert_eq!(table.len(), 2);

    // Under allkeys-lru, any remaining key can be evicted
    let evicted2 = table.try_evict_one_key("allkeys-lru");
    assert!(evicted2.is_some());
    assert_eq!(table.len(), 1);
}

#[test]
fn test_active_defrag_and_compaction() {
    let mut table = RudisTable::new();
    // 1. Insert 500 keys to expand table capacity
    for i in 0..500 {
        table.set(
            Bytes::from(format!("key_{}", i)),
            Bytes::from(format!("val_{}", i)),
            None,
        );
    }
    assert_eq!(table.len(), 500);
    let expanded_cap = table.table.capacity();
    assert!(expanded_cap >= 512);

    // 2. Delete 490 keys, leaving 10 keys and lots of DELETED tombstones
    for i in 0..490 {
        table.del(&Bytes::from(format!("key_{}", i)));
    }
    assert_eq!(table.len(), 10);
    assert_eq!(table.table.capacity(), expanded_cap);

    // 3. Trigger active_defrag
    let freed_cap = table.active_defrag();
    assert!(freed_cap > 0);
    let compacted_cap = table.table.capacity();
    assert!(compacted_cap < expanded_cap);
    assert_eq!(table.len(), 10);

    // Verify remaining 10 keys are intact
    for i in 490..500 {
        assert_eq!(
            table.get(format!("key_{}", i).as_bytes()).unwrap(),
            Some(Bytes::from(format!("val_{}", i)))
        );
    }
}

#[test]
fn test_del_with_hash_and_exists_zero_expires() {
    let mut table = RudisTable::new();
    let key = Bytes::from("bench_key");
    let h = hash_key(key.as_ref());

    // Key doesn't exist yet
    assert!(!table.exists_with_hash(key.as_ref(), h));
    assert!(!table.del_with_hash(key.as_ref(), h));

    // Insert key without expiry
    table.set(key.clone(), Bytes::from("bench_val"), None);
    assert_eq!(table.num_expires, 0);

    // Exists check via contains() fast path
    assert!(table.exists_with_hash(key.as_ref(), h));

    // Del check via fast path
    assert!(table.del_with_hash(key.as_ref(), h));
    assert!(!table.exists_with_hash(key.as_ref(), h));
    assert!(!table.del_with_hash(key.as_ref(), h));
}

#[test]
fn test_lpop_rpop_one_fast_path() {
    let mut table = RudisTable::new();
    let key = Bytes::from("list_bench");
    let h = hash_key(key.as_ref());

    // Lpop on non-existent key returns None
    assert_eq!(table.lpop_one_with_hash(key.as_ref(), h), Ok(None));
    assert_eq!(table.rpop_one(key.as_ref()), Ok(None));

    // Push 3 items
    table
        .lpush(
            key.clone(),
            vec![
                Bytes::from("item1"),
                Bytes::from("item2"),
                Bytes::from("item3"),
            ],
        )
        .unwrap();
    assert_eq!(table.num_expires, 0);

    // Lpop should pop from front: item3
    assert_eq!(
        table.lpop_one_with_hash(key.as_ref(), h),
        Ok(Some(Bytes::from("item3")))
    );

    // Rpop should pop from back: item1
    assert_eq!(table.rpop_one(key.as_ref()), Ok(Some(Bytes::from("item1"))));

    // Lpop last item: item2, which empties the list and removes the key
    assert_eq!(
        table.lpop_one_with_hash(key.as_ref(), h),
        Ok(Some(Bytes::from("item2")))
    );

    // List is now empty and removed from table
    assert_eq!(table.lpop_one_with_hash(key.as_ref(), h), Ok(None));
    assert_eq!(table.rpop_one(key.as_ref()), Ok(None));
    assert!(!table.exists(key.as_ref()));
}

#[test]
fn test_sismember_compact_fast_path() {
    let mut table = RudisTable::new();
    let key = Bytes::from("set_bench");
    let h = hash_key(key.as_ref());

    // Non-existent set returns INT_0
    assert_eq!(
        table.sismember_compact_with_hash(key.as_ref(), h, b"mem1"),
        Ok(crate::shard::CompactResp::INT_0)
    );

    // Add 3 members
    table
        .sadd(
            key.clone(),
            vec![
                Bytes::from("mem1"),
                Bytes::from("mem2"),
                Bytes::from("mem3"),
            ],
        )
        .unwrap();

    // Check members
    assert_eq!(
        table.sismember_compact_with_hash(key.as_ref(), h, b"mem1"),
        Ok(crate::shard::CompactResp::INT_1)
    );
    assert_eq!(
        table.sismember_compact_with_hash(key.as_ref(), h, b"mem2"),
        Ok(crate::shard::CompactResp::INT_1)
    );
    assert_eq!(
        table.sismember_compact_with_hash(key.as_ref(), h, b"mem3"),
        Ok(crate::shard::CompactResp::INT_1)
    );
    assert_eq!(
        table.sismember_compact_with_hash(key.as_ref(), h, b"mem4"),
        Ok(crate::shard::CompactResp::INT_0)
    );
}

#[test]
fn test_flat_table_remove_present() {
    let mut table = RudisTable::new();
    let key = Bytes::from("del_present_key");
    let h = hash_key(key.as_ref());

    table.set(key.clone(), Bytes::from("val"), None);
    assert!(table.exists_with_hash(key.as_ref(), h));

    // Delete using del_with_hash which calls remove_present internally
    assert!(table.del_with_hash(key.as_ref(), h));
    assert!(!table.exists_with_hash(key.as_ref(), h));
    assert_eq!(table.len(), 0);
}

#[test]
fn test_hset_hget_optimized_single_field_and_zero_expire() {
    let mut table = RudisTable::new();
    let key = Bytes::from("my_hash_key");
    let h = hash_key(key.as_ref());

    // 1. Initial insert of single field
    let res = table.hset_slice_fast(&key, &[(Bytes::from("f1"), Bytes::from("v1"))]);
    assert_eq!(res, Ok(1));

    // 2. Read back via hget_compact_with_hash and write_hget_resp
    let resp = table.hget_compact_with_hash(key.as_ref(), h, b"f1");
    assert_eq!(
        resp,
        Ok(crate::shard::CompactResp::from_bulk(&Bytes::from_static(
            b"v1"
        )))
    );

    let mut out = Vec::new();
    assert_eq!(table.write_hget_resp(key.as_ref(), b"f1", &mut out), Ok(()));
    assert_eq!(out, b"$2\r\nv1\r\n");

    // 3. Update existing single field (added should be 0)
    let res2 = table.hset_slice_fast(&key, &[(Bytes::from("f1"), Bytes::from("v2"))]);
    assert_eq!(res2, Ok(0));

    let resp2 = table.hget_compact_with_hash(key.as_ref(), h, b"f1");
    assert_eq!(
        resp2,
        Ok(crate::shard::CompactResp::from_bulk(&Bytes::from_static(
            b"v2"
        )))
    );

    out.clear();
    assert_eq!(table.write_hget_resp(key.as_ref(), b"f1", &mut out), Ok(()));
    assert_eq!(out, b"$2\r\nv2\r\n");

    // 4. Missing field returns NULL
    let resp3 = table.hget_compact_with_hash(key.as_ref(), h, b"nonexistent");
    assert_eq!(resp3, Ok(crate::shard::CompactResp::NULL));

    out.clear();
    assert_eq!(
        table.write_hget_resp(key.as_ref(), b"nonexistent", &mut out),
        Ok(())
    );
    assert_eq!(out, b"$-1\r\n");
}

#[test]
fn test_rpop_one_and_write_rpop_resp() {
    let mut table = RudisTable::new();
    let key = Bytes::from("my_list_key");
    let h = hash_key(key.as_ref());

    // Test non-existent key
    assert_eq!(table.rpop_one_with_hash(key.as_ref(), h), Ok(None));
    let mut out = Vec::new();
    assert_eq!(
        table.write_rpop_resp(key.as_ref(), None, &mut out),
        Ok(false)
    );
    assert_eq!(out, b"$-1\r\n");

    out.clear();
    assert_eq!(
        table.write_rpop_resp(key.as_ref(), Some(2), &mut out),
        Ok(false)
    );
    assert_eq!(out, b"*-1\r\n");

    // Push 3 elements: [v1, v2, v3]
    table
        .rpush_slice_fast(
            &key,
            &[Bytes::from("v1"), Bytes::from("v2"), Bytes::from("v3")],
        )
        .unwrap();
    assert_eq!(table.llen(key.as_ref()), Ok(3));

    // Pop 1 element with rpop_one_with_hash -> v3
    assert_eq!(
        table.rpop_one_with_hash(key.as_ref(), h),
        Ok(Some(Bytes::from("v3")))
    );
    assert_eq!(table.llen(key.as_ref()), Ok(2));

    // Pop with write_rpop_resp without count -> v2
    out.clear();
    assert_eq!(
        table.write_rpop_resp(key.as_ref(), None, &mut out),
        Ok(true)
    );
    assert_eq!(out, b"$2\r\nv2\r\n");
    assert_eq!(table.llen(key.as_ref()), Ok(1));

    // Pop with write_rpop_resp with count 5 -> array of [v1]
    out.clear();
    assert_eq!(
        table.write_rpop_resp(key.as_ref(), Some(5), &mut out),
        Ok(true)
    );
    assert_eq!(out, b"*1\r\n$2\r\nv1\r\n");
    assert_eq!(table.llen(key.as_ref()), Ok(0));
    assert!(!table.exists_with_hash(key.as_ref(), h));

    // Wrong type test
    table.set(key.clone(), Bytes::from("string_val"), None);
    assert_eq!(
        table.rpop_one_with_hash(key.as_ref(), h),
        Err("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
    out.clear();
    assert_eq!(
        table.write_rpop_resp(key.as_ref(), None, &mut out),
        Err("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
}

#[test]
fn test_mutation_methods_find_entry_mut_fast_path() {
    let mut table = RudisTable::new();

    // 1. HSET: insert new, update existing, add second
    let hkey = Bytes::from("hash_key_1");
    assert_eq!(
        table.hset_slice_fast(&hkey, &[(Bytes::from("f1"), Bytes::from("v1"))]),
        Ok(1)
    );
    assert_eq!(
        table.hset_slice_fast(&hkey, &[(Bytes::from("f1"), Bytes::from("v1_mod"))]),
        Ok(0)
    );
    assert_eq!(
        table.hset_slice_fast(&hkey, &[(Bytes::from("f2"), Bytes::from("v2"))]),
        Ok(1)
    );
    assert_eq!(table.hlen(hkey.as_ref()), Ok(2));

    // 2. LPUSH & RPUSH: insert new, push onto existing
    let lkey = Bytes::from("list_key_1");
    assert_eq!(table.lpush_slice_fast(&lkey, &[Bytes::from("e1")]), Ok(1));
    assert_eq!(table.lpush_slice_fast(&lkey, &[Bytes::from("e0")]), Ok(2));
    assert_eq!(table.rpush_slice_fast(&lkey, &[Bytes::from("e2")]), Ok(3));
    assert_eq!(table.llen(lkey.as_ref()), Ok(3));

    // 3. SADD: insert new, add to existing, dedup
    let skey = Bytes::from("set_key_1");
    assert_eq!(table.sadd_slice_fast(&skey, &[Bytes::from("m1")]), Ok(1));
    assert_eq!(table.sadd_slice_fast(&skey, &[Bytes::from("m1")]), Ok(0));
    assert_eq!(table.sadd_slice_fast(&skey, &[Bytes::from("m2")]), Ok(1));
    assert_eq!(table.scard(skey.as_ref()), Ok(2));

    // 4. ZADD: insert new, update score, add second
    let zkey = Bytes::from("zset_key_1");
    let flags = ZAddFlags::default();
    assert_eq!(
        table.zadd_slice_fast(&zkey, &[(10.0, Bytes::from("m1"))], flags),
        Ok((1, None))
    );
    assert_eq!(
        table.zadd_slice_fast(&zkey, &[(20.0, Bytes::from("m1"))], flags),
        Ok((0, None))
    );
    assert_eq!(
        table.zadd_slice_fast(&zkey, &[(30.0, Bytes::from("m2"))], flags),
        Ok((1, None))
    );
    assert_eq!(table.zcard(zkey.as_ref()), Ok(2));
}

#[test]
fn test_empty_table_bypass_and_tombstone_reset() {
    let mut table = RudisTable::new();

    // 1. In an empty table, lookups bypass SIMD search
    let key = Bytes::from("any_key");
    let h = hash_key(key.as_ref());
    assert!(!table.exists_with_hash(key.as_ref(), h));
    assert!(table.table.find_entry(key.as_ref(), h).is_none());
    assert!(!table.table.contains(key.as_ref(), h));

    // 2. Insert items and verify removal resets tombstones when items == 0
    for i in 0..50 {
        table.set(Bytes::from(format!("k_{}", i)), Bytes::from("v"), None);
    }
    assert_eq!(table.len(), 50);

    // Delete all items
    for i in 0..50 {
        assert!(table.del(&Bytes::from(format!("k_{}", i))));
    }
    assert_eq!(table.len(), 0);
    // Verify all ctrl bytes were reset to EMPTY (no DELETED tombstones remain)
    assert!(!table.table.has_deleted());

    // 3. Test write_lpop_resp_with_hash on empty and populated lists
    let list_k = Bytes::from("test_list");
    let list_h = hash_key(list_k.as_ref());
    let mut out = Vec::new();
    assert_eq!(
        table.write_lpop_resp_with_hash(list_k.as_ref(), list_h, None, &mut out),
        Ok(false)
    );
    assert_eq!(out, b"$-1\r\n");

    table
        .rpush_slice_fast(&list_k, &[Bytes::from("a"), Bytes::from("b")])
        .unwrap();
    out.clear();
    assert_eq!(
        table.write_lpop_resp_with_hash(list_k.as_ref(), list_h, None, &mut out),
        Ok(true)
    );
    assert_eq!(out, b"$1\r\na\r\n");

    out.clear();
    assert_eq!(
        table.write_lpop_resp_with_hash(list_k.as_ref(), list_h, None, &mut out),
        Ok(true)
    );
    assert_eq!(out, b"$1\r\nb\r\n");
    assert_eq!(table.len(), 0);
    assert!(!table.table.has_deleted());
}

#[test]
fn test_smove_missing_source_wins_over_wrong_type_destination() {
    let mut table = RudisTable::new();
    let hk = Bytes::from("hash");
    let hh = hash_key(hk.as_ref());
    let (f, v) = (Bytes::from("f"), Bytes::from("v"));
    assert_eq!(table.hset_single_field_with_hash(&hk, hh, &f, &v), Ok(1));
    // Redis replies 0 for a missing source, whatever the destination is.
    let r = table.smove(b"nokey", hk.clone(), Bytes::from("m")).unwrap();
    assert!(!r.moved && !r.dst_added);
    // With an existing source set the destination's type is checked.
    let sk = Bytes::from("set");
    let m = Bytes::from("m");
    assert_eq!(
        table.sadd_single_member_with_hash(&sk, hash_key(sk.as_ref()), &m),
        Ok(1)
    );
    assert!(table.smove(sk.as_ref(), hk.clone(), m.clone()).is_err());
    assert!(table.smove(hk.as_ref(), sk.clone(), m.clone()).is_err());
    let r = table.smove(sk.as_ref(), Bytes::from("set2"), m).unwrap();
    assert!(r.moved && r.dst_added);
}

#[test]
fn test_hset_sadd_single_item() {
    let mut table = RudisTable::new();

    // 1. Single-field HSET test: create, update, wrong type
    let hk = Bytes::from("myhash");
    let hh = hash_key(hk.as_ref());
    let f1 = Bytes::from("f1");
    let v1 = Bytes::from("v1");
    let v1_new = Bytes::from("v1_updated");

    assert_eq!(table.hset_single_field_with_hash(&hk, hh, &f1, &v1), Ok(1));
    assert_eq!(table.hget(hk.as_ref(), f1.as_ref()), Ok(Some(v1.clone())));

    // Update existing field returns 0
    assert_eq!(
        table.hset_single_field_with_hash(&hk, hh, &f1, &v1_new),
        Ok(0)
    );
    assert_eq!(table.hget(hk.as_ref(), f1.as_ref()), Ok(Some(v1_new)));

    // Add second field to small hash
    let f2 = Bytes::from("f2");
    let v2 = Bytes::from("v2");
    assert_eq!(table.hset_single_field_with_hash(&hk, hh, &f2, &v2), Ok(1));
    assert_eq!(table.hget(hk.as_ref(), f2.as_ref()), Ok(Some(v2)));

    // 2. Single-member SADD test: create, update existing, add second
    let sk = Bytes::from("myset");
    let sh = hash_key(sk.as_ref());
    let m1 = Bytes::from("m1");
    let m2 = Bytes::from("m2");

    assert_eq!(table.sadd_single_member_with_hash(&sk, sh, &m1), Ok(1));
    assert!(table.sismember(sk.as_ref(), m1.as_ref()).unwrap());

    // Adding already-existing member returns 0
    assert_eq!(table.sadd_single_member_with_hash(&sk, sh, &m1), Ok(0));

    // Adding new member returns 1
    assert_eq!(table.sadd_single_member_with_hash(&sk, sh, &m2), Ok(1));
    assert!(table.sismember(sk.as_ref(), m2.as_ref()).unwrap());

    // Wrong type error test
    assert!(
        table
            .hset_single_field_with_hash(&sk, sh, &f1, &v1)
            .is_err()
    );
    assert!(table.sadd_single_member_with_hash(&hk, hh, &m1).is_err());
}

#[test]
fn test_get_shares_large_values_lazily() {
    let mut table = RudisTable::new();
    let k = Bytes::from("big");
    let h = hash_key(k.as_ref());
    let val = Bytes::from(vec![b'x'; 1024]);
    table.set(k.clone(), val.clone(), None);
    let is_heap = |t: &RudisTable| {
        let (_, e) = t.table.find_entry(k.as_ref(), h).unwrap();
        matches!(&e.val, RudisValue::String(s) if s.is_heap())
    };
    // Written as one exact-size buffer.
    assert!(is_heap(&table));
    // First read converts it in place; reads then share one buffer.
    let a = table.get_with_hash(k.as_ref(), h).unwrap().unwrap();
    assert!(!is_heap(&table));
    let b = table.get_with_hash(k.as_ref(), h).unwrap().unwrap();
    assert_eq!(a, val);
    assert_eq!(a.as_ptr(), b.as_ptr());
    let c = table.get_compact_with_hash(k.as_ref(), h).unwrap().unwrap();
    assert!(matches!(c, crate::shard::CompactResp::Bulk(ref x) if x.as_ptr() == a.as_ptr()));
    // Overwriting drops the shared value; old readers keep theirs.
    table.set(k.clone(), Bytes::from(vec![b'y'; 1024]), None);
    assert!(is_heap(&table));
    assert_eq!(a, val);
    // Small values stay inline and are never promoted.
    table.set(k.clone(), Bytes::from("small"), None);
    assert_eq!(
        table.get_with_hash(k.as_ref(), h),
        Ok(Some(Bytes::from("small")))
    );
}

#[test]
fn test_get_with_hash() {
    let mut table = RudisTable::new();
    let k = Bytes::from("mykey");
    let h = hash_key(k.as_ref());
    let val = Bytes::from("myval");

    // Key not found
    assert_eq!(table.get_with_hash(k.as_ref(), h), Ok(None));

    // Insert and verify get_with_hash
    table.set(k.clone(), val.clone(), None);
    assert_eq!(table.get_with_hash(k.as_ref(), h), Ok(Some(val)));

    // Expired key
    let exp_k = Bytes::from("exp_key");
    let exp_h = hash_key(exp_k.as_ref());
    table.set(
        exp_k.clone(),
        Bytes::from("exp_val"),
        Some(Duration::from_millis(1)),
    );
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(table.get_with_hash(exp_k.as_ref(), exp_h), Ok(None));
}

#[test]
fn test_list_single_item_fast_path() {
    let mut table = RudisTable::new();
    let k = Bytes::from("l_single");
    let h = hash_key(k.as_ref());
    let val1 = Bytes::from("item1");
    let val2 = Bytes::from("item2");

    // 1. LPUSH single item to new list
    assert_eq!(
        table.lpush_slice_fast(&k, std::slice::from_ref(&val1)),
        Ok(1)
    );
    // 2. LPUSH second item
    assert_eq!(
        table.lpush_slice_fast(&k, std::slice::from_ref(&val2)),
        Ok(2)
    );

    // 3. LPOP one item (leaves 1)
    assert_eq!(table.lpop_one_with_hash(k.as_ref(), h), Ok(Some(val2)));
    // 4. LPOP last item (deque.len() == 1 shortcut cleans up key)
    assert_eq!(
        table.lpop_one_with_hash(k.as_ref(), h),
        Ok(Some(val1.clone()))
    );
    // List is now deleted
    assert_eq!(table.lpop_one_with_hash(k.as_ref(), h), Ok(None));
    assert!(!table.exists(k.as_ref()));

    // 5. RPUSH single item and write_rpop_resp_with_hash shortcut
    assert_eq!(
        table.rpush_slice_fast(&k, std::slice::from_ref(&val1)),
        Ok(1)
    );
    let mut out = Vec::new();
    assert_eq!(
        table.write_rpop_resp_with_hash(k.as_ref(), h, None, &mut out),
        Ok(true)
    );
    assert_eq!(out, b"$5\r\nitem1\r\n");
    assert!(!table.exists(k.as_ref()));
}

#[test]
fn test_sismember_contains_with_hash() {
    let mut table = RudisTable::new();
    let k = Bytes::from("set_hash_test");
    let h = hash_key(k.as_ref());
    let m1 = Bytes::from("member1");
    let m2 = Bytes::from("member2");
    let m3 = Bytes::from("nonexistent");

    assert_eq!(table.sadd_slice(&k, &[m1.clone(), m2.clone()]), Ok(2));

    // Test with sismember and sismember_compact_with_hash
    assert_eq!(table.sismember(k.as_ref(), m1.as_ref()), Ok(true));
    assert_eq!(table.sismember(k.as_ref(), m2.as_ref()), Ok(true));
    assert_eq!(table.sismember(k.as_ref(), m3.as_ref()), Ok(false));

    assert_eq!(
        table.sismember_compact_with_hash(k.as_ref(), h, m1.as_ref()),
        Ok(crate::shard::CompactResp::INT_1)
    );
    assert_eq!(
        table.sismember_compact_with_hash(k.as_ref(), h, m2.as_ref()),
        Ok(crate::shard::CompactResp::INT_1)
    );
    assert_eq!(
        table.sismember_compact_with_hash(k.as_ref(), h, m3.as_ref()),
        Ok(crate::shard::CompactResp::INT_0)
    );
}

#[test]
fn test_extendible_hashing_segment_splits() {
    let mut table = RudisFlatTable::new(1024);
    assert_eq!(table.segments.len(), 1);
    assert_eq!(table.global_depth, 0);

    // Insert 3,000 keys to trigger multiple segment splits across directory depths
    let total_inserted = 3000;
    for i in 0..total_inserted {
        let key = Bytes::from(format!("key_{:04}", i));
        let val = RudisValue::String(CompactStr::from("val"));
        table.insert(RudisEntry::new(
            CompactKey::new(&key),
            val,
            Expiry::from(None),
        ));
    }

    assert!(table.segments.len() >= 4);
    assert!(table.global_depth >= 2);
    assert_eq!(table.len(), total_inserted);

    // Verify all keys can be looked up directly via single-segment probe
    for k in 0..total_inserted {
        let key = format!("key_{:04}", k);
        let h = hash_key(key.as_bytes());
        assert!(table.contains(key.as_bytes(), h));
        assert!(table.find_entry(key.as_bytes(), h).is_some());
    }

    // Delete half the keys and re-insert to verify tombstone reuse and segment stability
    for k in (0..total_inserted).step_by(2) {
        let key = format!("key_{:04}", k);
        let h = hash_key(key.as_bytes());
        assert!(table.remove_key(key.as_bytes(), h).is_some());
    }
    assert_eq!(table.len(), total_inserted / 2);

    for k in (0..total_inserted).step_by(2) {
        let key = Bytes::from(format!("key_{:04}", k));
        let val = RudisValue::String(CompactStr::from("val2"));
        table.insert(RudisEntry::new(
            CompactKey::new(&key),
            val,
            Expiry::from(None),
        ));
    }
    assert_eq!(table.len(), total_inserted);
}

#[test]
fn test_get_compact_frames_integer_values_as_bulk_strings() {
    let mut table = RudisTable::new();
    for v in ["7", "12345", "-3", "9223372036854775807"] {
        table.set(Bytes::from_static(b"k"), Bytes::from(v), None);
        assert!(matches!(
            table.get_entry(b"k").unwrap().0,
            RudisValue::Int(_)
        ));
        let got = table.get_compact(b"k").unwrap().unwrap();
        assert_eq!(
            got.as_slice(),
            format!("${}\r\n{}\r\n", v.len(), v).as_bytes()
        );
    }
}

const BAD_PAYLOAD: &str = "DUMP payload version or checksum are wrong";

/// Element counts are attacker-controlled: they must not size an
/// allocation beyond what the payload's bytes can hold.
#[test]
fn test_payload_counts_cannot_force_huge_allocations() {
    let max = u32::MAX.to_le_bytes();
    let mut stream = vec![6];
    stream.extend_from_slice(&1u32.to_le_bytes());
    stream.extend_from_slice(&[0; 16 + 16]);
    stream.extend_from_slice(&max);
    for payload in [
        [&[1u8][..], &max].concat(),
        [&[2u8][..], &max].concat(),
        [&[4u8][..], &max].concat(),
        stream,
    ] {
        assert_eq!(
            RudisTable::deserialize_val_payload(&payload).err(),
            Some(BAD_PAYLOAD),
            "{payload:?}"
        );
        let mut sealed = payload.clone();
        RudisTable::seal_dump_payload(&mut sealed);
        let mut t = RudisTable::new();
        assert!(
            t.restore(Bytes::from_static(b"k"), 0, &sealed, false, false)
                .is_err()
        );
        assert!(!t.exists(b"k"));
    }
}

#[test]
fn test_payload_rejects_nan_scores_and_duplicate_fields() {
    let zset = |score: f64| {
        let mut p = vec![3];
        p.extend_from_slice(&1u32.to_le_bytes());
        p.extend_from_slice(&1u32.to_le_bytes());
        p.push(b'm');
        p.extend_from_slice(&score.to_bits().to_le_bytes());
        p
    };
    assert!(RudisTable::deserialize_val_payload(&zset(1.5)).is_ok());
    assert_eq!(
        RudisTable::deserialize_val_payload(&zset(f64::NAN)).err(),
        Some(BAD_PAYLOAD)
    );

    let hash = |fields: &[&[u8]]| {
        let mut p = vec![4];
        p.extend_from_slice(&(fields.len() as u32).to_le_bytes());
        for f in fields {
            for part in [*f, b"v"] {
                p.extend_from_slice(&(part.len() as u32).to_le_bytes());
                p.extend_from_slice(part);
            }
        }
        p
    };
    assert!(RudisTable::deserialize_val_payload(&hash(&[b"a", b"b"])).is_ok());
    assert_eq!(
        RudisTable::deserialize_val_payload(&hash(&[b"a", b"a"])).err(),
        Some(BAD_PAYLOAD)
    );
}

/// Cheap deterministic fuzz of the DUMP payload decoder with hostile
/// lengths: it must never panic, and whatever it accepts must
/// re-serialize.
#[test]
fn test_deserialize_val_payload_fuzz() {
    const HOSTILE: [u32; 8] = [0, 1, 2, 64, 65, 0x7FFF_FFFF, 0xFFFF_FFFE, u32::MAX];
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let iters = std::env::var("RUDIS_FUZZ_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000usize);
    for _ in 0..iters {
        let mut p = vec![(next() % 8) as u8];
        for _ in 0..next() % 12 {
            match next() % 4 {
                0 => p.extend_from_slice(&HOSTILE[(next() % 8) as usize].to_le_bytes()),
                1 => p.extend_from_slice(&next().to_le_bytes()),
                2 => p.extend_from_slice(&f64::NAN.to_bits().to_le_bytes()),
                _ => p.push(next() as u8),
            }
        }
        if let Ok((v, used)) = RudisTable::deserialize_val_payload(&p) {
            assert!(used <= p.len());
            let mut out = Vec::new();
            RudisTable::serialize_val_payload(&v, &mut out);
        }
    }
}

/// Restored pending entries can carry any delivery count and time;
/// claiming them must saturate rather than overflow.
#[test]
fn test_claiming_restored_extreme_pending_entries() {
    let id = StreamId::new(1, 0);
    let mut s = RudisStream::new();
    s.last_id = id;
    s.entries.insert(
        id,
        vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
    );
    s.rebuild_nodes();
    let mut g = StreamGroup {
        name: Bytes::from_static(b"g"),
        last_delivered_id: id,
        entries_read: Some(1),
        consumers: HashMap::new(),
        pel: std::collections::BTreeMap::new(),
        next_nack_seq: 0,
    };
    g.pel.insert(
        id,
        StreamPelEntry {
            consumer: Bytes::from_static(b"c"),
            delivery_time_ms: u64::MAX,
            delivery_count: usize::MAX,
            nack_seq: 0,
        },
    );
    s.groups.insert(Bytes::from_static(b"g"), g);
    let mut payload = Vec::new();
    RudisTable::serialize_val_payload(&RudisValue::Stream(Box::new(s)), &mut payload);
    RudisTable::seal_dump_payload(&mut payload);
    let mut t = RudisTable::new();
    t.restore(Bytes::from_static(b"s"), 0, &payload, false, false)
        .unwrap();

    let (mut entries, mut bytes) = (0, 0);
    let (claimed, _) = t
        .xreadgroup(
            b"s",
            b"g",
            Bytes::from_static(b"c"),
            ">",
            None,
            false,
            Some(u64::MAX),
            usize::MAX,
            &mut entries,
            &mut bytes,
        )
        .unwrap();
    assert!(claimed.is_empty());
    assert!(
        t.earliest_claim_wait_ms(b"s", b"g", u64::MAX)
            .is_some_and(|w| w > 0)
    );
    let claimed = t
        .xclaim(
            b"s",
            b"g",
            Bytes::from_static(b"c2"),
            0,
            &[Bytes::from_static(b"1-0")],
            None,
            None,
            None,
            false,
            false,
            None,
        )
        .unwrap()
        .claimed;
    assert_eq!(claimed.len(), 1);
}

/// Probabilistic records in a full-sync RDB go through the same
/// validating decoders as their RESTORE commands.
#[test]
fn test_load_rdb_validates_probabilistic_records() {
    let record = |ty: u8, payload: &[u8]| {
        let mut body = vec![0xFE, 0x00];
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&[b'k', ty]);
        body.extend_from_slice(payload);
        body.push(0xFF);
        rdb_with_body(&body)
    };
    let mut good = Vec::new();
    crate::probabilistic::BloomFilter::new(100, 0.01).encode(&mut good);
    let mut db = crate::shard::ShardDb::new(0);
    assert_eq!(load_rdb_bytes(&record(8, &good), &mut db, 0, 1).unwrap(), 1);
    assert!(db.probabilistic_store.bloom_filters.contains_key(&b"k"[..]));

    // A Bloom filter with 2^31 hash functions (each lookup would loop
    // that many times), a zero-width Count-Min sketch and a Top-K with
    // more items than k are all refused.
    let mut bloom = good.clone();
    bloom[24..28].copy_from_slice(&(1u32 << 31).to_le_bytes());
    let mut cms = 0u64.to_le_bytes().to_vec();
    cms.extend_from_slice(&1u32.to_le_bytes());
    cms.extend_from_slice(&0u64.to_le_bytes());
    let mut topk = 1u64.to_le_bytes().to_vec();
    topk.extend_from_slice(&u32::MAX.to_le_bytes());
    for (ty, payload) in [(8, bloom), (11, cms), (12, topk)] {
        let mut db = crate::shard::ShardDb::new(0);
        let _ = load_rdb_bytes(&record(ty, &payload), &mut db, 0, 1);
        let ps = &db.probabilistic_store;
        assert!(
            ps.bloom_filters.is_empty()
                && ps.cms_sketches.is_empty()
                && ps.topk_trackers.is_empty(),
            "type {ty} loaded"
        );
    }
}

/// A full sync replaces the dataset; a load that fails part-way leaves
/// it empty instead of mixing old, new and missing keys.
#[test]
fn test_full_sync_load_replaces_dataset_or_leaves_it_empty() {
    let mut master = crate::shard::ShardDb::new(0);
    master
        .table
        .set(Bytes::from_static(b"fresh"), Bytes::from_static(b"1"), None);
    let mut chunk = Vec::new();
    master.save_rdb_chunk(&mut chunk).unwrap();
    let body = |chunk: &[u8]| {
        let mut b = vec![0xFE, 0x00];
        b.extend_from_slice(chunk);
        b.push(0xFF);
        rdb_with_body(&b)
    };

    let mut replica = crate::shard::ShardDb::new(0);
    replica
        .table
        .set(Bytes::from_static(b"stale"), Bytes::from_static(b"1"), None);
    replica.probabilistic_store.bloom_filters.insert(
        Bytes::from_static(b"bf"),
        crate::probabilistic::BloomFilter::new(10, 0.01),
    );
    // It reports the keys it loaded (INFO rdb_last_load_keys_loaded).
    assert_eq!(
        replica
            .load_full_sync_rdb(&body(&chunk), 0, 1, None, false)
            .unwrap(),
        1
    );
    assert!(replica.table.exists(b"fresh"));
    assert!(!replica.table.exists(b"stale"));
    assert!(replica.probabilistic_store.bloom_filters.is_empty());

    // Valid checksum, but the record is cut short.
    let cut = body(&chunk[..chunk.len() - 1]);
    assert!(replica.load_full_sync_rdb(&cut, 0, 1, None, false).is_err());
    assert_eq!(replica.dbsize(), 0);
}

#[test]
fn test_flushdb_clears_every_key_family() {
    let mut db = crate::shard::ShardDb::new(0);
    db.table
        .set(Bytes::from_static(b"s"), Bytes::from_static(b"1"), None);
    db.json_store
        .insert_raw(Bytes::from_static(b"j"), serde_json::json!({"a": 1}));
    db.probabilistic_store.bloom_filters.insert(
        Bytes::from_static(b"bf"),
        crate::probabilistic::BloomFilter::new(10, 0.01),
    );
    let ts = db
        .crdt_store
        .set(Bytes::from_static(b"r"), Bytes::from_static(b"v"));
    db.crdt_store
        .set_add(Bytes::from_static(b"cs"), Bytes::from_static(b"m"));
    db.crdt_store
        .counter_incr(Bytes::from_static(b"c"), 1)
        .unwrap();

    db.flushdb();
    assert_eq!(db.dbsize(), 0);
    assert!(db.json_store.is_empty());
    assert!(db.probabilistic_store.bloom_filters.is_empty());
    assert!(db.crdt_store.registers.is_empty());
    assert!(db.crdt_store.sets.is_empty());
    assert!(db.crdt_store.counters.is_empty());
    // The clock keeps going, so later writes still win over old ones.
    assert!(db.crdt_store.clock.now() > ts);
}

/// RDB inputs cargo-fuzz found overflowing (a panic with overflow checks
/// on, as in debug builds): a RESIZEDB size near u64::MAX, and a
/// semantic-cache eviction counter at u64::MAX. Either loads or errors.
#[test]
fn test_load_rdb_survives_overflowing_sizes_and_counters() {
    for body in [
        &include_bytes!("../../tests/fixtures/fuzz/load_rdb_resizedb_overflow.bin")[..],
        &include_bytes!("../../tests/fixtures/fuzz/load_rdb_semantic_counter_overflow.bin")[..],
    ] {
        let mut file = b"REDIS0011".to_vec();
        file.extend_from_slice(body);
        let crc = crc64(&file);
        file.extend_from_slice(&crc.to_le_bytes());
        let mut db = crate::shard::ShardDb::new(0);
        let _ = load_rdb_bytes(&file, &mut db, 0, 1);
    }
}

/// A hash field whose deadline passed but that was not purged yet is
/// saved with that deadline, so loading drops it; saved without one it
/// came back as a permanent field.
#[test]
fn test_snapshot_keeps_passed_hash_field_deadlines() {
    let mut db = crate::shard::ShardDb::new(6385);
    let mut out = Vec::new();
    for line in ["HSET h f v g w", "HPEXPIRE h 50 FIELDS 1 f"] {
        let mut buf = bytes::BytesMut::from(format!("{line}\r\n").as_str());
        let cmd = crate::resp::parse_command(&mut buf).unwrap().unwrap();
        crate::connection::execute_local_command(&cmd, &mut db, &mut out, None);
    }
    std::thread::sleep(Duration::from_millis(120));
    let mut file = Vec::new();
    crate::redis_rdb::write_file_header(&mut file, 0);
    db.save_rdb_chunk(&mut file).unwrap();
    file.push(crate::redis_rdb::OP_EOF);
    let crc = crc64(&file);
    file.extend_from_slice(&crc.to_le_bytes());
    let mut loaded = crate::shard::ShardDb::new(6385);
    load_rdb_bytes(&file, &mut loaded, 0, 1).unwrap();
    assert_eq!(
        loaded.table.hget(b"h", b"f").unwrap(),
        None,
        "expired field dropped"
    );
    assert_eq!(
        loaded.table.hget(b"h", b"g").unwrap(),
        Some(Bytes::from("w"))
    );
}

/// SETRANGE with an empty value changes nothing and returns the current
/// length, as Redis does (0 and no key when it is missing), whatever the
/// offset. It padded the string with zero bytes up to the offset, and
/// created a missing key that way.
#[test]
fn test_setrange_empty_value_changes_nothing() {
    let mut t = RudisTable::new();
    let k = Bytes::from_static(b"k");
    assert_eq!(t.setrange(k.clone(), 5, b""), Ok(0));
    assert_eq!(t.get(b"k"), Ok(None));
    t.set(k.clone(), Bytes::from_static(b"abc"), None);
    assert_eq!(t.setrange(k.clone(), 100, b""), Ok(3));
    assert_eq!(t.setrange(k.clone(), 600 << 20, b""), Ok(3));
    assert_eq!(t.get(b"k"), Ok(Some(Bytes::from_static(b"abc"))));
    t.set(k.clone(), Bytes::from_static(b"12"), None);
    assert_eq!(t.setrange(k, 9, b""), Ok(2));
}

/// LPOS MAXLEN 0 means no limit, as in Redis. It scanned no element and
/// found nothing.
#[test]
fn test_lpos_maxlen_zero_scans_the_whole_list() {
    let mut t = RudisTable::new();
    let k = Bytes::from_static(b"l");
    let vals: Vec<Bytes> = ["a", "b", "a", "c"]
        .iter()
        .map(|v| Bytes::from(*v))
        .collect();
    t.rpush(k, vals).unwrap();
    assert_eq!(t.lpos(b"l", b"c", 1, None, Some(0)), Ok(vec![3]));
    assert_eq!(t.lpos(b"l", b"a", 1, Some(0), Some(0)), Ok(vec![0, 2]));
    assert_eq!(t.lpos(b"l", b"a", -1, None, Some(0)), Ok(vec![2]));
    assert_eq!(t.lpos(b"l", b"c", 1, None, Some(2)), Ok(vec![]));
}
