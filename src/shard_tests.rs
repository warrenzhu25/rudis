/// An extended record whose key length's low byte is 0xFC..=0xFF (an
/// opcode byte in the legacy format) loads: a vector set element with
/// such a `vec:<set>:<element>` key made the whole RDB unloadable.
#[test]
fn test_ext_records_with_opcode_like_key_lengths_load() {
    let mut db = ShardDb::new(0);
    let prefix = "vec:vs:".len();
    for len in 250..=258 {
        let element = "e".repeat(len - prefix);
        db.vadd(
            "vs",
            Bytes::from(element),
            vec![0.5, 0.25, 0.125],
            None,
            false,
            false,
            false,
        )
        .unwrap();
    }
    let mut chunk = Vec::new();
    db.save_extended_rdb_chunk(&mut chunk);
    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    assert_eq!(restored.vector_indexes.get("vs").map(|i| i.len()), Some(9));
}

#[test]
fn test_keysizes_part_merges_and_formats_like_redis() {
    let mut db = ShardDb::new(0);
    db.set(Bytes::from("s1"), Bytes::from("x"), None);
    db.set(Bytes::from("s2"), Bytes::from(vec![b'x'; 2048]), None);
    db.set(Bytes::from("s3"), Bytes::from(vec![b'x'; 3 << 20]), None);
    let mut all = KeysizesByDb::new();
    merge_keysizes_part(&mut all, db.keysizes_part().as_bytes());
    merge_keysizes_part(&mut all, db.keysizes_part().as_bytes());
    merge_keysizes_part(&mut all, b"0,9,1,1;junk;");
    assert_eq!(
        format_keysizes(&all),
        "# Keysizes\r\ndb0_distrib_strings_sizes:1=2,2K=2,2M=2\r\n"
    );
    assert_eq!(format_keysizes(&KeysizesByDb::new()), "# Keysizes\r\n");
}

use super::*;

/// Replies of packed values come from a shared slab, but each is its
/// own, unchanged by later replies (also across a slab refill), and
/// equals the value's RESP encoding.
#[test]
fn test_packed_value_replies_from_the_slab_stay_intact() {
    let mut replies = Vec::new();
    let mut want = Vec::new();
    // ~1.3 MB of replies: several slabs.
    for i in 0..6000usize {
        let n = crate::compact::HEAP_PACK_MIN + i % 200;
        let v: Vec<u8> = (0..n).map(|j| b'a' + ((i + j) % 26) as u8).collect();
        let s = crate::compact::CompactStr::new(&v);
        if !s.is_heap_packed() {
            continue;
        }
        let mut enc = Vec::new();
        s.write_resp_bulk(&mut enc);
        replies.push(CompactResp::from_compact_str(&s));
        want.push(enc);
    }
    assert!(replies.len() > 2000, "{} packed", replies.len());
    for (r, w) in replies.iter().zip(&want) {
        assert_eq!(r.as_slice(), &w[..]);
        let mut out = Vec::new();
        r.write_to(&mut out);
        assert_eq!(out, *w);
    }
    assert_eq!(replies[17].clone().into_vec(), want[17]);
}

/// With spilled values, an AOF image's walk pauses inside a segment once
/// its step's budget is spent (each spilled value is a disk read on the
/// shard thread; a whole segment of them stalled the shard), and the
/// blocked-client hook reads a spilled value back itself instead of
/// giving up on the image. The image still holds every key once.
#[test]
fn test_aof_image_with_spilled_values() {
    let dir = std::env::temp_dir().join(format!("rudis-img-tier-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        let tm = std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55561, &dir.join("tier"))
                .await
                .unwrap(),
        );
        db.tier_manager = Some(tm.clone());
        let n = 3000;
        for i in 0..n {
            let key = Bytes::from(format!("l{i}"));
            db.rpush(key.clone(), vec![Bytes::from(format!("v{i}"))])
                .unwrap();
            let (payload, val_type) = db.table.get_value_for_spill(&key).unwrap();
            let ptr = tm.stash_record(&key, &payload, val_type).await.unwrap();
            assert!(db.table.set_tiered_pointer(&key, ptr));
        }
        let segments = db.table.segment_count();
        install_aof_image(AofImage::start(&db).unwrap());
        // A blocked client is served on a spilled key: written as is.
        before_write_table(&db.table, 0, b"l7");
        let mut image = Vec::new();
        let mut steps = 0;
        loop {
            let (piece, done) = with_aof_image(|img| img.step(&db, Duration::ZERO, 1 << 30))
                .unwrap()
                .unwrap();
            image.extend(piece.unwrap_or_default());
            steps += 1;
            if done {
                break;
            }
        }
        assert!(
            steps > segments * 2,
            "{steps} steps for {segments} segments: no pause inside a segment"
        );
        image.extend(take_aof_image().unwrap().finish().unwrap());
        let crc = crate::table::crc64(&image);
        image.extend_from_slice(&crc.to_le_bytes());
        let mut loaded = ShardDb::new(0);
        crate::table::load_rdb_bytes(&image, &mut loaded, 0, 1).unwrap();
        assert_eq!(loaded.table.len(), n);
        for i in [0, 7, 1234, n - 1] {
            assert_eq!(
                loaded.lrange(format!("l{i}").as_bytes(), 0, -1).unwrap(),
                vec![Bytes::from(format!("v{i}"))]
            );
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

/// Under `ReplayingWrites` (as DEBUG OBJECT runs) an expired key not
/// yet deleted is still seen, and isn't deleted by the look.
#[test]
fn test_expired_key_visible_while_replaying() {
    let mut db = ShardDb::new(0);
    db.set(
        Bytes::from_static(b"k"),
        Bytes::from_static(b"v"),
        Some(Duration::from_millis(1)),
    );
    std::thread::sleep(Duration::from_millis(5));
    {
        let _raw = crate::connection::ReplayingWrites::new();
        assert!(db.object_encoding(b"k").is_some());
    }
    assert_eq!(db.table.key_has_expire(b"k"), Some(true), "still stored");
    assert!(db.object_encoding(b"k").is_none());
}

/// Keys clients wrote on a writable replica are expired once their TTL
/// passes; those without a TTL (or gone) are just forgotten.
#[test]
fn test_expire_replica_local_keys() {
    let mut db = ShardDb::new(0);
    db.set(
        Bytes::from_static(b"ttl"),
        Bytes::from_static(b"v"),
        Some(Duration::from_millis(1)),
    );
    db.set(
        Bytes::from_static(b"live"),
        Bytes::from_static(b"v"),
        Some(Duration::from_secs(60)),
    );
    db.set(Bytes::from_static(b"plain"), Bytes::from_static(b"v"), None);
    for k in ["ttl", "live", "plain", "missing"] {
        db.replica_local_keys.insert((0, Bytes::from(k)));
    }
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(db.expire_replica_local_keys(), 1);
    assert!(!db.table.key_is_live(b"ttl"));
    assert_eq!(
        db.table.key_has_expire(b"ttl"),
        None,
        "deleted, not just hidden"
    );
    assert!(db.table.key_is_live(b"live") && db.table.key_is_live(b"plain"));
    let left: Vec<_> = db
        .replica_local_keys
        .iter()
        .map(|(_, k)| k.clone())
        .collect();
    assert_eq!(left, vec![Bytes::from_static(b"live")]);
}

/// A full-sync image's buffers are counted in `SYNC_IMAGE_BYTES` (which
/// eviction leaves out) while it exists, are about one piece rather than
/// the 8 MB a rewrite image starts with, are reused once handed back,
/// and stop counting when the image is done. They counted toward
/// maxmemory before, so a replica attaching to a master at its limit
/// made it evict.
#[test]
fn test_sync_image_bytes_are_counted_apart() {
    let _sync_images = SYNC_IMAGE_TEST_LOCK.lock();
    use std::sync::atomic::Ordering::Relaxed;
    let mut db = ShardDb::new(0);
    for i in 0..20_000 {
        db.rpush(
            Bytes::from(format!("l{i}")),
            vec![Bytes::from(vec![b'x'; 300])],
        )
        .unwrap();
    }
    let base = SYNC_IMAGE_BYTES.load(Relaxed);
    start_sync_image(&db, 0, 78).unwrap();
    let held = SYNC_IMAGE_BYTES.load(Relaxed) - base;
    assert!(
        held > 0 && held < 2 << 20,
        "a new sync image holds {held} bytes"
    );
    let mut recycle: Option<Vec<u8>> = None;
    let mut in_flight;
    let mut handed_back = Vec::new();
    let (mut pieces, mut in_reused) = (0, 0);
    loop {
        if let Some(b) = &recycle {
            handed_back.push(b.as_ptr() as usize);
        }
        let (piece, done, held) = sync_image_step(&db, 78, recycle.take()).unwrap();
        // The piece is counted from the moment the image lets it go,
        // not once the caller gets to it.
        assert!(
            SYNC_IMAGE_BYTES.load(Relaxed) - base >= piece.capacity() as i64,
            "a piece out of its image isn't counted"
        );
        in_flight = held;
        if done {
            break;
        }
        assert!(SYNC_IMAGE_BYTES.load(Relaxed) - base < 4 << 20);
        if piece.is_empty() {
            continue;
        }
        pieces += 1;
        if handed_back.contains(&(piece.as_ptr() as usize)) {
            in_reused += 1;
        }
        recycle = Some(piece);
    }
    assert!(pieces >= 4, "only {pieces} pieces");
    // The first two pieces use the image's own buffers; every later one
    // is built in a buffer handed back.
    assert_eq!(
        in_reused,
        pieces - 2,
        "{in_reused} of {pieces} pieces reused a buffer"
    );
    drop(in_flight);
    assert_eq!(
        SYNC_IMAGE_BYTES.load(Relaxed),
        base,
        "a finished image still counts"
    );
}

/// An AOF rewrite image and a full sync's chunk image are built at
/// once on one shard, with writes in between: each stays as of its own
/// start (the write hooks cover both), and the chunk wrapped in a file
/// header and `OP_EOF` loads. One image per thread was all the hooks
/// kept before, so a streamed full sync could not run.
#[test]
fn test_concurrent_images_each_stay_point_in_time() {
    let _sync_images = SYNC_IMAGE_TEST_LOCK.lock();
    let mut db = ShardDb::new(0);
    let key = |i: usize| Bytes::from(format!("l{i}"));
    let n = 2000;
    for i in 0..n {
        db.rpush(key(i), vec![Bytes::from_static(b"a")]).unwrap();
    }
    install_aof_image(AofImage::start(&db).unwrap());
    // Pushed after the rewrite image started, before the sync's.
    before_write(&db, b"l1");
    db.rpush(key(1), vec![Bytes::from_static(b"b")]).unwrap();
    start_sync_image(&db, 0, 99).unwrap();
    // After both started: in neither image.
    for i in [1, 5, n - 1] {
        before_write(&db, format!("l{i}").as_bytes());
        db.rpush(key(i), vec![Bytes::from_static(b"c")]).unwrap();
    }
    let mut chunk = Vec::new();
    let mut rewrite = Vec::new();
    let (mut sync_done, mut rewrite_done) = (false, false);
    let mut round = 0;
    while !(sync_done && rewrite_done) {
        if !sync_done {
            let (piece, done, _held) = sync_image_step(&db, 99, None).unwrap();
            chunk.extend(piece);
            sync_done = done;
        }
        if !rewrite_done {
            let (piece, done) = with_aof_image(|img| img.step(&db, Duration::ZERO, 1 << 30))
                .unwrap()
                .unwrap();
            rewrite.extend(piece.unwrap_or_default());
            rewrite_done = done;
        }
        // More writes mid-walk.
        round += 1;
        let i = (round * 37) % n;
        before_write(&db, format!("l{i}").as_bytes());
        db.rpush(key(i), vec![Bytes::from_static(b"d")]).unwrap();
    }
    rewrite.extend(take_aof_image().unwrap().finish().unwrap());
    assert!(!aof_image_active(), "the sync image is removed when done");
    let mut full = Vec::new();
    crate::redis_rdb::write_file_header(&mut full, 0);
    full.extend(chunk);
    full.push(crate::redis_rdb::OP_EOF);
    let load = |mut image: Vec<u8>| {
        let crc = crate::table::crc64(&image);
        image.extend_from_slice(&crc.to_le_bytes());
        let mut loaded = ShardDb::new(0);
        crate::table::load_rdb_bytes(&image, &mut loaded, 0, 1).unwrap();
        assert_eq!(loaded.table.len(), n);
        loaded
    };
    let (from_sync, from_rewrite) = (load(full), load(rewrite));
    let list = |db: &mut ShardDb, i: usize| db.lrange(format!("l{i}").as_bytes(), 0, -1).unwrap();
    let (a, b) = (Bytes::from_static(b"a"), Bytes::from_static(b"b"));
    let (mut from_sync, mut from_rewrite) = (from_sync, from_rewrite);
    for i in (0..n).step_by(97).chain([1, 5, n - 1]) {
        let want_rewrite = vec![a.clone()];
        let want_sync = if i == 1 {
            vec![a.clone(), b.clone()]
        } else {
            vec![a.clone()]
        };
        assert_eq!(
            list(&mut from_rewrite, i),
            want_rewrite,
            "rewrite image, l{i}"
        );
        assert_eq!(list(&mut from_sync, i), want_sync, "sync image, l{i}");
    }
}

#[test]
fn test_compact_resp_prefetch_leaves_replies_unchanged() {
    let sizes = [0usize, 1, 21, 63, 64, 65, 1024, 4095, 4096, 4097, 100_000];
    for n in sizes {
        let data: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
        let b = Bytes::from(data.clone());
        let variants = [
            CompactResp::Bulk(b.clone()),
            CompactResp::Array1Bulk(b.clone()),
            CompactResp::RawBytes(b.clone()),
            CompactResp::from_vec(data.clone()),
            CompactResp::from_bulk(&b),
        ];
        for r in variants {
            let mut before = Vec::new();
            r.write_to(&mut before);
            r.prefetch();
            let mut after = Vec::new();
            r.write_to(&mut after);
            assert_eq!(before, after, "size {n}");
        }
    }
    // Small and empty replies have nothing to prefetch.
    CompactResp::empty().prefetch();
    CompactResp::NULL.prefetch();
    // A slice of a larger buffer only touches its own range.
    let big = Bytes::from(vec![7u8; 10_000]);
    CompactResp::Bulk(big.slice(9_990..)).prefetch();
}

/// Keys of a `save_rdb_chunk` record stream, in order.
fn chunk_keys(chunk: &[u8]) -> Vec<Bytes> {
    use crate::redis_rdb::{OP_AUX, OP_EXPIRETIME_MS, OP_SELECTDB, Reader, skip_value};
    let mut r = Reader::new(chunk);
    let mut keys = Vec::new();
    while !r.is_empty() {
        match r.u8().unwrap() {
            OP_AUX => {
                r.skip_string().unwrap();
                r.skip_string().unwrap();
            }
            OP_SELECTDB => {
                r.length().unwrap();
            }
            OP_EXPIRETIME_MS => {
                r.take(8).unwrap();
            }
            t => {
                keys.push(r.bytes().unwrap());
                skip_value(t, &mut r).unwrap();
            }
        }
    }
    keys
}

/// A maxmemory eviction is logged as `DEL key` (AOF and replication
/// share `log_shard_mutation`), under a `SELECT` of the DB the key was
/// evicted from, even when that is not the selected DB; otherwise an AOF
/// replay or a replica would resurrect the key.
#[test]
fn eviction_logs_del_in_the_evicted_keys_db() {
    let mut db = ShardDb::new(0);
    db.select_db(3);
    db.table.set(
        Bytes::from_static(b"victim"),
        Bytes::from_static(b"v"),
        None,
    );
    db.select_db(0);
    let prev_tl = crate::connection::CURRENT_DB.get();
    let aof = std::cell::RefCell::new(crate::aof::AofWriter::new_in_memory());

    assert!(db.try_evict_one_key("allkeys-lru", Some(&aof)).is_some());
    assert_eq!(
        aof.borrow().buffer(),
        b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n*2\r\n$3\r\nDEL\r\n$6\r\nvictim\r\n"
    );
    assert_eq!(db.current_db, 0, "selected DB restored");
    assert_eq!(crate::connection::CURRENT_DB.get(), prev_tl);
    db.select_db(3);
    assert!(db.table.is_empty());
    db.select_db(0);

    // A key of the selected DB: DEL goes back to DB 0.
    db.table
        .set(Bytes::from_static(b"k0"), Bytes::from_static(b"v"), None);
    assert!(db.try_evict_one_key("allkeys-random", Some(&aof)).is_some());
    assert!(
        aof.borrow()
            .buffer()
            .ends_with(b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*2\r\n$3\r\nDEL\r\n$2\r\nk0\r\n")
    );
    assert!(db.try_evict_one_key("allkeys-random", Some(&aof)).is_none());
}

/// A SAVE image holds every key as it was when the image started:
/// writes after that (through the write hook) leave it unchanged, keys
/// created later aren't in it, and it is removed once written.
#[test]
fn save_image_holds_the_keys_as_of_its_start() {
    let _g = SYNC_IMAGE_TEST_LOCK.lock();
    let mut db = ShardDb::new(0);
    for i in 0..3000 {
        db.set(
            Bytes::from(format!("k{i}")),
            Bytes::from_static(b"old"),
            None,
        );
    }
    start_save_image(&db).unwrap();
    assert!(aof_image_active());
    // One segment written (kept buffered), the rest not yet.
    let (first, done) = with_image(ImageOwner::Save, |img| {
        img.step(&db, Duration::ZERO, usize::MAX)
    })
    .unwrap()
    .unwrap();
    assert!(!done, "the table takes several steps");
    let mut chunk = first.unwrap_or_default();
    for i in 0..3000 {
        let k = Bytes::from(format!("k{i}"));
        before_write(&db, &k);
        if i % 2 == 0 {
            db.set(k, Bytes::from_static(b"new"), None);
        } else {
            db.del(&k);
        }
    }
    before_write(&db, b"born");
    db.set(Bytes::from_static(b"born"), Bytes::from_static(b"x"), None);
    loop {
        let (piece, done) = image_step(&db, ImageOwner::Save, None).unwrap();
        chunk.extend(piece);
        if done {
            break;
        }
    }
    assert!(!aof_image_active(), "the image is removed when done");
    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    assert_eq!(restored.dbsize(), 3000);
    for i in 0..3000 {
        assert_eq!(
            restored.get(format!("k{i}").as_bytes()).as_deref(),
            Some(&b"old"[..]),
            "k{i}"
        );
    }
    assert!(restored.get(b"born").is_none());
}

/// A SWAPDB while an image is written leaves it as of its start: each
/// table's keys under the database they were in then, with the values
/// they had then, whatever is written to them after the swap.
#[test]
fn save_image_follows_swapdb() {
    let _g = SYNC_IMAGE_TEST_LOCK.lock();
    let mut db = ShardDb::new(0);
    for i in 0..2000 {
        db.set(
            Bytes::from(format!("a{i}")),
            Bytes::from_static(b"old"),
            None,
        );
    }
    db.select_db(1);
    for i in 0..2000 {
        db.set(
            Bytes::from(format!("b{i}")),
            Bytes::from_static(b"old"),
            None,
        );
    }
    db.select_db(0);
    start_save_image(&db).unwrap();
    let (first, _) = with_image(ImageOwner::Save, |img| {
        img.step(&db, Duration::ZERO, usize::MAX)
    })
    .unwrap()
    .unwrap();
    let mut chunk = first.unwrap_or_default();
    db.swap_dbs(0, 1);
    // DB 0 now holds the b keys, DB 1 the a keys: overwrite them all.
    for (idx, prefix) in [(0usize, "b"), (1, "a")] {
        db.select_db(idx);
        crate::connection::CURRENT_DB.set(idx);
        for i in 0..2000 {
            let k = Bytes::from(format!("{prefix}{i}"));
            before_write(&db, &k);
            db.set(k, Bytes::from_static(b"new"), None);
        }
    }
    db.select_db(0);
    crate::connection::CURRENT_DB.set(0);
    loop {
        let (piece, done) = image_step(&db, ImageOwner::Save, None).unwrap();
        chunk.extend(piece);
        if done {
            break;
        }
    }
    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    for (idx, prefix) in [(0usize, "a"), (1, "b")] {
        restored.select_db(idx);
        assert_eq!(restored.dbsize(), 2000, "db {idx}");
        for i in 0..2000 {
            assert_eq!(
                restored.get(format!("{prefix}{i}").as_bytes()).as_deref(),
                Some(&b"old"[..]),
                "db {idx} {prefix}{i}"
            );
        }
    }
}

/// Keys evicted while a SAVE image is written are in it, as in the
/// snapshot Redis's forked child writes.
#[test]
fn save_image_keeps_keys_evicted_meanwhile() {
    let _g = SYNC_IMAGE_TEST_LOCK.lock();
    let mut db = ShardDb::new(0);
    for i in 0..3000 {
        db.set(Bytes::from(format!("k{i}")), Bytes::from_static(b"v"), None);
    }
    start_save_image(&db).unwrap();
    let (first, done) = with_image(ImageOwner::Save, |img| {
        img.step(&db, Duration::ZERO, usize::MAX)
    })
    .unwrap()
    .unwrap();
    assert!(!done);
    let mut chunk = first.unwrap_or_default();
    while db.try_evict_one_key("allkeys-random", None).is_some() {}
    assert_eq!(db.dbsize(), 0);
    loop {
        let (piece, done) = image_step(&db, ImageOwner::Save, None).unwrap();
        chunk.extend(piece);
        if done {
            break;
        }
    }
    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    assert_eq!(restored.dbsize(), 3000);
}

/// Segments split while a snapshot image is written must not get their
/// keys written twice: Redis and Valkey refuse an RDB with a duplicate
/// key.
#[test]
fn image_writes_each_key_once_across_splits() {
    // Builds an image: moves the process-wide SYNC_IMAGE_BYTES that
    // memory-limit tests read.
    let _sync_images = SYNC_IMAGE_TEST_LOCK.lock();
    let mut db = ShardDb::new(0);
    for i in 0..6000 {
        db.table
            .set(Bytes::from(format!("k{i}")), Bytes::from_static(b"v"), None);
    }
    let mut image = AofImage::start_chunk(&db).unwrap();
    let mut next = 6000;
    let mut steps = 0;
    while !image.step(&db, Duration::ZERO, usize::MAX).unwrap().1 {
        steps += 1;
        // Splits while the walk is under way, then let it finish.
        let grow = if steps <= 6 { 1500 } else { 0 };
        for _ in 0..grow {
            db.table.set(
                Bytes::from(format!("k{next}")),
                Bytes::from_static(b"v"),
                None,
            );
            next += 1;
        }
    }
    assert!(steps > 2, "the table has several segments");
    let buf = image.finish().unwrap();
    let keys = chunk_keys(&buf);
    let unique: std::collections::HashSet<&Bytes> = keys.iter().collect();
    assert_eq!(unique.len(), keys.len(), "a key was written twice");
    for i in 0..6000 {
        assert!(
            unique.contains(&Bytes::from(format!("k{i}"))),
            "k{i} missing"
        );
    }
}

/// After a renumbering, keys of already written segments are recognised
/// by their hash bits.
#[test]
fn written_patterns_cover_every_key_of_written_segments() {
    let mut db = ShardDb::new(0);
    for i in 0..5000 {
        db.table
            .set(Bytes::from(format!("k{i}")), Bytes::from_static(b"v"), None);
    }
    let mut written = WrittenPatterns::default();
    let half = db.table.segment_count() / 2;
    for seg in 0..half {
        let (d, bits) = db.table.segment_pattern(seg).unwrap();
        written.insert(d, bits);
    }
    for seg in 0..db.table.segment_count() {
        for e in db.table.segment_entries(seg) {
            let covered = written.covers(u8::MAX, crate::table::key_dir_bits(&e.key));
            assert_eq!(covered, seg < half);
        }
    }
}

#[test]
fn test_fast_integer_formatting() {
    for v in [
        0, 1, 7, 10, 42, 99, 100, 123, 999, 1000, 1234, 9999, 10000, 123456, -1, -42,
    ] {
        let resp = CompactResp::from_integer(v);
        let expected = format!(":{}\r\n", v);
        assert_eq!(
            resp.as_slice(),
            expected.as_bytes(),
            "Failed for integer {}",
            v
        );
    }
}

#[test]
fn test_extended_rdb_save_and_restore() {
    let mut db = ShardDb::new(0);

    // 1. Add JSON
    let _json_key = Bytes::from("user:101");
    assert!(
        db.json_store
            .json_set(
                b"user:101",
                "$",
                r#"{"name":"alice","age":30}"#,
                false,
                false
            )
            .unwrap()
    );

    // 2. Add Bloom filter
    let bf_key = Bytes::from("bloom:test");
    let mut bf = crate::probabilistic::BloomFilter::new(1000, 0.01);
    bf.add(b"item_alpha");
    db.probabilistic_store
        .bloom_filters
        .insert(bf_key.clone(), bf);

    // 3. Add Cuckoo filter
    let cf_key = Bytes::from("cuckoo:test");
    let mut cf = crate::probabilistic::CuckooFilter::new(100);
    cf.add(b"cf_alpha").unwrap();
    db.probabilistic_store
        .cuckoo_filters
        .insert(cf_key.clone(), cf);

    // 4. Add CountMinSketch
    let cms_key = Bytes::from("cms:test");
    let mut cms = crate::probabilistic::CountMinSketch::new(100, 4);
    cms.incr_by(b"packet_loss", 42);
    db.probabilistic_store
        .cms_sketches
        .insert(cms_key.clone(), cms);

    // 5. Add TopK
    let topk_key = Bytes::from("topk:test");
    let mut topk = crate::probabilistic::TopK::new(3);
    topk.add(Bytes::from_static(b"user_vip"), 100);
    db.probabilistic_store
        .topk_trackers
        .insert(topk_key.clone(), topk);

    // 6. Add CRDT registers and counters
    db.crdt_set(
        Bytes::from_static(b"crdt:reg"),
        Bytes::from_static(b"val_crdt"),
    );
    db.crdt_incrby(Bytes::from_static(b"crdt:cnt"), 99).unwrap();

    // 7. Add Vector
    let vec_doc = Bytes::from("doc:1");
    db.vadd(
        "test_idx",
        vec_doc.clone(),
        vec![1.0, 2.0, 3.0],
        Some(crate::vector::VectorMetric::Cosine),
        false,
        false,
        false,
    )
    .unwrap();

    // 8. Add standard entry
    db.set(Bytes::from("regular_key"), Bytes::from("regular_val"), None);

    // Serialize to RDB chunk
    let mut chunk = Vec::new();
    db.save_rdb_chunk(&mut chunk).unwrap();
    assert!(!chunk.is_empty());

    // Restore into new ShardDb
    let mut new_db = ShardDb::new(0);
    new_db
        .restore_rdb_chunk(&chunk)
        .expect("restore_rdb_chunk should succeed");

    // Verify standard key
    assert_eq!(
        new_db.get(b"regular_key").unwrap(),
        Bytes::from("regular_val")
    );

    // Verify JSON
    let json_val = new_db
        .json_store
        .json_get(b"user:101", &["$"])
        .expect("JSON document should exist");
    assert!(json_val.contains("alice"));

    // Verify Bloom filter
    let restored_bf = new_db
        .probabilistic_store
        .bloom_filters
        .get(&bf_key)
        .expect("Bloom filter should exist");
    assert!(restored_bf.contains(b"item_alpha"));
    assert!(!restored_bf.contains(b"nonexistent"));

    // Verify Cuckoo filter
    let restored_cf = new_db
        .probabilistic_store
        .cuckoo_filters
        .get(&cf_key)
        .expect("Cuckoo filter should exist");
    assert!(restored_cf.contains(b"cf_alpha"));
    assert!(!restored_cf.contains(b"nonexistent"));

    // Verify CountMinSketch
    let restored_cms = new_db
        .probabilistic_store
        .cms_sketches
        .get(&cms_key)
        .expect("CMS should exist");
    assert_eq!(restored_cms.query(b"packet_loss"), 42);

    // Verify TopK
    let restored_topk = new_db
        .probabilistic_store
        .topk_trackers
        .get(&topk_key)
        .expect("TopK should exist");
    assert!(restored_topk.query(b"user_vip"));

    // Verify CRDT
    assert_eq!(
        new_db.crdt_get(&Bytes::from_static(b"crdt:reg")),
        Some(Bytes::from_static(b"val_crdt"))
    );
    assert_eq!(
        new_db.crdt_counter_get(&Bytes::from_static(b"crdt:cnt")),
        99
    );

    // Verify Vector
    assert!(new_db.vector_indexes.contains_key("test_idx"));
    let neighbors = new_db.vquery("test_idx", &[1.0, 2.0, 3.0], 1, false);
    assert_eq!(neighbors.len(), 1);
    assert_eq!(neighbors[0].0, vec_doc);
}

#[test]
fn test_compact_resp_estimated_len() {
    assert_eq!(CompactResp::OK.estimated_len(), 5); // +OK\r\n
    assert_eq!(CompactResp::INT_1.estimated_len(), 4); // :1\r\n
    assert_eq!(CompactResp::NULL.estimated_len(), 5); // $-1\r\n

    let bulk = CompactResp::Bulk(Bytes::from("hello"));
    assert!(bulk.estimated_len() >= 5);

    let big = CompactResp::from_vec(vec![0u8; 100]);
    assert_eq!(big.estimated_len(), 100);
}

#[test]
fn test_shard_message_size() {
    assert!(std::mem::size_of::<ShardMessage>() <= 88);
}

/// Moves `key` to the tier the way `Router::spill_local` does.
async fn spill_for_test(db: &mut ShardDb, key: &[u8]) {
    let (payload, val_type) = db.table.get_value_for_spill(key).unwrap();
    let tm = db.tier_manager.clone().unwrap();
    let ptr = tm
        .stash_record(&Bytes::copy_from_slice(key), &payload, val_type)
        .await
        .unwrap();
    assert!(db.table.set_tiered_pointer(key, ptr));
}

#[test]
fn test_dump_of_tiered_key_restores_its_value() {
    let dir = std::env::temp_dir().join(format!("rudis_tier_dump_{}", std::process::id()));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        db.tier_manager = Some(std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55558, &dir)
                .await
                .unwrap(),
        ));
        db.hset(
            Bytes::from_static(b"h"),
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
        )
        .unwrap();
        spill_for_test(&mut db, b"h").await;

        let payload = db.dump(b"h").expect("tiered key dumps");
        let mut other = ShardDb::new(0);
        other
            .restore(Bytes::from_static(b"h2"), 0, &payload, false, false)
            .unwrap();
        assert_eq!(
            other.hget(b"h2", b"f").unwrap(),
            Some(Bytes::from_static(b"v"))
        );
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_rdb_save_keeps_tiered_values_and_types() {
    let dir = std::env::temp_dir().join(format!("rudis_tier_rdb_{}", std::process::id()));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        db.tier_manager = Some(std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55556, &dir)
                .await
                .unwrap(),
        ));
        db.set(
            Bytes::from_static(b"s"),
            Bytes::from_static(b"plain-value"),
            Some(Duration::from_secs(1000)),
        );
        db.hset(
            Bytes::from_static(b"h"),
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
        )
        .unwrap();
        db.zadd(
            Bytes::from_static(b"z"),
            vec![(2.5, Bytes::from_static(b"m"))],
            crate::table::ZAddFlags::default(),
        )
        .unwrap();
        db.set(Bytes::from_static(b"hot"), Bytes::from_static(b"x"), None);
        for k in [&b"s"[..], b"h", b"z"] {
            spill_for_test(&mut db, k).await;
        }

        let mut chunk = Vec::new();
        db.save_rdb_chunk(&mut chunk).unwrap();
        let mut restored = ShardDb::new(0);
        restored.restore_rdb_chunk(&chunk).unwrap();

        assert_eq!(restored.get(b"s"), Some(Bytes::from_static(b"plain-value")));
        assert!(restored.ttl(b"s", false) > 900);
        assert_eq!(
            restored.hget(b"h", b"f").unwrap(),
            Some(Bytes::from_static(b"v"))
        );
        assert_eq!(restored.zscore(b"z", b"m").unwrap(), Some(2.5));
        assert_eq!(restored.get(b"hot"), Some(Bytes::from_static(b"x")));
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_rdb_save_fails_on_unreadable_tiered_key() {
    // Builds an image: moves the process-wide SYNC_IMAGE_BYTES that
    // memory-limit tests read.
    let _sync_images = SYNC_IMAGE_TEST_LOCK.lock();
    let dir = std::env::temp_dir().join(format!("rudis_tier_rdb_fail_{}", std::process::id()));
    let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut db = ShardDb::new(0);
        let tm = std::rc::Rc::new(
            crate::tiering::ShardTierManager::open(0, 55580, &dir)
                .await
                .unwrap(),
        );
        db.tier_manager = Some(tm.clone());
        // Big enough to bypass the in-memory small bins: it is read
        // from the backing file.
        db.set(
            Bytes::from_static(b"lost"),
            Bytes::from(vec![b'v'; 64 * 1024]),
            Some(Duration::from_secs(1000)),
        );
        db.set(Bytes::from_static(b"kept"), Bytes::from_static(b"k"), None);
        spill_for_test(&mut db, b"lost").await;

        // Readable: the save succeeds and keeps the tiered key.
        let mut chunk = Vec::new();
        db.save_rdb_chunk(&mut chunk).unwrap();
        let mut restored = ShardDb::new(0);
        restored.restore_rdb_chunk(&chunk).unwrap();
        assert_eq!(restored.get(b"lost").map(|v| v.len()), Some(64 * 1024));

        // A real fault: the backing file loses its data.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&tm.path)
            .unwrap()
            .set_len(0)
            .unwrap();

        let mut chunk = Vec::new();
        let err = db.save_rdb_chunk(&mut chunk).unwrap_err();
        assert_eq!(err.key, Bytes::from_static(b"lost"));
        assert!(err.to_string().contains("'lost'"), "{err}");

        // The SAVE/BGSAVE image fails the same way, and goes away.
        start_save_image(&db).unwrap();
        let err = loop {
            match image_step(&db, ImageOwner::Save, None) {
                Ok((_, true)) => panic!("saved without the unreadable key"),
                Ok(_) => {}
                Err(e) => break e,
            }
        };
        assert!(err.contains("'lost'"), "{err}");
        assert!(take_image(ImageOwner::Save).is_none());
    });
    let _ = std::fs::remove_dir_all(&dir);
}

fn ft_schema(line: &str) -> crate::search::IndexSchema {
    let mut buf = bytes::BytesMut::from(format!("{line}\r\n").as_str());
    match crate::resp::parse_command(&mut buf) {
        Ok(Some(crate::resp::Command::FtCreate {
            index,
            on_type,
            prefixes,
            fields,
            schema_fields,
        })) => crate::search::IndexSchema {
            name: index,
            on_type,
            prefixes,
            fields: *fields,
            schema_fields: *schema_fields,
        },
        other => panic!("{line}: {other:?}"),
    }
}

fn ft_hits(db: &ShardDb, index: &str, query: &str) -> Vec<String> {
    let idx = db.search_indices.get(index).expect("index defined");
    let ast = crate::search::parse_query(query);
    let (_, hits) =
        crate::search::execute_search(idx, &ast, &crate::search::SearchOptions::default());
    let mut ids: Vec<String> = hits.into_iter().map(|h| h.doc_id).collect();
    ids.sort();
    ids
}

/// Search index definitions are saved in the RDB (the `rudis-ext`
/// field) and the loaded keys are indexed again, wherever the
/// definition sits relative to the keys in the file.
#[test]
fn test_search_index_definitions_survive_rdb_round_trip() {
    let mut db = ShardDb::new(0);
    db.hset(
        Bytes::from_static(b"rdbft:1"),
        vec![(Bytes::from_static(b"title"), Bytes::from_static(b"hello"))],
    )
    .unwrap();
    db.define_search_index(ft_schema(
        "FT.CREATE idx:rdbft ON HASH PREFIX 1 rdbft: SCHEMA title TEXT WEIGHT 2 n NUMERIC SORTABLE",
    ));
    db.hset(
        Bytes::from_static(b"rdbft:2"),
        vec![
            (Bytes::from_static(b"title"), Bytes::from_static(b"hello")),
            (Bytes::from_static(b"n"), Bytes::from_static(b"7")),
        ],
    )
    .unwrap();
    db.reindex_hash_local(b"rdbft:2");
    assert_eq!(ft_hits(&db, "idx:rdbft", "hello"), ["rdbft:1", "rdbft:2"]);

    let mut chunk = Vec::new();
    db.save_rdb_chunk(&mut chunk).unwrap();
    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    let schema = restored.search_indices["idx:rdbft"].schema.clone().unwrap();
    assert!(schema.same_definition(db.search_indices["idx:rdbft"].schema.as_ref().unwrap()));
    assert_eq!(
        ft_hits(&restored, "idx:rdbft", "hello"),
        ["rdbft:1", "rdbft:2"]
    );
    assert_eq!(ft_hits(&restored, "idx:rdbft", "@n:[5 10]"), ["rdbft:2"]);
    let _ = crate::search::drop_search_index("idx:rdbft");
}

/// A full resync (or DEBUG RELOAD) replaces the index definitions with
/// the file's, dropping indexes the file doesn't have.
#[test]
fn test_full_sync_load_replaces_search_indexes() {
    let mut master = ShardDb::new(0);
    master
        .hset(
            Bytes::from_static(b"fsft:1"),
            vec![(Bytes::from_static(b"title"), Bytes::from_static(b"hello"))],
        )
        .unwrap();
    master.define_search_index(ft_schema(
        "FT.CREATE idx:fsft ON HASH PREFIX 1 fsft: SCHEMA title TEXT",
    ));
    let mut file = b"REDIS0011".to_vec();
    master.save_rdb_chunk(&mut file).unwrap();
    file.push(0xFF);
    let crc = crate::table::crc64(&file);
    file.extend_from_slice(&crc.to_le_bytes());

    let mut replica = ShardDb::new(0);
    replica.define_search_index(ft_schema("FT.CREATE idx:fsft_stale ON HASH SCHEMA t TEXT"));
    replica
        .load_full_sync_rdb(&file, 0, 1, None, false)
        .unwrap();
    assert!(!replica.search_indices.contains_key("idx:fsft_stale"));
    assert_eq!(ft_hits(&replica, "idx:fsft", "hello"), ["fsft:1"]);
    let _ = crate::search::drop_search_index("idx:fsft");
    let _ = crate::search::drop_search_index("idx:fsft_stale");
}

#[test]
fn test_llm_quotas_round_trip_through_rdb() {
    let mut db = ShardDb::new(0);
    let key = Bytes::from_static(b"quota:gpt4");
    let r1 = db.llm_quota_reserve(key.clone(), 10, 10_000, 500, Some(60_000));
    assert!(r1.allowed);
    assert_eq!(
        db.llm_quota_settle(&key, r1.reservation_id.unwrap(), 420),
        (true, -80)
    );
    let r2 = db.llm_quota_reserve(key.clone(), 10, 10_000, 300, Some(60_000));
    assert!(r2.allowed);

    let mut chunk = Vec::new();
    db.save_rdb_chunk(&mut chunk).unwrap();

    let mut restored = ShardDb::new(0);
    restored.restore_rdb_chunk(&chunk).unwrap();
    let (active_reqs, used_tok, res_tok, pending_res, window_ms) = restored.llm_quota_info(&key);
    assert_eq!(active_reqs, 2);
    assert_eq!(used_tok, 420);
    assert_eq!(res_tok, 300);
    assert_eq!(pending_res, 1);
    assert_eq!(window_ms, 60_000);
    assert_eq!(
        restored.llm_quota_settle(&key, r2.reservation_id.unwrap(), 250),
        (true, -50)
    );
}
