//! End-to-end tests for Native Built-in PostgreSQL CDC Self-Maintaining Cache.
//!
//! Spins up an in-process mock PostgreSQL v3 logical replication server over TCP
//! that speaks the real PostgreSQL v3 StartupMessage + START_REPLICATION +
//! CopyBothResponse + CopyData(XLogData + pgoutput binary) protocol, streaming
//! transactions to a live Rudis server.

#[macro_use]
mod common;
use common::*;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Mock PostgreSQL v3 + pgoutput binary encoders
// ---------------------------------------------------------------------------

fn pg_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let len = (4 + payload.len()) as i32;
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn pg_copy_xlog_data(wal_start: u64, wal_end: u64, pgoutput: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(25 + pgoutput.len());
    payload.push(b'w'); // XLogData
    payload.extend_from_slice(&wal_start.to_be_bytes());
    payload.extend_from_slice(&wal_end.to_be_bytes());
    payload.extend_from_slice(&0i64.to_be_bytes()); // server_time_us
    payload.extend_from_slice(pgoutput);
    pg_frame(b'd', &payload)
}

fn pg_copy_keepalive(wal_end: u64, reply_requested: bool) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.push(b'k');
    payload.extend_from_slice(&wal_end.to_be_bytes());
    payload.extend_from_slice(&0i64.to_be_bytes());
    payload.push(if reply_requested { 1 } else { 0 });
    pg_frame(b'd', &payload)
}

fn encode_relation(
    rel_id: u32,
    namespace: &str,
    name: &str,
    cols: &[(&str, u32, bool)],
) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'R');
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.extend_from_slice(namespace.as_bytes());
    b.push(0);
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    b.push(b'd'); // replica identity default
    b.extend_from_slice(&(cols.len() as u16).to_be_bytes());
    for &(cname, oid, is_key) in cols {
        b.push(if is_key { 1 } else { 0 });
        b.extend_from_slice(cname.as_bytes());
        b.push(0);
        b.extend_from_slice(&oid.to_be_bytes());
        b.extend_from_slice(&(-1i32).to_be_bytes());
    }
    b
}

fn encode_begin(final_lsn: u64, xid: u32) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'B');
    b.extend_from_slice(&final_lsn.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(&xid.to_be_bytes());
    b
}

fn encode_commit(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'C');
    b.push(0); // flags
    b.extend_from_slice(&commit_lsn.to_be_bytes());
    b.extend_from_slice(&end_lsn.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b
}

fn encode_tuple(vals: &[Option<&str>]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&(vals.len() as u16).to_be_bytes());
    for v in vals {
        match v {
            None => b.push(b'n'),
            Some(s) => {
                b.push(b't');
                b.extend_from_slice(&(s.len() as i32).to_be_bytes());
                b.extend_from_slice(s.as_bytes());
            }
        }
    }
    b
}

fn encode_insert(rel_id: u32, vals: &[Option<&str>]) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'I');
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.push(b'N');
    b.extend_from_slice(&encode_tuple(vals));
    b
}

fn encode_update(
    rel_id: u32,
    old_vals: Option<&[Option<&str>]>,
    new_vals: &[Option<&str>],
) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'U');
    b.extend_from_slice(&rel_id.to_be_bytes());
    if let Some(old) = old_vals {
        b.push(b'K');
        b.extend_from_slice(&encode_tuple(old));
    }
    b.push(b'N');
    b.extend_from_slice(&encode_tuple(new_vals));
    b
}

fn encode_delete(rel_id: u32, old_vals: &[Option<&str>]) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'D');
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.push(b'K');
    b.extend_from_slice(&encode_tuple(old_vals));
    b
}

/// Spawns a mock PostgreSQL v3 logical replication server on an ephemeral localhost port.
/// Each frame pushed to the returned `Sender<Vec<u8>>` is written directly to the connected
/// replication client after handshake + `START_REPLICATION`.
fn spawn_mock_pg_server() -> (u16, mpsc::Sender<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock PG");
    let pg_port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel::<Vec<u8>>();

    thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_nodelay(true);

        // 1. Read StartupMessage (4-byte length + body).
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            return;
        }
        let startup_len = i32::from_be_bytes(len_buf) as usize;
        let mut startup_body = vec![0u8; startup_len.saturating_sub(4)];
        if stream.read_exact(&mut startup_body).is_err() {
            return;
        }
        // Verify protocol 3.0 and replication=database parameter.
        assert_eq!(
            i32::from_be_bytes(startup_body[0..4].try_into().unwrap()),
            196608
        );
        let params_str = String::from_utf8_lossy(&startup_body[4..]);
        assert!(
            params_str.contains("replication\0database\0"),
            "expected replication=database in startup params, got {:?}",
            params_str
        );

        // Send AuthenticationOk ('R', 0) + ReadyForQuery ('Z', 'I').
        let _ = stream.write_all(&pg_frame(b'R', &0i32.to_be_bytes()));
        let _ = stream.write_all(&pg_frame(b'Z', b"I"));
        let _ = stream.flush();

        // 2. Read Simple Query ('Q'): START_REPLICATION SLOT ...
        let mut qhdr = [0u8; 5];
        if stream.read_exact(&mut qhdr).is_err() {
            return;
        }
        assert_eq!(qhdr[0], b'Q');
        let qlen = i32::from_be_bytes([qhdr[1], qhdr[2], qhdr[3], qhdr[4]]) as usize;
        let mut qbody = vec![0u8; qlen.saturating_sub(4)];
        if stream.read_exact(&mut qbody).is_err() {
            return;
        }
        let sql = String::from_utf8_lossy(&qbody);
        assert!(
            sql.starts_with("START_REPLICATION SLOT "),
            "unexpected replication SQL: {}",
            sql
        );

        // Send CopyBothResponse ('W'): format=0, ncols=0.
        let _ = stream.write_all(&pg_frame(b'W', &[0u8, 0, 0]));
        let _ = stream.flush();

        // 3. Stream queued frames to the CDC client until channel closes.
        for frame in rx {
            if stream.write_all(&frame).is_err() || stream.flush().is_err() {
                break;
            }
        }
        // Keep socket open briefly while test finishes reading status/drop.
        thread::sleep(Duration::from_millis(500));
    });

    (pg_port, tx)
}

#[test]
fn test_cdc_hash_invalidate_wait_and_lifecycle() {
    let port = 16961;
    start_test_server(port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // -----------------------------------------------------------------------
    // (a) HASH mode: Insert -> HGETALL, Update (with NULL HDEL), Delete -> DEL
    // -----------------------------------------------------------------------
    let (pg_port_hash, pg_tx_hash) = spawn_mock_pg_server();
    let create_cmd = format!(
        "CDC.CREATE users SOURCE postgres://postgres:pw@127.0.0.1:{}/app SLOT rudis_slot PUBLICATION rudis_pub TABLE users KEY user:{{id}} FORMAT HASH STARTLSN 0/0 CONSISTENCY STRONG\r\n",
        pg_port_hash
    );
    assert_eq!(send_and_read(&mut conn, create_cmd.as_bytes()), "+OK\r\n");

    let rel_users = encode_relation(
        1001,
        "public",
        "users",
        &[("id", 23, true), ("name", 25, false), ("role", 25, false)],
    );

    // Tx 1 (LSN 0/100): Relation + Insert user:42
    pg_tx_hash
        .send(pg_copy_xlog_data(0x90, 0x100, &rel_users))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(0x91, 0x100, &encode_begin(0x100, 1)))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(
            0x92,
            0x100,
            &encode_insert(1001, &[Some("42"), Some("Alice"), Some("admin")]),
        ))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(0x93, 0x100, &encode_commit(0x100, 0x100)))
        .unwrap();

    // Wait for LSN 0/100 via CDC.WAIT
    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT users 0/100 3000\r\n"),
        ":1\r\n"
    );

    // Verify HGETALL user:42
    let hgetall = send_and_read(&mut conn, b"HGETALL user:42\r\n");
    assert!(
        hgetall.contains("id") && hgetall.contains("42"),
        "got {}",
        hgetall
    );
    assert!(
        hgetall.contains("name") && hgetall.contains("Alice"),
        "got {}",
        hgetall
    );
    assert!(
        hgetall.contains("role") && hgetall.contains("admin"),
        "got {}",
        hgetall
    );

    // Send a keepalive requesting standby status update to exercise 'k' -> 'r'
    pg_tx_hash.send(pg_copy_keepalive(0x100, true)).unwrap();

    // Tx 2 (LSN 0/150): Update user:42 (name -> Alicia, role -> NULL => HDEL role)
    pg_tx_hash
        .send(pg_copy_xlog_data(0x110, 0x150, &encode_begin(0x150, 2)))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(
            0x111,
            0x150,
            &encode_update(
                1001,
                Some(&[Some("42"), None, None]),
                &[Some("42"), Some("Alicia"), None],
            ),
        ))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(
            0x112,
            0x150,
            &encode_commit(0x150, 0x150),
        ))
        .unwrap();

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT users 0/150 3000\r\n"),
        ":1\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:42 name\r\n"),
        "$6\r\nAlicia\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:42 role\r\n"),
        "$-1\r\n"
    );

    // Tx 3 (LSN 0/180): Delete user:42
    pg_tx_hash
        .send(pg_copy_xlog_data(0x160, 0x180, &encode_begin(0x180, 3)))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(
            0x161,
            0x180,
            &encode_delete(1001, &[Some("42"), None, None]),
        ))
        .unwrap();
    pg_tx_hash
        .send(pg_copy_xlog_data(
            0x162,
            0x180,
            &encode_commit(0x180, 0x180),
        ))
        .unwrap();

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT users 0/180 3000\r\n"),
        ":1\r\n"
    );
    assert_eq!(send_and_read(&mut conn, b"EXISTS user:42\r\n"), ":0\r\n");

    // -----------------------------------------------------------------------
    // (c) Zero-spin CDC.WAIT barrier: block BEFORE Commit(0/200), wake immediately
    // -----------------------------------------------------------------------
    let tx_for_barrier = pg_tx_hash.clone();
    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        tx_for_barrier
            .send(pg_copy_xlog_data(0x190, 0x200, &encode_begin(0x200, 4)))
            .unwrap();
        tx_for_barrier
            .send(pg_copy_xlog_data(
                0x191,
                0x200,
                &encode_insert(1001, &[Some("99"), Some("BarrierBob"), Some("user")]),
            ))
            .unwrap();
        tx_for_barrier
            .send(pg_copy_xlog_data(
                0x192,
                0x200,
                &encode_commit(0x200, 0x200),
            ))
            .unwrap();
    });

    let t0 = Instant::now();
    let wait_resp = send_and_read(&mut conn, b"CDC.WAIT users 0/200 3000\r\n");
    let elapsed = t0.elapsed();
    releaser.join().unwrap();

    assert_eq!(wait_resp, ":1\r\n");
    assert!(
        elapsed < Duration::from_millis(1500),
        "CDC.WAIT should wake promptly upon Commit(0/200), took {:?}",
        elapsed
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:99 name\r\n"),
        "$10\r\nBarrierBob\r\n"
    );

    // -----------------------------------------------------------------------
    // (b) INVALIDATE mode: invalidates existing cached key, never inserts cold rows
    // -----------------------------------------------------------------------
    assert_eq!(
        send_and_read(&mut conn, b"SET inv_user:100 cached_v1\r\n"),
        "+OK\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"EXISTS inv_user:200\r\n"),
        ":0\r\n"
    );

    let (pg_port_inv, pg_tx_inv) = spawn_mock_pg_server();
    let create_inv = format!(
        "CDC.CREATE users_inv SOURCE postgres://postgres@127.0.0.1:{}/app SLOT inv_slot PUBLICATION inv_pub TABLE users KEY inv_user:{{id}} FORMAT INVALIDATE\r\n",
        pg_port_inv
    );
    assert_eq!(send_and_read(&mut conn, create_inv.as_bytes()), "+OK\r\n");

    pg_tx_inv
        .send(pg_copy_xlog_data(0x10, 0x50, &rel_users))
        .unwrap();
    pg_tx_inv
        .send(pg_copy_xlog_data(0x11, 0x50, &encode_begin(0x50, 10)))
        .unwrap();
    pg_tx_inv
        .send(pg_copy_xlog_data(
            0x12,
            0x50,
            &encode_update(
                1001,
                Some(&[Some("100"), None, None]),
                &[Some("100"), Some("Updated"), Some("user")],
            ),
        ))
        .unwrap();
    pg_tx_inv
        .send(pg_copy_xlog_data(
            0x13,
            0x50,
            &encode_insert(1001, &[Some("200"), Some("ColdRow"), Some("user")]),
        ))
        .unwrap();
    pg_tx_inv
        .send(pg_copy_xlog_data(0x14, 0x50, &encode_commit(0x50, 0x50)))
        .unwrap();

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT users_inv 0/50 3000\r\n"),
        ":1\r\n"
    );
    // Existing cached key must be invalidated
    assert_eq!(send_and_read(&mut conn, b"GET inv_user:100\r\n"), "$-1\r\n");
    // Cold row must NOT be inserted into RAM
    assert_eq!(
        send_and_read(&mut conn, b"EXISTS inv_user:200\r\n"),
        ":0\r\n"
    );

    // -----------------------------------------------------------------------
    // (d) CDC.STATUS, CDC.LIST, CDC.PAUSE, CDC.RESUME, CDC.DROP
    // -----------------------------------------------------------------------
    let list_resp = send_and_read(&mut conn, b"CDC.LIST\r\n");
    assert!(list_resp.contains("users\r\n"), "CDC.LIST: {}", list_resp);
    assert!(
        list_resp.contains("users_inv\r\n"),
        "CDC.LIST: {}",
        list_resp
    );

    let status_resp = send_and_read(&mut conn, b"CDC.STATUS users\r\n");
    assert!(
        status_resp.starts_with("*18\r\n"),
        "CDC.STATUS: {}",
        status_resp
    );
    assert!(
        status_resp.contains("name\r\n$5\r\nusers\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("table\r\n$5\r\nusers\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("format\r\n$4\r\nHASH\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("consistency\r\n$6\r\nSTRONG\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("applied_lsn\r\n$5\r\n0/200\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("events_applied\r\n$1\r\n4\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("errors\r\n$1\r\n0\r\n"),
        "status: {}",
        status_resp
    );
    assert!(
        status_resp.contains("lag_ms\r\n"),
        "status: {}",
        status_resp
    );

    assert_eq!(send_and_read(&mut conn, b"CDC.PAUSE users\r\n"), "+OK\r\n");
    let paused_status = send_and_read(&mut conn, b"CDC.STATUS users\r\n");
    assert!(
        paused_status.contains("state\r\n$6\r\npaused\r\n"),
        "expected paused state: {}",
        paused_status
    );

    assert_eq!(send_and_read(&mut conn, b"CDC.RESUME users\r\n"), "+OK\r\n");
    let resumed_status = send_and_read(&mut conn, b"CDC.STATUS users\r\n");
    assert!(
        resumed_status.contains("state\r\n$9\r\nstreaming\r\n"),
        "expected streaming state: {}",
        resumed_status
    );

    assert_eq!(send_and_read(&mut conn, b"CDC.DROP users\r\n"), "+OK\r\n");
    assert_eq!(
        send_and_read(&mut conn, b"CDC.DROP users_inv\r\n"),
        "+OK\r\n"
    );
    assert_eq!(send_and_read(&mut conn, b"CDC.LIST\r\n"), "*0\r\n");
}
