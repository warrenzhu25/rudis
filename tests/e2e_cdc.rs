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
        status_resp.starts_with("*20\r\n"),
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

// ---------------------------------------------------------------------------
// Mock MySQL v10 + Binlog v4 E2E Test
// ---------------------------------------------------------------------------

fn mysql_write_packet<W: Write>(stream: &mut W, seq_id: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq_id,
    ];
    stream.write_all(&hdr)?;
    stream.write_all(payload)?;
    stream.flush()
}

fn mysql_read_packet<R: Read>(stream: &mut R) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr)?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq = hdr[3];
    let mut payload = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut payload)?;
    }
    Ok((seq, payload))
}

fn mysql_binlog_event_packet(event_type: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let event_size = (19 + body.len()) as u32;
    let mut pkt = Vec::with_capacity(20 + body.len());
    pkt.push(0x00); // OK prefix
    pkt.extend_from_slice(&0u32.to_le_bytes()); // timestamp
    pkt.push(event_type);
    pkt.extend_from_slice(&1u32.to_le_bytes()); // server_id
    pkt.extend_from_slice(&event_size.to_le_bytes());
    pkt.extend_from_slice(&next_pos.to_le_bytes());
    pkt.extend_from_slice(&0u16.to_le_bytes()); // flags
    pkt.extend_from_slice(body);
    pkt
}

fn spawn_mock_mysql_server() -> (u16, mpsc::Sender<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock MySQL");
    let mysql_port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel::<Vec<u8>>();

    thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_nodelay(true);

        // 1. Send MySQL v10 Initial Handshake Packet.
        let mut hs = Vec::new();
        hs.push(10u8); // protocol v10
        hs.extend_from_slice(b"8.0.36-rudis-mock\0");
        hs.extend_from_slice(&1u32.to_le_bytes()); // connection_id
        hs.extend_from_slice(b"12345678"); // auth_plugin_data_part_1 (8B)
        hs.push(0x00); // filler
        hs.extend_from_slice(&0x8201u16.to_le_bytes()); // cap_lo: LONG_PW | PROTOCOL_41 | SECURE_CONN
        hs.push(45u8); // charset utf8mb4
        hs.extend_from_slice(&0x0002u16.to_le_bytes()); // status_flags
        hs.extend_from_slice(&0x0000u16.to_le_bytes()); // cap_hi
        hs.push(21u8); // auth_plugin_data_len
        hs.extend_from_slice(&[0u8; 10]); // reserved
        hs.extend_from_slice(b"abcdefghijkl\0"); // auth_plugin_data_part_2 (12B + NUL)
        if mysql_write_packet(&mut stream, 0, &hs).is_err() {
            return;
        }

        // 2. Read HandshakeResponse41 and send OK (0x00).
        let Ok((seq, resp41)) = mysql_read_packet(&mut stream) else {
            return;
        };
        assert!(resp41.len() >= 32, "truncated HandshakeResponse41");
        let client_flags = u32::from_le_bytes(resp41[0..4].try_into().unwrap());
        assert_ne!(client_flags & 0x0200, 0, "expected CLIENT_PROTOCOL_41");
        assert_ne!(
            client_flags & 0x8000,
            0,
            "expected CLIENT_SECURE_CONNECTION"
        );
        let ok_pkt = [0x00u8, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];
        if mysql_write_packet(&mut stream, seq.wrapping_add(1), &ok_pkt).is_err() {
            return;
        }

        // 3. Read COM_BINLOG_DUMP (0x12).
        let Ok((_cmd_seq, dump_req)) = mysql_read_packet(&mut stream) else {
            return;
        };
        assert_eq!(
            dump_req.first().copied(),
            Some(0x12),
            "expected COM_BINLOG_DUMP"
        );

        // 4. Stream Binlog v4 event packets until channel closes.
        let mut out_seq = 1u8;
        for event_pkt in rx {
            if mysql_write_packet(&mut stream, out_seq, &event_pkt).is_err() {
                break;
            }
            out_seq = out_seq.wrapping_add(1);
        }
        thread::sleep(Duration::from_millis(500));
    });

    (mysql_port, tx)
}

#[test]
fn test_cdc_mysql_binlog_v4_hash_insert_and_delete() {
    let port = 16962;
    start_test_server(port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    let (mysql_port, mysql_tx) = spawn_mock_mysql_server();
    let create_cmd = format!(
        "CDC.CREATE mysql_users SOURCE mysql://u:p@127.0.0.1:{}/app TABLE users KEY user:{{id}} COLUMNS id,name,tier FORMAT HASH\r\n",
        mysql_port
    );
    assert_eq!(send_and_read(&mut conn, create_cmd.as_bytes()), "+OK\r\n");

    // TABLE_MAP_EVENT (19): table_id=77, schema="app", table="users",
    // cols: [LONG (3), VARCHAR (15, meta=200), VARCHAR (15, meta=100)]
    let mut tm = Vec::new();
    tm.extend_from_slice(&77u64.to_le_bytes()[..6]);
    tm.extend_from_slice(&0u16.to_le_bytes());
    tm.push(3);
    tm.extend_from_slice(b"app");
    tm.push(0);
    tm.push(5);
    tm.extend_from_slice(b"users");
    tm.push(0);
    tm.push(3); // 3 columns
    tm.extend_from_slice(&[3u8, 15u8, 15u8]); // LONG, VARCHAR, VARCHAR
    tm.push(4); // metadata_len = 2 + 2
    tm.extend_from_slice(&200u16.to_le_bytes());
    tm.extend_from_slice(&100u16.to_le_bytes());
    tm.push(0x07); // null bitmap

    // WRITE_ROWS_EVENT_V2 (30): insert (7, "Ada", "enterprise")
    let mut wr = Vec::new();
    wr.extend_from_slice(&77u64.to_le_bytes()[..6]);
    wr.extend_from_slice(&0u16.to_le_bytes());
    wr.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len
    wr.push(3); // num_cols
    wr.push(0x07); // all 3 columns present
    wr.push(0x00); // none NULL
    wr.extend_from_slice(&7i32.to_le_bytes());
    wr.push(3);
    wr.extend_from_slice(b"Ada");
    wr.push(10);
    wr.extend_from_slice(b"enterprise");

    // Tx 1: TABLE_MAP + WRITE_ROWS_V2 + XID (next_pos = 0x100)
    mysql_tx
        .send(mysql_binlog_event_packet(19, 0x80, &tm))
        .unwrap();
    mysql_tx
        .send(mysql_binlog_event_packet(30, 0xC0, &wr))
        .unwrap();
    mysql_tx
        .send(mysql_binlog_event_packet(16, 0x100, &1u64.to_le_bytes()))
        .unwrap();

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT mysql_users 0/100 3000\r\n"),
        ":1\r\n"
    );

    let hgetall = send_and_read(&mut conn, b"HGETALL user:7\r\n");
    assert!(
        hgetall.contains("id") && hgetall.contains("7"),
        "got {}",
        hgetall
    );
    assert!(
        hgetall.contains("name") && hgetall.contains("Ada"),
        "got {}",
        hgetall
    );
    assert!(
        hgetall.contains("tier") && hgetall.contains("enterprise"),
        "got {}",
        hgetall
    );

    // Tx 2: DELETE_ROWS_EVENT_V2 (32) deleting user:7 + XID (next_pos = 0x180)
    let mut dr = Vec::new();
    dr.extend_from_slice(&77u64.to_le_bytes()[..6]);
    dr.extend_from_slice(&0u16.to_le_bytes());
    dr.extend_from_slice(&2u16.to_le_bytes());
    dr.push(3);
    dr.push(0x01); // id column present
    dr.push(0x00); // not null
    dr.extend_from_slice(&7i32.to_le_bytes());

    mysql_tx
        .send(mysql_binlog_event_packet(32, 0x140, &dr))
        .unwrap();
    mysql_tx
        .send(mysql_binlog_event_packet(16, 0x180, &2u64.to_le_bytes()))
        .unwrap();

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT mysql_users 0/180 3000\r\n"),
        ":1\r\n"
    );
    assert_eq!(send_and_read(&mut conn, b"EXISTS user:7\r\n"), ":0\r\n");
    assert_eq!(
        send_and_read(&mut conn, b"CDC.DROP mysql_users\r\n"),
        "+OK\r\n"
    );
}

#[test]
fn test_cdc_pg_initial_snapshot_and_checkpoint_resume() {
    let port = 16963;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let ckpt_dir = std::env::temp_dir().join(format!("rudis_cdc_e2e_ckpt_{}", unique));
    rudis::cdc::set_cdc_checkpoint_dir(port, ckpt_dir.clone());

    start_test_server(port, 2);

    // Mock PG server that handles initial `SELECT * FROM items` snapshot before `START_REPLICATION`.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock PG snapshot");
    let pg_port = listener.local_addr().unwrap().port();

    thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_nodelay(true);

        // Read StartupMessage
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            return;
        }
        let startup_len = i32::from_be_bytes(len_buf) as usize;
        let mut startup_body = vec![0u8; startup_len.saturating_sub(4)];
        if stream.read_exact(&mut startup_body).is_err() {
            return;
        }
        let _ = stream.write_all(&pg_frame(b'R', &0i32.to_be_bytes()));
        let _ = stream.write_all(&pg_frame(b'Z', b"I"));
        let _ = stream.flush();

        // Read Simple Query 1: SELECT * FROM items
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
            sql.starts_with("SELECT * FROM items"),
            "expected snapshot SELECT, got {}",
            sql
        );

        // Send RowDescription ('T') for (id, name)
        let mut rd = Vec::new();
        rd.extend_from_slice(&2u16.to_be_bytes());
        for (cname, oid) in [("id", 23u32), ("name", 25u32)] {
            rd.extend_from_slice(cname.as_bytes());
            rd.push(0);
            rd.extend_from_slice(&0u32.to_be_bytes()); // table_oid
            rd.extend_from_slice(&0i16.to_be_bytes()); // attr_num
            rd.extend_from_slice(&oid.to_be_bytes()); // type_oid
            rd.extend_from_slice(&(-1i16).to_be_bytes()); // type_size
            rd.extend_from_slice(&(-1i32).to_be_bytes()); // type_mod
            rd.extend_from_slice(&0i16.to_be_bytes()); // format_code
        }
        let _ = stream.write_all(&pg_frame(b'T', &rd));

        // Send DataRow ('D'): ("1", "Widget")
        let mut dr = Vec::new();
        dr.extend_from_slice(&2u16.to_be_bytes());
        for val in ["1", "Widget"] {
            dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
            dr.extend_from_slice(val.as_bytes());
        }
        let _ = stream.write_all(&pg_frame(b'D', &dr));
        let _ = stream.write_all(&pg_frame(b'C', b"SELECT 1\0"));
        let _ = stream.write_all(&pg_frame(b'Z', b"I"));
        let _ = stream.flush();

        // Read Simple Query 2: START_REPLICATION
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
        assert!(sql.starts_with("START_REPLICATION SLOT "));
        let _ = stream.write_all(&pg_frame(b'W', &[0u8, 0, 0]));

        // Stream 1 WAL commit to advance LSN to 0/50
        let _ = stream.write_all(&pg_copy_xlog_data(0x40, 0x50, &encode_begin(0x50, 1)));
        let _ = stream.write_all(&pg_copy_xlog_data(0x41, 0x50, &encode_commit(0x50, 0x50)));
        let _ = stream.flush();
        thread::sleep(Duration::from_millis(500));
    });

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    let create_cmd = format!(
        "CDC.CREATE snap_items SOURCE postgres://postgres@127.0.0.1:{}/app SLOT s1 PUBLICATION p1 TABLE items KEY item:{{id}} FORMAT HASH SNAPSHOT yes\r\n",
        pg_port
    );
    assert_eq!(send_and_read(&mut conn, create_cmd.as_bytes()), "+OK\r\n");

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT snap_items 0/50 3000\r\n"),
        ":1\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET item:1 name\r\n"),
        "$6\r\nWidget\r\n"
    );

    // Drop persists checkpoint LSN 0/50 to disk.
    assert_eq!(
        send_and_read(&mut conn, b"CDC.DROP snap_items\r\n"),
        "+OK\r\n"
    );
    assert_eq!(
        rudis::cdc::load_checkpoint_lsn(port, "snap_items"),
        Some(0x50)
    );

    let _ = std::fs::remove_dir_all(&ckpt_dir);
}

fn mysql_encode_col_def41(name: &str, col_type: u8) -> Vec<u8> {
    let mut pkt = Vec::new();
    for s in ["def", "app", "users", "users", name, name] {
        pkt.push(s.len() as u8);
        pkt.extend_from_slice(s.as_bytes());
    }
    pkt.push(0x0c); // fixed-length fields length
    pkt.extend_from_slice(&45u16.to_le_bytes()); // charset utf8mb4
    pkt.extend_from_slice(&255u32.to_le_bytes()); // column length
    pkt.push(col_type);
    pkt.extend_from_slice(&0u16.to_le_bytes()); // flags
    pkt.push(0); // decimals
    pkt.extend_from_slice(&0u16.to_le_bytes()); // filler
    pkt
}

fn mysql_encode_text_row(vals: &[Option<&str>]) -> Vec<u8> {
    let mut pkt = Vec::new();
    for v in vals {
        match v {
            None => pkt.push(0xfb),
            Some(s) => {
                pkt.push(s.len() as u8);
                pkt.extend_from_slice(s.as_bytes());
            }
        }
    }
    pkt
}

#[test]
fn test_e2e_cdc_mysql8_tls_caching_sha2_and_initial_snapshot() {
    let port = 16964;
    start_test_server(port, 2);

    let (cert_der, key_der) =
        rudis::tls::generate_self_signed_cert(vec!["localhost".into(), "127.0.0.1".into()])
            .expect("generate self-signed cert");
    let server_cfg =
        rudis::tls::create_server_config(&cert_der, &key_der).expect("create ServerConfig");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock MySQL 8 TLS");
    let mysql_port = listener.local_addr().unwrap().port();

    let server_handle = thread::spawn(move || {
        let Ok((mut tcp, _)) = listener.accept() else {
            return;
        };
        let _ = tcp.set_nodelay(true);
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));

        // 1. Send MySQL 8.0 Initial Handshake v10 advertising CLIENT_SSL + CLIENT_PLUGIN_AUTH
        //    with caching_sha2_password.
        let nonce_part1 = b"12345678";
        let nonce_part2 = b"abcdefghijkl";
        let full_nonce: Vec<u8> = [nonce_part1.as_slice(), nonce_part2.as_slice()].concat();

        let mut hs = Vec::new();
        hs.push(10u8);
        hs.extend_from_slice(b"8.0.36-rudis-tls-mock\0");
        hs.extend_from_slice(&7u32.to_le_bytes()); // connection_id
        hs.extend_from_slice(nonce_part1);
        hs.push(0x00); // filler
        // cap_lo: LONG_PW (0x0001) | PROTOCOL_41 (0x0200) | SSL (0x0800) | SECURE_CONN (0x8000)
        hs.extend_from_slice(&0x8A01u16.to_le_bytes());
        hs.push(45u8); // utf8mb4
        hs.extend_from_slice(&0x0002u16.to_le_bytes()); // status_flags
        // cap_hi: CLIENT_PLUGIN_AUTH (0x0008_0000 -> upper 16 bits = 0x0008)
        hs.extend_from_slice(&0x0008u16.to_le_bytes());
        hs.push(21u8); // auth_plugin_data_len
        hs.extend_from_slice(&[0u8; 10]); // reserved
        hs.extend_from_slice(nonce_part2);
        hs.push(0x00); // trailing NUL of part2 (13 bytes total)
        hs.extend_from_slice(b"caching_sha2_password\0");
        mysql_write_packet(&mut tcp, 0, &hs).expect("write handshake v10");

        // 2. Read 32-byte SSLRequest (seq=1) and verify CLIENT_SSL (0x0800) is set.
        let (ssl_seq, ssl_req) = mysql_read_packet(&mut tcp).expect("read SSLRequest");
        assert_eq!(ssl_seq, 1, "expected SSLRequest seq=1");
        assert_eq!(ssl_req.len(), 32, "expected 32-byte SSLRequest");
        let ssl_flags = u32::from_le_bytes(ssl_req[0..4].try_into().unwrap());
        assert_ne!(ssl_flags & 0x0800, 0, "expected CLIENT_SSL in SSLRequest");

        // 3. Upgrade TCP stream to rustls ServerConnection.
        let server_conn =
            rustls::ServerConnection::new(server_cfg).expect("rustls ServerConnection");
        let mut tls = rustls::StreamOwned::new(server_conn, tcp);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .expect("mock MySQL TLS handshake");
        }

        // 4. Over TLS, read HandshakeResponse41 (seq=2) and verify caching_sha2_password token.
        let (resp_seq, resp41) = mysql_read_packet(&mut tls).expect("read HandshakeResponse41");
        assert_eq!(resp_seq, 2, "expected HandshakeResponse41 seq=2");
        let client_flags = u32::from_le_bytes(resp41[0..4].try_into().unwrap());
        assert_ne!(client_flags & 0x0800, 0, "expected CLIENT_SSL");
        assert_ne!(client_flags & 0x0008_0000, 0, "expected CLIENT_PLUGIN_AUTH");

        // Parse username + auth token from HandshakeResponse41 (starts at offset 32).
        let mut pos = 32;
        while pos < resp41.len() && resp41[pos] != 0 {
            pos += 1;
        }
        assert_eq!(&resp41[32..pos], b"root");
        pos += 1; // skip NUL
        let auth_len = resp41[pos] as usize;
        pos += 1;
        let auth_token = &resp41[pos..pos + auth_len];
        let expected_token = rudis::cdc::caching_sha2_password_scramble("s3cr3t", &full_nonce);
        assert_eq!(
            auth_token,
            expected_token.as_slice(),
            "caching_sha2_password scramble mismatch"
        );

        // 5. Over TLS, send AuthMoreData 0x03 (fast auth succeeded) + OK packet.
        mysql_write_packet(&mut tls, 3, &[0x01, 0x03]).expect("write AuthMoreData 0x03");
        mysql_write_packet(&mut tls, 4, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00])
            .expect("write auth OK");

        // 6. Over TLS, read COM_QUERY (0x03) `SELECT * FROM users` for initial snapshot.
        let (q_seq, q_pkt) = mysql_read_packet(&mut tls).expect("read COM_QUERY");
        assert_eq!(q_seq, 0);
        assert_eq!(q_pkt.first().copied(), Some(0x03), "expected COM_QUERY");
        let sql = String::from_utf8_lossy(&q_pkt[1..]);
        assert_eq!(sql, "SELECT * FROM users");

        // Send text resultset: 3 columns (id, name, tier), EOF, 3 rows, EOF.
        let eof_pkt = [0xfe, 0x00, 0x00, 0x02, 0x00];
        mysql_write_packet(&mut tls, 1, &[3u8]).expect("write col count");
        mysql_write_packet(&mut tls, 2, &mysql_encode_col_def41("id", 3)).expect("col id");
        mysql_write_packet(&mut tls, 3, &mysql_encode_col_def41("name", 15)).expect("col name");
        mysql_write_packet(&mut tls, 4, &mysql_encode_col_def41("tier", 15)).expect("col tier");
        mysql_write_packet(&mut tls, 5, &eof_pkt).expect("col EOF");
        mysql_write_packet(
            &mut tls,
            6,
            &mysql_encode_text_row(&[Some("1"), Some("Alice"), Some("pro")]),
        )
        .expect("row 1");
        mysql_write_packet(
            &mut tls,
            7,
            &mysql_encode_text_row(&[Some("2"), Some("Bob"), Some("free")]),
        )
        .expect("row 2");
        mysql_write_packet(
            &mut tls,
            8,
            &mysql_encode_text_row(&[Some("3"), Some("Carol"), Some("enterprise")]),
        )
        .expect("row 3");
        mysql_write_packet(&mut tls, 9, &eof_pkt).expect("rows EOF");

        // 7. Over TLS, read COM_BINLOG_DUMP (0x12) and stream a live binlog insert.
        let (_, dump_req) = mysql_read_packet(&mut tls).expect("read COM_BINLOG_DUMP");
        assert_eq!(
            dump_req.first().copied(),
            Some(0x12),
            "expected COM_BINLOG_DUMP"
        );

        let mut tm = Vec::new();
        tm.extend_from_slice(&88u64.to_le_bytes()[..6]);
        tm.extend_from_slice(&0u16.to_le_bytes());
        tm.push(3);
        tm.extend_from_slice(b"app");
        tm.push(0);
        tm.push(5);
        tm.extend_from_slice(b"users");
        tm.push(0);
        tm.push(3);
        tm.extend_from_slice(&[3u8, 15u8, 15u8]);
        tm.push(4);
        tm.extend_from_slice(&200u16.to_le_bytes());
        tm.extend_from_slice(&100u16.to_le_bytes());
        tm.push(0x07);

        let mut wr = Vec::new();
        wr.extend_from_slice(&88u64.to_le_bytes()[..6]);
        wr.extend_from_slice(&0u16.to_le_bytes());
        wr.extend_from_slice(&2u16.to_le_bytes());
        wr.push(3);
        wr.push(0x07);
        wr.push(0x00);
        wr.extend_from_slice(&4i32.to_le_bytes());
        wr.push(4);
        wr.extend_from_slice(b"Dave");
        wr.push(3);
        wr.extend_from_slice(b"vip");

        mysql_write_packet(&mut tls, 1, &mysql_binlog_event_packet(19, 0x100, &tm))
            .expect("write TABLE_MAP");
        mysql_write_packet(&mut tls, 2, &mysql_binlog_event_packet(30, 0x180, &wr))
            .expect("write WRITE_ROWS_V2");
        mysql_write_packet(
            &mut tls,
            3,
            &mysql_binlog_event_packet(16, 0x200, &1u64.to_le_bytes()),
        )
        .expect("write XID");

        thread::sleep(Duration::from_millis(500));
    });

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    let create_cmd = format!(
        "CDC.CREATE mysql8_tls SOURCE mysql+tls://root:s3cr3t@127.0.0.1:{}/app?sslmode=require TABLE users KEY user:{{id}} FORMAT HASH SNAPSHOT yes\r\n",
        mysql_port
    );
    assert_eq!(send_and_read(&mut conn, create_cmd.as_bytes()), "+OK\r\n");

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT mysql8_tls 0/200 5000\r\n"),
        ":1\r\n"
    );

    // Verify all 3 initial snapshot rows landed in Rudis Hashes over TLS.
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:1 name\r\n"),
        "$5\r\nAlice\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:1 tier\r\n"),
        "$3\r\npro\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:2 name\r\n"),
        "$3\r\nBob\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:3 tier\r\n"),
        "$10\r\nenterprise\r\n"
    );

    // Verify live binlog row landed with column names auto-discovered from snapshot!
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:4 name\r\n"),
        "$4\r\nDave\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET user:4 tier\r\n"),
        "$3\r\nvip\r\n"
    );

    // Verify CDC.STATUS tracks snapshot_rows = 3 and events_applied = 4.
    let status = send_and_read(&mut conn, b"CDC.STATUS mysql8_tls\r\n");
    assert!(
        status.contains("snapshot_rows\r\n$1\r\n3\r\n"),
        "expected snapshot_rows=3 in CDC.STATUS, got {}",
        status
    );
    assert!(
        status.contains("events_applied\r\n$1\r\n4\r\n"),
        "expected events_applied=4 in CDC.STATUS, got {}",
        status
    );

    assert_eq!(
        send_and_read(&mut conn, b"CDC.DROP mysql8_tls\r\n"),
        "+OK\r\n"
    );
    server_handle
        .join()
        .expect("mock MySQL 8 TLS server thread");
}

#[test]
fn test_e2e_cdc_postgres_tls_sslrequest_upgrade() {
    let port = 16965;
    start_test_server(port, 2);

    let (cert_der, key_der) =
        rudis::tls::generate_self_signed_cert(vec!["localhost".into(), "127.0.0.1".into()])
            .expect("generate self-signed cert");
    let server_cfg =
        rudis::tls::create_server_config(&cert_der, &key_der).expect("create ServerConfig");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock PG TLS");
    let pg_port = listener.local_addr().unwrap().port();

    let server_handle = thread::spawn(move || {
        let Ok((mut tcp, _)) = listener.accept() else {
            return;
        };
        let _ = tcp.set_nodelay(true);
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));

        // 1. Expect 8-byte PG SSLRequest and reply 'S'.
        let mut ssl_req = [0u8; 8];
        tcp.read_exact(&mut ssl_req).expect("read PG SSLRequest");
        assert_eq!(ssl_req, [0x00, 0x00, 0x00, 0x08, 0x04, 0xd2, 0x16, 0x2f]);
        tcp.write_all(b"S")
            .and_then(|_| tcp.flush())
            .expect("write 'S'");

        // 2. Upgrade to TLS.
        let server_conn =
            rustls::ServerConnection::new(server_cfg).expect("rustls ServerConnection");
        let mut tls = rustls::StreamOwned::new(server_conn, tcp);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .expect("mock PG TLS handshake");
        }

        // 3. Read StartupMessage over TLS.
        let mut len_buf = [0u8; 4];
        tls.read_exact(&mut len_buf).expect("read startup len");
        let startup_len = i32::from_be_bytes(len_buf) as usize;
        let mut startup_body = vec![0u8; startup_len.saturating_sub(4)];
        tls.read_exact(&mut startup_body)
            .expect("read startup body");
        assert_eq!(
            i32::from_be_bytes(startup_body[0..4].try_into().unwrap()),
            196608
        );

        tls.write_all(&pg_frame(b'R', &0i32.to_be_bytes())).unwrap();
        tls.write_all(&pg_frame(b'Z', b"I")).unwrap();
        tls.flush().unwrap();

        // 4. Read START_REPLICATION over TLS.
        let mut qhdr = [0u8; 5];
        tls.read_exact(&mut qhdr).expect("read query hdr");
        assert_eq!(qhdr[0], b'Q');
        let qlen = i32::from_be_bytes([qhdr[1], qhdr[2], qhdr[3], qhdr[4]]) as usize;
        let mut qbody = vec![0u8; qlen.saturating_sub(4)];
        tls.read_exact(&mut qbody).expect("read query body");
        assert!(String::from_utf8_lossy(&qbody).starts_with("START_REPLICATION SLOT "));

        tls.write_all(&pg_frame(b'W', &[0u8, 0, 0])).unwrap();
        let rel = encode_relation(
            2001,
            "public",
            "orders",
            &[("id", 23, true), ("item", 25, false)],
        );
        tls.write_all(&pg_copy_xlog_data(0x10, 0x80, &rel)).unwrap();
        tls.write_all(&pg_copy_xlog_data(0x11, 0x80, &encode_begin(0x80, 1)))
            .unwrap();
        tls.write_all(&pg_copy_xlog_data(
            0x12,
            0x80,
            &encode_insert(2001, &[Some("55"), Some("Keyboard")]),
        ))
        .unwrap();
        tls.write_all(&pg_copy_xlog_data(0x13, 0x80, &encode_commit(0x80, 0x80)))
            .unwrap();
        tls.flush().unwrap();

        thread::sleep(Duration::from_millis(500));
    });

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    let create_cmd = format!(
        "CDC.CREATE pg_tls SOURCE postgresql+tls://postgres@127.0.0.1:{}/app?sslmode=require SLOT tls_slot PUBLICATION tls_pub TABLE orders KEY order:{{id}} FORMAT HASH\r\n",
        pg_port
    );
    assert_eq!(send_and_read(&mut conn, create_cmd.as_bytes()), "+OK\r\n");

    assert_eq!(
        send_and_read(&mut conn, b"CDC.WAIT pg_tls 0/80 5000\r\n"),
        ":1\r\n"
    );
    assert_eq!(
        send_and_read(&mut conn, b"HGET order:55 item\r\n"),
        "$8\r\nKeyboard\r\n"
    );
    assert_eq!(send_and_read(&mut conn, b"CDC.DROP pg_tls\r\n"), "+OK\r\n");
    server_handle.join().expect("mock PG TLS server thread");
}
