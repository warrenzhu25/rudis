//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_xinfo(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xinfo(sub) = cmd else {
        unreachable!()
    };
    match sub {
        crate::resp::XinfoSubcommand::Stream(key) => match db.xinfo_stream(key) {
            Ok(info) => {
                write_resp_array_header(out, 32);
                write_resp_bulk(out, b"length");
                write_resp_integer(out, info.length as i64);
                write_resp_bulk(out, b"radix-tree-keys");
                write_resp_integer(out, info.radix_tree_keys as i64);
                write_resp_bulk(out, b"radix-tree-nodes");
                write_resp_integer(out, info.radix_tree_nodes as i64);
                write_resp_bulk(out, b"last-generated-id");
                let last_id_str = info.last_generated_id.to_string();
                write_resp_bulk(out, last_id_str.as_bytes());
                write_resp_bulk(out, b"max-deleted-entry-id");
                let max_del_str = info.max_deleted_entry_id.to_string();
                write_resp_bulk(out, max_del_str.as_bytes());
                write_resp_bulk(out, b"entries-added");
                write_resp_integer(out, info.entries_added as i64);
                write_resp_bulk(out, b"recorded-first-entry-id");
                let rec_first_str = info.recorded_first_entry_id.unwrap_or_default().to_string();
                write_resp_bulk(out, rec_first_str.as_bytes());
                write_resp_bulk(out, b"groups");
                write_resp_integer(out, info.groups as i64);
                write_resp_bulk(out, b"first-entry");
                if let Some((id, fields)) = &info.first_entry {
                    write_resp_array_header(out, 2);
                    let id_s = id.to_string();
                    write_resp_bulk(out, id_s.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, f);
                        write_resp_bulk(out, v);
                    }
                } else {
                    write_resp_null_array(out);
                }
                write_resp_bulk(out, b"last-entry");
                if let Some((id, fields)) = &info.last_entry {
                    write_resp_array_header(out, 2);
                    let id_s = id.to_string();
                    write_resp_bulk(out, id_s.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, f);
                        write_resp_bulk(out, v);
                    }
                } else {
                    write_resp_null_array(out);
                }
                write_resp_bulk(out, b"pids-tracked");
                write_resp_integer(out, info.pids_tracked as i64);
                write_resp_bulk(out, b"iids-tracked");
                write_resp_integer(out, info.iids_tracked as i64);
                write_resp_bulk(out, b"iids-added");
                write_resp_integer(out, info.iids_added as i64);
                write_resp_bulk(out, b"iids-duplicates");
                write_resp_integer(out, info.iids_duplicates as i64);
                write_resp_bulk(out, b"idmp-duration");
                write_resp_integer(out, info.idmp_duration as i64);
                write_resp_bulk(out, b"idmp-maxsize");
                write_resp_integer(out, info.idmp_maxsize as i64);
            }
            Err(err) => write_resp_err(out, err),
        },
        crate::resp::XinfoSubcommand::StreamFull { key, count } => {
            match db.xinfo_stream_full(key, *count) {
                Ok(info) => {
                    write_resp_array_header(out, 30);
                    write_resp_bulk(out, b"length");
                    write_resp_integer(out, info.length as i64);
                    write_resp_bulk(out, b"radix-tree-keys");
                    write_resp_integer(out, info.radix_tree_keys as i64);
                    write_resp_bulk(out, b"radix-tree-nodes");
                    write_resp_integer(out, info.radix_tree_nodes as i64);
                    write_resp_bulk(out, b"last-generated-id");
                    let last_id_str = info.last_generated_id.to_string();
                    write_resp_bulk(out, last_id_str.as_bytes());
                    write_resp_bulk(out, b"max-deleted-entry-id");
                    let max_del_str = info.max_deleted_entry_id.to_string();
                    write_resp_bulk(out, max_del_str.as_bytes());
                    write_resp_bulk(out, b"entries-added");
                    write_resp_integer(out, info.entries_added as i64);
                    write_resp_bulk(out, b"recorded-first-entry-id");
                    let rec_first_str =
                        info.recorded_first_entry_id.unwrap_or_default().to_string();
                    write_resp_bulk(out, rec_first_str.as_bytes());

                    write_resp_bulk(out, b"entries");
                    write_resp_array_header(out, info.entries.len());
                    for (id, fields) in &info.entries {
                        write_resp_array_header(out, 2);
                        let id_s = id.to_string();
                        write_resp_bulk(out, id_s.as_bytes());
                        write_resp_array_header(out, fields.len() * 2);
                        for (f, v) in fields {
                            write_resp_bulk(out, f);
                            write_resp_bulk(out, v);
                        }
                    }

                    write_resp_bulk(out, b"groups");
                    write_resp_array_header(out, info.groups.len());
                    for g in &info.groups {
                        write_resp_array_header(out, 16);
                        write_resp_bulk(out, b"name");
                        write_resp_bulk(out, &g.name);
                        write_resp_bulk(out, b"last-delivered-id");
                        let id_str = g.last_delivered_id.to_string();
                        write_resp_bulk(out, id_str.as_bytes());
                        write_resp_bulk(out, b"entries-read");
                        if let Some(er) = g.entries_read {
                            write_resp_integer(out, er as i64);
                        } else {
                            write_resp_null(out);
                        }
                        write_resp_bulk(out, b"lag");
                        if let Some(lag) = g.lag {
                            write_resp_integer(out, lag as i64);
                        } else {
                            write_resp_null(out);
                        }
                        write_resp_bulk(out, b"pel-count");
                        write_resp_integer(out, g.pel_count as i64);
                        write_resp_bulk(out, b"nacked-count");
                        write_resp_integer(out, g.nacked_count as i64);
                        write_resp_bulk(out, b"pending");
                        write_resp_array_header(out, g.pending.len());
                        for (id, consumer, time, count) in &g.pending {
                            write_resp_array_header(out, 4);
                            let id_s = id.to_string();
                            write_resp_bulk(out, id_s.as_bytes());
                            write_resp_bulk(out, consumer);
                            write_resp_integer(out, *time as i64);
                            write_resp_integer(out, *count as i64);
                        }
                        write_resp_bulk(out, b"consumers");
                        write_resp_array_header(out, g.consumers.len());
                        for c in &g.consumers {
                            write_resp_array_header(out, 10);
                            write_resp_bulk(out, b"name");
                            write_resp_bulk(out, &c.name);
                            write_resp_bulk(out, b"seen-time");
                            write_resp_integer(out, c.seen_time_ms as i64);
                            write_resp_bulk(out, b"active-time");
                            write_resp_integer(
                                out,
                                c.active_time_ms.map(|t| t as i64).unwrap_or(-1),
                            );
                            write_resp_bulk(out, b"pel-count");
                            write_resp_integer(out, c.pel_count as i64);
                            write_resp_bulk(out, b"pending");
                            write_resp_array_header(out, c.pending.len());
                            for (id, time, count) in &c.pending {
                                write_resp_array_header(out, 3);
                                let id_s = id.to_string();
                                write_resp_bulk(out, id_s.as_bytes());
                                write_resp_integer(out, *time as i64);
                                write_resp_integer(out, *count as i64);
                            }
                        }
                    }

                    write_resp_bulk(out, b"pids-tracked");
                    write_resp_integer(out, info.pids_tracked as i64);
                    write_resp_bulk(out, b"iids-tracked");
                    write_resp_integer(out, info.iids_tracked as i64);
                    write_resp_bulk(out, b"iids-added");
                    write_resp_integer(out, info.iids_added as i64);
                    write_resp_bulk(out, b"iids-duplicates");
                    write_resp_integer(out, info.iids_duplicates as i64);
                    write_resp_bulk(out, b"idmp-duration");
                    write_resp_integer(out, info.idmp_duration as i64);
                    write_resp_bulk(out, b"idmp-maxsize");
                    write_resp_integer(out, info.idmp_maxsize as i64);
                }
                Err(err) => write_resp_err(out, err),
            }
        }
        crate::resp::XinfoSubcommand::Groups(key) => match db.xinfo_groups(key) {
            Ok(mut groups) => {
                groups.sort_by(|a, b| a.name.cmp(&b.name));
                write_resp_array_header(out, groups.len());
                for g in groups {
                    write_resp_array_header(out, 12);
                    write_resp_bulk(out, b"name");
                    write_resp_bulk(out, &g.name);
                    write_resp_bulk(out, b"consumers");
                    write_resp_integer(out, g.consumers as i64);
                    write_resp_bulk(out, b"pending");
                    write_resp_integer(out, g.pending as i64);
                    write_resp_bulk(out, b"last-delivered-id");
                    let id_str = g.last_delivered_id.to_string();
                    write_resp_bulk(out, id_str.as_bytes());
                    write_resp_bulk(out, b"entries-read");
                    if let Some(er) = g.entries_read {
                        write_resp_integer(out, er as i64);
                    } else {
                        write_resp_null(out);
                    }
                    write_resp_bulk(out, b"lag");
                    if let Some(lag) = g.lag {
                        write_resp_integer(out, lag as i64);
                    } else {
                        write_resp_null(out);
                    }
                }
            }
            Err(err) => write_resp_err(out, err),
        },
        crate::resp::XinfoSubcommand::Consumers { key, group } => {
            match db.xinfo_consumers(key, group) {
                Ok(mut consumers) => {
                    consumers.sort_by(|a, b| a.name.cmp(&b.name));
                    write_resp_array_header(out, consumers.len());
                    for c in consumers {
                        write_resp_array_header(out, 8);
                        write_resp_bulk(out, b"name");
                        write_resp_bulk(out, &c.name);
                        write_resp_bulk(out, b"pending");
                        write_resp_integer(out, c.pending as i64);
                        write_resp_bulk(out, b"idle");
                        write_resp_integer(out, c.idle_ms as i64);
                        write_resp_bulk(out, b"inactive");
                        write_resp_integer(out, c.inactive_ms);
                    }
                }
                Err(err) => write_resp_err(out, err),
            }
        }
        crate::resp::XinfoSubcommand::Help => {
            let help_items = [
                "CONSUMERS <key> <group> -- Show consumers of <group>.",
                "GROUPS <key> -- Show consumer groups of <key>.",
                "STREAM <key> -- Show information about stream <key>.",
                "HELP -- Print this help.",
            ];
            write_resp_array_header(out, help_items.len());
            for item in help_items {
                write_resp_status(out, item);
            }
        }
    }
    false
}

pub(in crate::connection) fn exec_xgroup_help(out: &mut Vec<u8>) -> bool {
    let help_items = [
        "CREATE <key> <groupname> <id|$> [option]",
        "    Create a new consumer group. Options are:",
        "    * MKSTREAM",
        "      Create the empty stream if it does not exist.",
        "    * ENTRIESREAD entries_read",
        "      Set the group's entries_read counter (internal use).",
        "CREATECONSUMER <key> <groupname> <consumer>",
        "    Create a new consumer in the specified group.",
        "DELCONSUMER <key> <groupname> <consumer>",
        "    Remove the specified consumer.",
        "DESTROY <key> <groupname>",
        "    Destroy the specified consumer group.",
        "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
        "    Set the group last delivered ID to <id|$>.",
        "HELP",
        "    Print this help.",
    ];
    write_resp_array_header(out, help_items.len());
    for item in help_items {
        write_resp_status(out, item);
    }
    false
}

pub(super) fn exec_xadd(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xadd {
        key,
        nomkstream,
        maxlen,
        minid,
        approx,
        trim_strategy,
        idmp,
        id,
        fields,
        limit,
    } = cmd
    else {
        unreachable!()
    };
    let minid_val = minid.as_deref().copied();
    match db.xadd(
        key.clone(),
        id.clone(),
        (**fields).clone(),
        *nomkstream,
        *maxlen,
        minid_val,
        *approx,
        *trim_strategy,
        idmp.as_deref().cloned(),
        *limit,
    ) {
        Ok(crate::table::StreamAddResult::Added(generated_id)) => {
            // An approximate (or LIMITed) trim depends on how the
            // stream is split into nodes, so like Redis it is
            // propagated as the exact trim it amounted to.
            let trims = maxlen.is_some() || minid_val.is_some();
            let (p_maxlen, p_minid, p_approx, p_limit) = if trims && (*approx || limit.is_some()) {
                let (m, n) =
                    db.table
                        .stream_exact_trim_args(key, *maxlen, minid_val, *trim_strategy);
                (m, n, false, None)
            } else {
                (*maxlen, minid_val, *approx, *limit)
            };
            let explicit_id = crate::table::StreamAddId::Explicit(generated_id);
            if let Some(idmp) = idmp {
                // IDMP needs an auto ID, and the replica must not
                // judge duplicates with its own clock: log the
                // entry, its IID, then the trim.
                let (pid, iid) = match &**idmp {
                    crate::table::StreamIdmpOption::Manual { producer, iid } => {
                        (producer.clone(), iid.clone())
                    }
                    crate::table::StreamIdmpOption::Auto { producer } => (
                        producer.clone(),
                        crate::table::compute_stream_auto_iid(fields),
                    ),
                };
                changelog.record(&Command::Xadd {
                    key: key.clone(),
                    nomkstream: *nomkstream,
                    maxlen: None,
                    minid: None,
                    approx: false,
                    trim_strategy: crate::table::StreamTrimStrategy::KeepRef,
                    idmp: None,
                    id: explicit_id,
                    fields: fields.clone(),
                    limit: None,
                });
                changelog.record(&Command::Xidmprecord {
                    key: key.clone(),
                    pid,
                    iid,
                    id_raw: Box::new(Bytes::from(generated_id.to_string())),
                });
                if trims {
                    changelog.record(&Command::Xtrim {
                        key: key.clone(),
                        maxlen: p_maxlen,
                        minid: p_minid,
                        approx: p_approx,
                        trim_strategy: *trim_strategy,
                        limit: p_limit,
                    });
                }
            } else {
                changelog.record(&Command::Xadd {
                    key: key.clone(),
                    nomkstream: *nomkstream,
                    maxlen: p_maxlen,
                    minid: p_minid.map(Box::new),
                    approx: p_approx,
                    trim_strategy: *trim_strategy,
                    idmp: None,
                    id: explicit_id,
                    fields: fields.clone(),
                    limit: p_limit,
                });
            }
            let s = generated_id.to_string();
            notify_stream_or_defer(db, key);
            notify_keyspace_event(NOTIFY_STREAM, "xadd", key);
            write_resp_bulk(out, s.as_bytes());
        }
        Ok(crate::table::StreamAddResult::Duplicate(existing_id)) => {
            let s = existing_id.to_string();
            write_resp_bulk(out, s.as_bytes());
        }
        Ok(crate::table::StreamAddResult::NoMkStream) => {
            write_resp_null(out);
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xlen(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xlen(key) = cmd else {
        unreachable!()
    };
    match db.xlen(key) {
        Ok(len) => {
            out.extend_from_slice(format!(":{}\r\n", len).as_bytes());
        }
        Err(err) => {
            out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
        }
    }
    false
}

pub(super) fn exec_xrange(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xrange {
        key,
        start,
        end,
        count,
    } = cmd
    else {
        unreachable!()
    };
    match db.xrange(key, start, end, *count) {
        // COUNT 0 (or negative) on a stream replies null, as in Redis (a
        // missing key still replies an empty array).
        Ok(_) if *count == Some(0) && db.exists(key) => write_resp_null_array(out),
        Ok(items) => {
            write_resp_array_header(out, items.len());
            for (id, fields) in items {
                let id_str = id.to_string();
                out.extend_from_slice(
                    format!(
                        "*2\r\n${}\r\n{}\r\n*{}\r\n",
                        id_str.len(),
                        id_str,
                        fields.len() * 2
                    )
                    .as_bytes(),
                );
                for (f, v) in fields {
                    out.extend_from_slice(format!("${}\r\n", f.len()).as_bytes());
                    out.extend_from_slice(&f);
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                    out.extend_from_slice(&v);
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_xrevrange(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xrevrange {
        key,
        end,
        start,
        count,
    } = cmd
    else {
        unreachable!()
    };
    match db.xrevrange(key, end, start, *count) {
        // COUNT 0 (or negative) on a stream replies null, as in Redis (a
        // missing key still replies an empty array).
        Ok(_) if *count == Some(0) && db.exists(key) => write_resp_null_array(out),
        Ok(items) => {
            write_resp_array_header(out, items.len());
            for (id, fields) in items {
                let id_str = id.to_string();
                out.extend_from_slice(
                    format!(
                        "*2\r\n${}\r\n{}\r\n*{}\r\n",
                        id_str.len(),
                        id_str,
                        fields.len() * 2
                    )
                    .as_bytes(),
                );
                for (f, v) in fields {
                    out.extend_from_slice(format!("${}\r\n", f.len()).as_bytes());
                    out.extend_from_slice(&f);
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                    out.extend_from_slice(&v);
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_xread(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xread {
        count,
        maxcount,
        maxsize,
        keys,
        ids,
        ..
    } = cmd
    else {
        unreachable!()
    };
    match db.xread(keys, ids, *count, *maxcount, *maxsize) {
        Ok(streams) => {
            if streams.is_empty() {
                write_resp_null(out);
            } else {
                write_resp_array_header(out, streams.len());
                for (stream_key, entries) in streams {
                    out.extend_from_slice(format!("*2\r\n${}\r\n", stream_key.len()).as_bytes());
                    out.extend_from_slice(&stream_key);
                    out.extend_from_slice(format!("\r\n*{}\r\n", entries.len()).as_bytes());
                    for (id, fields) in entries {
                        let id_str = id.to_string();
                        out.extend_from_slice(
                            format!(
                                "*2\r\n${}\r\n{}\r\n*{}\r\n",
                                id_str.len(),
                                id_str,
                                fields.len() * 2
                            )
                            .as_bytes(),
                        );
                        for (f, v) in fields {
                            out.extend_from_slice(format!("${}\r\n", f.len()).as_bytes());
                            out.extend_from_slice(&f);
                            out.extend_from_slice(b"\r\n");
                            out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            out.extend_from_slice(&v);
                            out.extend_from_slice(b"\r\n");
                        }
                    }
                }
            }
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_xdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xdel { key, ids } = cmd else {
        unreachable!()
    };
    match db.xdel(key, ids) {
        Ok(count) => {
            if count > 0 {
                crate::snapshot::note_changes(count as u64);
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_STREAM, "xdel", key);
            }
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_xtrim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xtrim {
        key,
        maxlen,
        minid,
        approx,
        trim_strategy,
        limit,
    } = cmd
    else {
        unreachable!()
    };
    match db.xtrim(key, *maxlen, *minid, *approx, *trim_strategy, *limit) {
        Ok(count) => {
            if count > 0 {
                crate::snapshot::note_changes(count as u64);
                if *approx || limit.is_some() {
                    // Propagated as the exact trim it amounted to,
                    // as Redis does.
                    let (m, n) =
                        db.table
                            .stream_exact_trim_args(key, *maxlen, *minid, *trim_strategy);
                    changelog.record(&Command::Xtrim {
                        key: key.clone(),
                        maxlen: m,
                        minid: n,
                        approx: false,
                        trim_strategy: *trim_strategy,
                        limit: None,
                    });
                } else {
                    changelog.record(cmd);
                }
                notify_keyspace_event(NOTIFY_STREAM, "xtrim", key);
            }
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_xsetid(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xsetid {
        key,
        last_id,
        entries_added,
        max_deleted_id,
    } = cmd
    else {
        unreachable!()
    };
    match db.xsetid(key, *last_id, *entries_added, *max_deleted_id) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("WRONGTYPE") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xgroup_create(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::XgroupCreate {
        key,
        group,
        id,
        mkstream,
        entries_read,
    } = cmd
    else {
        unreachable!()
    };
    match db.xgroup_create(key.clone(), group.clone(), id, *mkstream, *entries_read) {
        Ok(()) => {
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_STREAM, "xgroup-create", key);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            if err.starts_with("BUSYGROUP") || err.starts_with("ERR") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xgroup_destroy(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::XgroupDestroy { key, group } = cmd else {
        unreachable!()
    };
    match db.xgroup_destroy(key, group) {
        Ok(destroyed) => {
            if destroyed {
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_STREAM, "xgroup-destroy", key);
                notify_stream_or_defer(db, key);
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xgroup_create_consumer(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::XgroupCreateConsumer {
        key,
        group,
        consumer,
    } = cmd
    else {
        unreachable!()
    };
    match db.xgroup_createconsumer(key, group, consumer.clone()) {
        Ok(created) => {
            if created {
                crate::snapshot::note_changes(1);
                changelog.record(cmd);
                notify_keyspace_event(NOTIFY_STREAM, "xgroup-createconsumer", key);
                out.extend_from_slice(b":1\r\n");
            } else {
                out.extend_from_slice(b":0\r\n");
            }
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xgroup_del_consumer(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::XgroupDelConsumer {
        key,
        group,
        consumer,
    } = cmd
    else {
        unreachable!()
    };
    match db.xgroup_delconsumer(key, group, consumer) {
        Ok(Some(pending_count)) => {
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_STREAM, "xgroup-delconsumer", key);
            out.extend_from_slice(format!(":{}\r\n", pending_count).as_bytes());
        }
        Ok(None) => {
            out.extend_from_slice(b":0\r\n");
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xgroup_set_id(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::XgroupSetId {
        key,
        group,
        id,
        entries_read,
    } = cmd
    else {
        unreachable!()
    };
    match db.xgroup_setid(key, group, id, *entries_read) {
        Ok(()) => {
            changelog.record(cmd);
            notify_keyspace_event(NOTIFY_STREAM, "xgroup-setid", key);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xreadgroup(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xreadgroup {
        group,
        consumer,
        count,
        maxcount,
        maxsize,
        noack,
        claim,
        keys,
        ids,
        ..
    } = cmd
    else {
        unreachable!()
    };
    let mut all_results = Vec::new();
    let mut err = None;
    let mut props: Vec<Command> = Vec::new();
    let per_stream_limit = count.unwrap_or(usize::MAX);
    let max_total = maxcount.unwrap_or(usize::MAX);
    let max_bytes = maxsize.as_deref().copied().unwrap_or(usize::MAX);
    let mut total_entries = 0;
    let mut total_bytes = 0;

    for (k, id_str) in keys.iter().zip(ids.iter()) {
        if total_entries >= max_total || (total_entries > 0 && total_bytes >= max_bytes) {
            break;
        }
        let remaining_count = per_stream_limit.min(max_total - total_entries);
        let prev_last_id = db
            .table
            .stream_group_snapshot(k, group, &[])
            .map(|s| s.last_delivered_id);
        let had_consumer = db.table.stream_has_consumer(k, group, consumer);
        match db.xreadgroup(
            k,
            group,
            (**consumer).clone(),
            id_str,
            Some(remaining_count),
            *noack,
            claim.as_deref().copied(),
            max_bytes,
            &mut total_entries,
            &mut total_bytes,
        ) {
            Ok((entries, modified)) => {
                if modified {
                    // Reading the pending list only updates delivery
                    // metadata, which (like Redis) is no change.
                    crate::snapshot::note_changes(1);
                    notify_keyspace_event(NOTIFY_STREAM, "xgroup-createconsumer", k);
                }
                if let Some(prev_last_id) = prev_last_id {
                    let delivered: Vec<crate::table::StreamId> =
                        entries.iter().map(|(id, _, _)| *id).collect();
                    props.extend(stream_read_propagation(
                        db,
                        k,
                        group,
                        consumer,
                        !had_consumer,
                        &delivered,
                        prev_last_id,
                    ));
                }
                if !entries.is_empty() {
                    all_results.push((k.clone(), entries));
                }
            }
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    if let Some(err) = err {
        if err.starts_with("ERR") || err.starts_with("NOGROUP") {
            out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
        } else {
            write_resp_err(out, err);
        }
    } else if all_results.is_empty() {
        if ids.iter().any(|id| id != ">") {
            write_resp_array_header(out, keys.len());
            for k in keys.iter() {
                out.extend_from_slice(format!("*2\r\n${}\r\n", k.len()).as_bytes());
                out.extend_from_slice(k);
                out.extend_from_slice(b"\r\n*0\r\n");
            }
        } else {
            write_resp_null(out);
        }
    } else {
        write_resp_array_header(out, all_results.len());
        for (stream_key, entries) in all_results {
            out.extend_from_slice(format!("*2\r\n${}\r\n", stream_key.len()).as_bytes());
            out.extend_from_slice(&stream_key);
            out.extend_from_slice(format!("\r\n*{}\r\n", entries.len()).as_bytes());
            for (id, fields, claim_info) in entries {
                let id_str = id.to_string();
                if let Some((idle_ms, delivery_count)) = claim_info {
                    write_resp_array_header(out, 4);
                    write_resp_bulk(out, id_str.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, &f);
                        write_resp_bulk(out, &v);
                    }
                    write_resp_integer(out, idle_ms as i64);
                    write_resp_integer(out, delivery_count as i64);
                } else {
                    write_resp_array_header(out, 2);
                    write_resp_bulk(out, id_str.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, &f);
                        write_resp_bulk(out, &v);
                    }
                }
            }
        }
    }
    // Never XREADGROUP itself: with BLOCK it would hang the
    // replica's link, and it would deliver differently there.
    for p in &props {
        changelog.record(p);
    }
    false
}

pub(super) fn exec_xack(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xack { key, group, ids } = cmd else {
        unreachable!()
    };
    match db.xack(key, group, ids) {
        Ok(count) => {
            if count > 0 {
                changelog.record(cmd);
            }
            out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
        }
        Err(err) => {
            if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
            } else {
                write_resp_err(out, err);
            }
        }
    }
    false
}

pub(super) fn exec_xpending(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Xpending { key, group, range } = cmd else {
        unreachable!()
    };
    match range {
        None => match db.xpending_summary(key, group) {
            Ok((count, min_id, max_id, consumers)) => {
                out.extend_from_slice(b"*4\r\n");
                out.extend_from_slice(format!(":{}\r\n", count).as_bytes());
                if let Some(min) = min_id {
                    let s = min.to_string();
                    write_resp_bulk(out, s.as_bytes());
                } else {
                    write_resp_null(out);
                }
                if let Some(max) = max_id {
                    let s = max.to_string();
                    write_resp_bulk(out, s.as_bytes());
                } else {
                    write_resp_null(out);
                }
                write_resp_array_header(out, consumers.len());
                for (c_name, c_cnt) in consumers {
                    out.extend_from_slice(format!("*2\r\n${}\r\n", c_name.len()).as_bytes());
                    out.extend_from_slice(&c_name);
                    // A bulk string, as Redis sends it.
                    out.extend_from_slice(b"\r\n");
                    write_resp_bulk(out, c_cnt.to_string().as_bytes());
                }
            }
            Err(err) => {
                if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                    out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
                } else {
                    write_resp_err(out, err);
                }
            }
        },
        Some(boxed) => {
            let (start, end, count, consumer, min_idle) = &**boxed;
            match db.xpending_range(
                key,
                group,
                *start,
                *end,
                *count,
                consumer.as_deref(),
                *min_idle,
            ) {
                Ok(entries) => {
                    write_resp_array_header(out, entries.len());
                    for (id, c_name, idle, delivery_cnt) in entries {
                        let id_str = id.to_string();
                        out.extend_from_slice(
                            format!(
                                "*4\r\n${}\r\n{}\r\n${}\r\n",
                                id_str.len(),
                                id_str,
                                c_name.len(),
                            )
                            .as_bytes(),
                        );
                        out.extend_from_slice(&c_name);
                        out.extend_from_slice(
                            format!("\r\n:{}\r\n:{}\r\n", idle, delivery_cnt).as_bytes(),
                        );
                    }
                }
                Err(err) => {
                    if err.starts_with("ERR") || err.starts_with("NOGROUP") {
                        out.extend_from_slice(format!("-{}\r\n", err).as_bytes());
                    } else {
                        write_resp_err(out, err);
                    }
                }
            }
        }
    }
    false
}

pub(super) fn exec_xclaim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xclaim {
        key,
        group,
        consumer,
        min_idle_time,
        ids,
        idle,
        time,
        retrycount,
        force,
        justid,
        lastid,
    } = cmd
    else {
        unreachable!()
    };
    match db.table.xclaim(
        key,
        group,
        (**consumer).clone(),
        *min_idle_time,
        ids,
        *idle,
        *time,
        *retrycount,
        *force,
        *justid,
        lastid.as_deref().copied(),
    ) {
        Ok(outcome) => {
            if outcome.consumer_created {
                notify_keyspace_event(NOTIFY_STREAM, "xgroup-createconsumer", key);
            }
            // Like Redis, XCLAIM is never propagated itself, but
            // as one idempotent XCLAIM per changed PEL entry.
            let props = stream_claim_propagation(db, key, group, consumer, &outcome);
            if !props.is_empty() {
                crate::snapshot::note_changes(props.len() as u64);
            }
            for p in &props {
                changelog.record(p);
            }
            write_resp_array_header(out, outcome.claimed.len());
            for (sid, fields) in outcome.claimed {
                let sid_str = sid.to_string();
                if *justid {
                    write_resp_bulk(out, sid_str.as_bytes());
                } else {
                    write_resp_array_header(out, 2);
                    write_resp_bulk(out, sid_str.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, &f);
                        write_resp_bulk(out, &v);
                    }
                }
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}

pub(super) fn exec_xautoclaim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Xautoclaim {
        key,
        group,
        consumer,
        min_idle_time,
        start,
        count,
        justid,
    } = cmd
    else {
        unreachable!()
    };
    match db.table.xautoclaim(
        key,
        group,
        consumer.clone(),
        *min_idle_time,
        start,
        *count,
        *justid,
    ) {
        Ok((next_cursor, outcome)) => {
            if outcome.consumer_created {
                notify_keyspace_event(NOTIFY_STREAM, "xgroup-createconsumer", key);
            }
            let props = stream_claim_propagation(db, key, group, consumer, &outcome);
            if !props.is_empty() {
                crate::snapshot::note_changes(props.len() as u64);
            }
            for p in &props {
                changelog.record(p);
            }
            write_resp_array_header(out, 3);
            write_resp_bulk(out, next_cursor.as_bytes());
            write_resp_array_header(out, outcome.claimed.len());
            for (sid, fields) in outcome.claimed {
                let sid_str = sid.to_string();
                if *justid {
                    write_resp_bulk(out, sid_str.as_bytes());
                } else {
                    write_resp_array_header(out, 2);
                    write_resp_bulk(out, sid_str.as_bytes());
                    write_resp_array_header(out, fields.len() * 2);
                    for (f, v) in fields {
                        write_resp_bulk(out, &f);
                        write_resp_bulk(out, &v);
                    }
                }
            }
            write_resp_array_header(out, outcome.deleted.len());
            for (del_sid, _) in outcome.deleted {
                let s = del_sid.to_string();
                write_resp_bulk(out, s.as_bytes());
            }
        }
        Err(e) => write_resp_err(out, e),
    }
    false
}
