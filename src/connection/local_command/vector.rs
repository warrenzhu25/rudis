//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_vadd(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Vadd {
        key,
        element,
        vector,
        metric,
        quantize,
        pq,
        tiered,
        reduce,
        quant,
        ef,
        setattr,
        m,
        cas: _,
        is_redis_vset,
    } = cmd
    else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    match db.vadd_ext(
        &index,
        element.clone(),
        vector.clone(),
        *metric,
        *quantize,
        *pq,
        *tiered,
        *reduce,
        *quant,
        *ef,
        setattr.clone(),
        *m,
        *is_redis_vset,
    ) {
        Ok(added) => {
            changelog.record(cmd);
            notify_key_invalidation(db.port, key.as_ref(), 0);
            notify_key_invalidation(db.port, element.as_ref(), 0);
            if *is_redis_vset {
                write_resp_integer(out, i64::from(added));
            } else {
                out.extend_from_slice(b"+OK\r\n");
            }
        }
        Err(err) => {
            write_resp_err(out, &err);
        }
    }
    false
}

pub(super) fn exec_vquery(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vquery {
        key,
        k,
        query,
        rerank,
    } = cmd
    else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    let results = db.vquery(&index, query, *k, *rerank);
    out.extend_from_slice(format!("*{}\r\n", results.len() * 2).as_bytes());
    for (elem, dist) in results {
        write_resp_bulk(out, &elem);
        let s = format!("{:.6}", dist);
        write_resp_bulk(out, s.as_bytes());
    }
    false
}

pub(super) fn exec_vdist(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vdist {
        key,
        k1,
        k2,
        metric,
    } = cmd
    else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    match db.vsim(&index, k1, k2, *metric) {
        Ok(dist) => {
            let s = format!("{:.6}", dist);
            write_resp_bulk(out, s.as_bytes());
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_vsim(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vsim {
        key,
        target,
        with_scores,
        with_attribs,
        count,
        epsilon,
        ef,
        filter,
        filter_ef,
        truth,
        no_thread: _,
    } = cmd
    else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    match db.vsim_ext(
        &index,
        target,
        *with_attribs,
        *count,
        *epsilon,
        *ef,
        filter.as_deref(),
        *filter_ef,
        *truth,
    ) {
        Ok(hits) => {
            let is_resp3 = CURRENT_CLIENT_RESP3.get();
            if !*with_scores && !*with_attribs {
                write_resp_array_header(out, hits.len());
                for (elem, _, _) in hits {
                    write_resp_bulk(out, &elem);
                }
            } else if *with_scores && !*with_attribs {
                if is_resp3 {
                    out.extend_from_slice(format!("%{}\r\n", hits.len()).as_bytes());
                    for (elem, score, _) in hits {
                        write_resp_bulk(out, &elem);
                        write_resp_score(out, score as f64);
                    }
                } else {
                    write_resp_array_header(out, hits.len() * 2);
                    for (elem, score, _) in hits {
                        write_resp_bulk(out, &elem);
                        write_resp_score(out, score as f64);
                    }
                }
            } else if !*with_scores && *with_attribs {
                if is_resp3 {
                    out.extend_from_slice(format!("%{}\r\n", hits.len()).as_bytes());
                } else {
                    write_resp_array_header(out, hits.len() * 2);
                }
                for (elem, _, attr) in hits {
                    write_resp_bulk(out, &elem);
                    match attr {
                        Some(a) => write_resp_bulk(out, a.as_bytes()),
                        None => write_resp_null(out),
                    }
                }
            } else if is_resp3 {
                out.extend_from_slice(format!("%{}\r\n", hits.len()).as_bytes());
                for (elem, score, attr) in hits {
                    write_resp_bulk(out, &elem);
                    out.extend_from_slice(b"*2\r\n");
                    write_resp_score(out, score as f64);
                    match attr {
                        Some(a) => write_resp_bulk(out, a.as_bytes()),
                        None => write_resp_null(out),
                    }
                }
            } else {
                write_resp_array_header(out, hits.len() * 3);
                for (elem, score, attr) in hits {
                    write_resp_bulk(out, &elem);
                    write_resp_score(out, score as f64);
                    match attr {
                        Some(a) => write_resp_bulk(out, a.as_bytes()),
                        None => write_resp_null(out),
                    }
                }
            }
        }
        Err(err) => {
            write_resp_err(out, &err);
        }
    }
    false
}

pub(super) fn exec_vdel(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Vdel { key, element } = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    let removed = db.vdel(&index, element);
    if removed {
        changelog.record(cmd);
        notify_key_invalidation(db.port, key.as_ref(), 0);
        write_resp_integer(out, 1);
    } else {
        write_resp_integer(out, 0);
    }
    false
}

pub(super) fn exec_vinfo(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vinfo(key) = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    if let Some(idx) = db.vector_indexes.get(index.as_ref()) {
        if idx.is_redis_vset {
            if CURRENT_CLIENT_RESP3.get() {
                out.extend_from_slice(b"%9\r\n");
            } else {
                out.extend_from_slice(b"*18\r\n");
            }
            write_resp_bulk(out, b"quant-type");
            write_resp_bulk(out, idx.quant.as_str().as_bytes());
            write_resp_bulk(out, b"hnsw-m");
            write_resp_integer(out, idx.m as i64);
            write_resp_bulk(out, b"vector-dim");
            write_resp_integer(out, idx.dim as i64);
            write_resp_bulk(out, b"projection-input-dim");
            write_resp_integer(out, idx.input_dim as i64);
            write_resp_bulk(out, b"size");
            write_resp_integer(out, idx.len() as i64);
            write_resp_bulk(out, b"max-level");
            write_resp_integer(out, idx.max_layer as i64);
            write_resp_bulk(out, b"attributes-count");
            write_resp_integer(out, idx.attributes.len() as i64);
            write_resp_bulk(out, b"vset-uid");
            write_resp_integer(out, idx.uid as i64);
            write_resp_bulk(out, b"hnsw-max-node-uid");
            write_resp_integer(out, idx.max_node_uid() as i64);
        } else {
            out.extend_from_slice(b"*8\r\n");
            write_resp_bulk(out, b"num_elements");
            write_resp_integer(out, idx.len() as i64);
            write_resp_bulk(out, b"dimension");
            write_resp_integer(out, idx.dim as i64);
            write_resp_bulk(out, b"metric");
            write_resp_bulk(out, idx.metric.as_str().as_bytes());
            write_resp_bulk(out, b"max_layer");
            write_resp_integer(out, idx.max_layer as i64);
        }
    } else {
        write_resp_null(out);
    }
    false
}

pub(super) fn exec_vcard(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vcard(key) = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    let card = db
        .vector_indexes
        .get(index.as_ref())
        .map(|idx| idx.len())
        .unwrap_or(0);
    write_resp_integer(out, card as i64);
    false
}

pub(super) fn exec_vdim(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vdim(key) = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    if let Some(idx) = db.vector_indexes.get(index.as_ref()) {
        write_resp_integer(out, idx.client_dim() as i64);
    } else {
        write_resp_err(out, "key does not exist");
    }
    false
}

pub(super) fn exec_vemb(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vemb { key, element, raw } = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    let Some(idx) = db.vector_indexes.get(index.as_ref()) else {
        write_resp_null(out);
        return false;
    };
    if *raw {
        if let Some((qtype, blob, norm, q8_range)) = idx.raw_embedding(element) {
            let count = if q8_range.is_some() { 4 } else { 3 };
            write_resp_array_header(out, count);
            write_resp_bulk(out, qtype.as_bytes());
            write_resp_bulk(out, &blob);
            write_resp_score(out, norm as f64);
            if let Some(r) = q8_range {
                write_resp_score(out, r as f64);
            }
        } else {
            write_resp_null(out);
        }
    } else if let Some(vec) = idx.stored_vector(element) {
        write_resp_array_header(out, vec.len());
        for v in vec {
            write_resp_score(out, v as f64);
        }
    } else {
        write_resp_null(out);
    }
    false
}

pub(super) fn exec_vlinks(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vlinks {
        key,
        element,
        with_scores,
    } = cmd
    else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    let Some(idx) = db.vector_indexes.get(index.as_ref()) else {
        write_resp_null(out);
        return false;
    };
    if let Some(layers) = idx.links(element) {
        let is_resp3 = CURRENT_CLIENT_RESP3.get();
        write_resp_array_header(out, layers.len());
        for layer in layers {
            if *with_scores {
                if is_resp3 {
                    out.extend_from_slice(format!("%{}\r\n", layer.len()).as_bytes());
                } else {
                    write_resp_array_header(out, layer.len() * 2);
                }
                for (nbr, score) in layer {
                    write_resp_bulk(out, &nbr);
                    write_resp_score(out, score as f64);
                }
            } else {
                write_resp_array_header(out, layer.len());
                for (nbr, _) in layer {
                    write_resp_bulk(out, &nbr);
                }
            }
        }
    } else {
        write_resp_null(out);
    }
    false
}

pub(super) fn exec_vrandmember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vrandmember { key, count } = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    match count {
        None => {
            if let Some(idx) = db.vector_indexes.get_mut(index.as_ref())
                && let Some(first) = idx.random_members(1).into_iter().next()
            {
                write_resp_bulk(out, &first);
            } else {
                write_resp_null(out);
            }
        }
        Some(c) => {
            if let Some(idx) = db.vector_indexes.get_mut(index.as_ref()) {
                let members = idx.random_members(*c);
                write_resp_array_header(out, members.len());
                for m in members {
                    write_resp_bulk(out, &m);
                }
            } else {
                out.extend_from_slice(b"*0\r\n");
            }
        }
    }
    false
}

pub(super) fn exec_vsetattr(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Vsetattr { key, element, attr } = cmd else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    match db.vsetattr(&index, element, attr.clone()) {
        Ok(updated) => {
            if updated {
                changelog.record(cmd);
                notify_key_invalidation(db.port, key.as_ref(), 0);
            }
            write_resp_integer(out, i64::from(updated));
        }
        Err(err) => {
            write_resp_err(out, &err);
        }
    }
    false
}

pub(super) fn exec_vgetattr(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vgetattr { key, element } = cmd else {
        unreachable!()
    };
    let index = String::from_utf8_lossy(key);
    match db.vgetattr(&index, element) {
        Ok(Some(attr)) => {
            write_resp_bulk(out, attr.as_bytes());
        }
        Ok(None) => {
            write_resp_null(out);
        }
        Err(err) => {
            write_resp_err(out, &err);
        }
    }
    false
}

pub(super) fn exec_vismember(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Vismember { key, element } = cmd else {
        unreachable!()
    };
    if db.table.exists(key.as_ref()) {
        write_resp_err(out, errors::WRONGTYPE);
        return false;
    }
    let index = String::from_utf8_lossy(key);
    let is_mem = db
        .vector_indexes
        .get(index.as_ref())
        .is_some_and(|idx| idx.key_to_id.contains_key(element));
    write_resp_integer(out, i64::from(is_mem));
    false
}
