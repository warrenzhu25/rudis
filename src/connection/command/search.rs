//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_ft_create(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FtCreate {
        index,
        on_type,
        prefixes,
        fields,
        schema_fields,
    } = cmd
    else {
        unreachable!()
    };
    let schema = crate::search::IndexSchema {
        name: index,
        on_type,
        prefixes,
        fields: *fields,
        schema_fields: *schema_fields,
    };
    match router.create_search_index(schema).await {
        Ok(()) => {
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
    }
    false
}

pub(super) async fn exec_ft_search(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FtSearch {
        index,
        query,
        options,
    } = cmd
    else {
        unreachable!()
    };
    if router.has_search_index(&index) {
        let ast = crate::search::parse_query(&query);
        let (total, hits) = router.ft_search(&index, &ast, &options).await;

        if options.nocontent {
            let per_hit = if options.withscores { 2 } else { 1 };
            out.extend_from_slice(
                format!("*{}\r\n:{}\r\n", 1 + hits.len() * per_hit, total).as_bytes(),
            );
            for hit in hits {
                write_resp_bulk(out, hit.doc_id.as_bytes());
                if options.withscores {
                    let s = format!("{:.6}", hit.score);
                    write_resp_bulk(out, s.as_bytes());
                }
            }
        } else {
            let per_hit = if options.withscores { 3 } else { 2 };
            let num_elems = 1 + hits.len() * per_hit;
            out.extend_from_slice(format!("*{}\r\n:{}\r\n", num_elems, total).as_bytes());
            for hit in hits {
                write_resp_bulk(out, hit.doc_id.as_bytes());
                if options.withscores {
                    let s = format!("{:.6}", hit.score);
                    write_resp_bulk(out, s.as_bytes());
                }
                write_resp_array_header(out, hit.fields.len() * 2);
                for (k, v) in hit.fields {
                    write_resp_bulk(out, k.as_bytes());
                    write_resp_bulk(out, v.as_bytes());
                }
            }
        }
    } else {
        out.extend_from_slice(format!("-ERR Unknown Index name: {}\r\n", index).as_bytes());
    }
    false
}

pub(super) async fn exec_ft_aggregate(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FtAggregate {
        index,
        query,
        options,
    } = cmd
    else {
        unreachable!()
    };
    if router.has_search_index(&index) {
        let rows = router.ft_aggregate(&index, &query, options).await;
        out.extend_from_slice(format!("*{}\r\n:{}\r\n", 1 + rows.len(), rows.len()).as_bytes());
        for row in rows {
            write_resp_array_header(out, row.len() * 2);
            for (k, v) in row {
                write_resp_bulk(out, k.as_bytes());
                write_resp_bulk(out, v.as_bytes());
            }
        }
    } else {
        out.extend_from_slice(format!("-ERR Unknown Index name: {}\r\n", index).as_bytes());
    }
    false
}

pub(super) async fn exec_ft_info(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::FtInfo(index) = cmd else {
        unreachable!()
    };
    if let Some(idx_arc) = crate::search::get_search_index(&index) {
        let idx = idx_arc.read();
        if let Some(schema) = &idx.schema {
            let total_vec_bytes: usize =
                idx.vector_indices.values().map(|v| v.memory_usage()).sum();
            let vec_mb = format!("{:.6}", total_vec_bytes as f64 / (1024.0 * 1024.0));

            out.extend_from_slice(b"*20\r\n");
            write_resp_bulk(out, b"index_name");
            write_resp_bulk(out, schema.name.as_bytes());
            write_resp_bulk(out, b"index_options");
            out.extend_from_slice(b"*0\r\n");
            write_resp_bulk(out, b"index_definition");
            out.extend_from_slice(b"*4\r\n");
            write_resp_bulk(out, b"key_type");
            write_resp_bulk(out, schema.on_type.as_bytes());
            write_resp_bulk(out, b"prefixes");
            write_resp_array_header(out, schema.prefixes.len());
            for p in &schema.prefixes {
                write_resp_bulk(out, p.as_bytes());
            }
            write_resp_bulk(out, b"attributes");
            write_resp_array_header(out, schema.schema_fields.len());
            for sf in &schema.schema_fields {
                match &sf.field_type {
                    crate::search::FieldType::Vector {
                        dim,
                        distance_metric,
                        algorithm,
                        attrs,
                    } => {
                        let v_idx = idx
                            .vector_indices
                            .get(&sf.alias)
                            .or_else(|| idx.vector_indices.get(&sf.identifier));
                        let actual_dim = v_idx.map(|v| v.dim()).unwrap_or(*dim);
                        let num_vecs = v_idx.map(|v| v.len()).unwrap_or(0);
                        out.extend_from_slice(b"*22\r\n");
                        write_resp_bulk(out, b"identifier");
                        write_resp_bulk(out, sf.identifier.as_bytes());
                        write_resp_bulk(out, b"attribute");
                        write_resp_bulk(out, sf.alias.as_bytes());
                        write_resp_bulk(out, b"type");
                        write_resp_bulk(out, b"VECTOR");
                        write_resp_bulk(out, b"algorithm");
                        write_resp_bulk(out, algorithm.to_ascii_uppercase().as_bytes());
                        write_resp_bulk(out, b"data_type");
                        write_resp_bulk(out, attrs.data_type.as_str().as_bytes());
                        write_resp_bulk(out, b"dim");
                        write_resp_integer(out, actual_dim as i64);
                        write_resp_bulk(out, b"distance_metric");
                        write_resp_bulk(out, distance_metric.to_ascii_uppercase().as_bytes());
                        write_resp_bulk(out, b"M");
                        write_resp_integer(out, attrs.m as i64);
                        write_resp_bulk(out, b"ef_construction");
                        write_resp_integer(out, attrs.ef_construction as i64);
                        write_resp_bulk(out, b"ef_runtime");
                        write_resp_integer(out, attrs.ef_runtime as i64);
                        write_resp_bulk(out, b"num_vectors");
                        write_resp_integer(out, num_vecs as i64);
                    }
                    crate::search::FieldType::Text { weight, .. } => {
                        out.extend_from_slice(b"*8\r\n");
                        write_resp_bulk(out, b"identifier");
                        write_resp_bulk(out, sf.identifier.as_bytes());
                        write_resp_bulk(out, b"attribute");
                        write_resp_bulk(out, sf.alias.as_bytes());
                        write_resp_bulk(out, b"type");
                        write_resp_bulk(out, b"TEXT");
                        write_resp_bulk(out, b"WEIGHT");
                        let w = format!("{}", weight);
                        write_resp_bulk(out, w.as_bytes());
                    }
                    crate::search::FieldType::Numeric { .. } => {
                        out.extend_from_slice(b"*6\r\n");
                        write_resp_bulk(out, b"identifier");
                        write_resp_bulk(out, sf.identifier.as_bytes());
                        write_resp_bulk(out, b"attribute");
                        write_resp_bulk(out, sf.alias.as_bytes());
                        write_resp_bulk(out, b"type");
                        write_resp_bulk(out, b"NUMERIC");
                    }
                    crate::search::FieldType::Tag { separator, .. } => {
                        out.extend_from_slice(b"*8\r\n");
                        write_resp_bulk(out, b"identifier");
                        write_resp_bulk(out, sf.identifier.as_bytes());
                        write_resp_bulk(out, b"attribute");
                        write_resp_bulk(out, sf.alias.as_bytes());
                        write_resp_bulk(out, b"type");
                        write_resp_bulk(out, b"TAG");
                        write_resp_bulk(out, b"SEPARATOR");
                        let sep = separator.to_string();
                        write_resp_bulk(out, sep.as_bytes());
                    }
                }
            }
            write_resp_bulk(out, b"num_docs");
            write_resp_integer(out, idx.total_docs as i64);
            write_resp_bulk(out, b"num_terms");
            write_resp_integer(out, idx.inverted.len() as i64);
            write_resp_bulk(out, b"total_inverted_index_blocks");
            write_resp_integer(out, idx.total_terms as i64);
            write_resp_bulk(out, b"vector_index_sz_mb");
            write_resp_bulk(out, vec_mb.as_bytes());
            write_resp_bulk(out, b"indexing");
            write_resp_bulk(out, b"0");
            write_resp_bulk(out, b"hash_indexing_failures");
            write_resp_integer(out, idx.indexing_failures as i64);
        } else {
            write_resp_null(out);
        }
    } else {
        out.extend_from_slice(format!("-ERR Unknown Index name: {}\r\n", index).as_bytes());
    }
    false
}

pub(super) async fn exec_ft_add(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::FtAdd {
        index,
        doc_id,
        score: _,
        fields,
    } = cmd
    else {
        unreachable!()
    };
    if let Some(idx_arc) = crate::search::get_search_index(&index) {
        let mut idx = idx_arc.write();
        let map: std::collections::HashMap<String, String> = fields.into_iter().collect();
        idx.add_document(&doc_id, map, None);
        out.extend_from_slice(b"+OK\r\n");
    } else {
        out.extend_from_slice(format!("-ERR Unknown Index name: {}\r\n", index).as_bytes());
    }
    false
}

pub(super) async fn exec_ft_alter(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FtAlter {
        index,
        fields,
        schema_fields,
    } = cmd
    else {
        unreachable!()
    };
    match router
        .alter_search_index(&index, fields, schema_fields)
        .await
    {
        Ok(()) => out.extend_from_slice(b"+OK\r\n"),
        Err(e) => out.extend_from_slice(format!("-ERR {}\r\n", e).as_bytes()),
    }
    false
}

pub(super) async fn exec_ft_profile(cmd: Command, router: &Router, out: &mut Vec<u8>) -> bool {
    let Command::FtProfile {
        index,
        query,
        options,
    } = cmd
    else {
        unreachable!()
    };
    if router.has_search_index(&index) {
        let t0 = std::time::Instant::now();
        let ast = crate::search::parse_query(&query);
        let parse_us = t0.elapsed().as_micros();
        let (total, hits) = router.ft_search(&index, &ast, &options).await;
        let total_us = t0.elapsed().as_micros();
        let total_sec = format!("{:.6}", total_us as f64 / 1_000_000.0);
        let parse_sec = format!("{:.6}", parse_us as f64 / 1_000_000.0);
        let repr = format!("{:?}", ast);

        // Top-level *2 array: [search_results, profile_details]
        out.extend_from_slice(b"*2\r\n");
        if options.nocontent {
            let per_hit = if options.withscores { 2 } else { 1 };
            out.extend_from_slice(
                format!("*{}\r\n:{}\r\n", 1 + hits.len() * per_hit, total).as_bytes(),
            );
            for hit in hits {
                write_resp_bulk(out, hit.doc_id.as_bytes());
                if options.withscores {
                    let s = format!("{:.6}", hit.score);
                    write_resp_bulk(out, s.as_bytes());
                }
            }
        } else {
            let per_hit = if options.withscores { 3 } else { 2 };
            let num_elems = 1 + hits.len() * per_hit;
            out.extend_from_slice(format!("*{}\r\n:{}\r\n", num_elems, total).as_bytes());
            for hit in hits {
                write_resp_bulk(out, hit.doc_id.as_bytes());
                if options.withscores {
                    let s = format!("{:.6}", hit.score);
                    write_resp_bulk(out, s.as_bytes());
                }
                write_resp_array_header(out, hit.fields.len() * 2);
                for (k, v) in hit.fields {
                    write_resp_bulk(out, k.as_bytes());
                    write_resp_bulk(out, v.as_bytes());
                }
            }
        }

        // Profile details array
        out.extend_from_slice(b"*8\r\n");
        write_resp_bulk(out, b"Total profile time");
        write_resp_bulk(out, total_sec.as_bytes());
        write_resp_bulk(out, b"Parsing time");
        write_resp_bulk(out, parse_sec.as_bytes());
        write_resp_bulk(out, b"Query plan");
        write_resp_bulk(out, repr.as_bytes());
        write_resp_bulk(out, b"Shards");
        write_resp_integer(out, router.num_shards as i64);
    } else {
        out.extend_from_slice(format!("-ERR Unknown Index name: {}\r\n", index).as_bytes());
    }
    false
}
