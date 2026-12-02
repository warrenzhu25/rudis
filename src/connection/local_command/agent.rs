//! `execute_local_command` for this command group.

use super::*;

pub(super) fn exec_semantic_set(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::SemanticSet {
        namespace,
        id,
        prompt,
        response,
        vector,
        ttl,
        scope,
        quantize,
        tokens,
    } = cmd
    else {
        unreachable!()
    };
    match db.semantic_set(
        namespace.clone(),
        (**id).clone(),
        (**prompt).clone(),
        (**response).clone(),
        (**vector).clone(),
        *ttl,
        scope.as_deref().cloned(),
        *quantize,
        *tokens,
    ) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => {
            write_resp_err(out, &e);
        }
    }
    false
}

pub(super) fn exec_semantic_get(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::SemanticGet {
        namespace,
        query,
        threshold,
        scope,
        with_score,
        with_prompt,
        with_id,
    } = cmd
    else {
        unreachable!()
    };
    match db.semantic_get(namespace, query, *threshold, scope.as_deref()) {
        Ok(Some(hit)) => {
            if !*with_score && !*with_prompt && !*with_id {
                write_resp_bulk(out, &hit.response);
            } else {
                let count = 1
                    + usize::from(*with_score)
                    + usize::from(*with_prompt)
                    + usize::from(*with_id);
                write_resp_array_header(out, count);
                write_resp_bulk(out, &hit.response);
                if *with_score {
                    let s = format!("{:.6}", hit.score);
                    write_resp_bulk(out, s.as_bytes());
                }
                if *with_prompt {
                    write_resp_bulk(out, &hit.prompt);
                }
                if *with_id {
                    write_resp_bulk(out, &hit.id);
                }
            }
        }
        Ok(None) => {
            write_resp_null(out);
        }
        Err(e) => {
            write_resp_err(out, &e);
        }
    }
    false
}

pub(super) fn exec_semantic_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::SemanticInfo(namespace) = cmd else {
        unreachable!()
    };
    let (entries, dim, hits, misses, tokens_saved, evicted_expired) = db.semantic_info(namespace);
    let total_lookups = hits + misses;
    let hit_rate = if total_lookups > 0 {
        format!("{:.4}", (hits as f64) / (total_lookups as f64))
    } else {
        "0.0000".to_string()
    };
    out.extend_from_slice(b"*18\r\n");
    write_resp_bulk(out, b"namespace");
    write_resp_bulk(out, namespace);
    write_resp_bulk(out, b"entries");
    write_resp_integer(out, entries as i64);
    write_resp_bulk(out, b"dimension");
    write_resp_integer(out, dim as i64);
    write_resp_bulk(out, b"metric");
    write_resp_bulk(out, b"COSINE");
    write_resp_bulk(out, b"hits");
    write_resp_integer(out, hits as i64);
    write_resp_bulk(out, b"misses");
    write_resp_integer(out, misses as i64);
    write_resp_bulk(out, b"hit_rate");
    write_resp_bulk(out, hit_rate.as_bytes());
    write_resp_bulk(out, b"tokens_saved");
    write_resp_integer(out, tokens_saved as i64);
    write_resp_bulk(out, b"evicted_expired");
    write_resp_integer(out, evicted_expired as i64);
    false
}

pub(super) fn exec_agent_mem_add(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::AgentMemAdd {
        session,
        role,
        content,
        tokens,
        vector,
        meta,
    } = cmd
    else {
        unreachable!()
    };
    match db.agent_mem_add(
        session.clone(),
        role.clone(),
        (**content).clone(),
        *tokens,
        vector.as_deref().cloned(),
        meta.as_deref().cloned(),
    ) {
        Ok(id) => {
            changelog.record(cmd);
            write_resp_integer(out, id as i64);
        }
        Err(e) => write_resp_err(out, &e),
    }
    false
}

pub(super) fn exec_agent_mem_context(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::AgentMemContext {
        session,
        max_tokens,
        query,
        recall_k,
    } = cmd
    else {
        unreachable!()
    };
    match db.agent_mem_context(session, *max_tokens, query.as_deref(), *recall_k) {
        Ok(ctx) => {
            write_resp_array_header(out, 2);
            write_resp_array_header(out, ctx.recent_turns.len());
            for turn in ctx.recent_turns {
                write_resp_array_header(out, 5);
                write_resp_integer(out, turn.id as i64);
                write_resp_bulk(out, &turn.role);
                write_resp_bulk(out, &turn.content);
                write_resp_integer(out, turn.tokens as i64);
                match turn.meta {
                    Some(m) => write_resp_bulk(out, &m),
                    None => write_resp_null(out),
                }
            }
            write_resp_array_header(out, ctx.recalled_episodes.len());
            for ep in ctx.recalled_episodes {
                write_resp_array_header(out, 5);
                write_resp_integer(out, ep.id as i64);
                write_resp_bulk(out, &ep.role);
                write_resp_bulk(out, &ep.content);
                let s = format!("{:.6}", ep.score);
                write_resp_bulk(out, s.as_bytes());
                match ep.meta {
                    Some(m) => write_resp_bulk(out, &m),
                    None => write_resp_null(out),
                }
            }
        }
        Err(e) => write_resp_err(out, &e),
    }
    false
}

pub(super) fn exec_agent_mem_compact(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::AgentMemCompact {
        session,
        keep_recent,
        summary,
        tokens,
        vector,
    } = cmd
    else {
        unreachable!()
    };
    match db.agent_mem_compact(
        session,
        *keep_recent,
        summary.clone(),
        *tokens,
        vector.clone(),
    ) {
        Ok(compacted) => {
            if compacted > 0 {
                changelog.record(cmd);
            }
            write_resp_integer(out, compacted as i64);
        }
        Err(e) => write_resp_err(out, &e),
    }
    false
}

pub(super) fn exec_agent_mem_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::AgentMemInfo(session) = cmd else {
        unreachable!()
    };
    let (active_turns, total_turns, active_tokens, dim, vecs, compactions) =
        db.agent_mem_info(session);
    out.extend_from_slice(b"*14\r\n");
    write_resp_bulk(out, b"session");
    write_resp_bulk(out, session);
    write_resp_bulk(out, b"active_turns");
    write_resp_integer(out, active_turns as i64);
    write_resp_bulk(out, b"total_turns");
    write_resp_integer(out, total_turns as i64);
    write_resp_bulk(out, b"active_tokens");
    write_resp_integer(out, active_tokens as i64);
    write_resp_bulk(out, b"vector_dim");
    write_resp_integer(out, dim as i64);
    write_resp_bulk(out, b"episodic_vectors");
    write_resp_integer(out, vecs as i64);
    write_resp_bulk(out, b"compactions");
    write_resp_integer(out, compactions as i64);
    false
}

pub(super) fn exec_llm_quota_reserve(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::LlmQuotaReserve {
        key,
        rpm,
        tpm,
        est_tokens,
        window_ms,
    } = cmd
    else {
        unreachable!()
    };
    let res = db.llm_quota_reserve(key.clone(), *rpm, *tpm, *est_tokens, *window_ms);
    write_resp_array_header(out, 4);
    write_resp_integer(out, i64::from(res.allowed));
    match res.reservation_id {
        Some(id) => write_resp_integer(out, id as i64),
        None => write_resp_null(out),
    }
    write_resp_integer(out, res.remaining_tokens as i64);
    write_resp_integer(out, res.retry_after_ms as i64);
    false
}

pub(super) fn exec_llm_quota_info(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::LlmQuotaInfo(key) = cmd else {
        unreachable!()
    };
    let (active_reqs, used_tokens, reserved_tokens, active_res, window_ms) = db.llm_quota_info(key);
    out.extend_from_slice(b"*12\r\n");
    write_resp_bulk(out, b"key");
    write_resp_bulk(out, key);
    write_resp_bulk(out, b"active_requests");
    write_resp_integer(out, active_reqs as i64);
    write_resp_bulk(out, b"used_tokens");
    write_resp_integer(out, used_tokens as i64);
    write_resp_bulk(out, b"reserved_tokens");
    write_resp_integer(out, reserved_tokens as i64);
    write_resp_bulk(out, b"active_reservations");
    write_resp_integer(out, active_res as i64);
    write_resp_bulk(out, b"window_ms");
    write_resp_integer(out, window_ms as i64);
    false
}

pub(super) fn exec_agent_checkpoint_put(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::AgentCheckpointPut {
        key,
        step_id,
        parent_id,
        state,
        meta,
    } = cmd
    else {
        unreachable!()
    };
    let seq = db.agent_checkpoint_put(
        key.clone(),
        step_id.clone(),
        parent_id.as_deref().cloned(),
        state.clone(),
        meta.as_deref().cloned(),
    );
    changelog.record(cmd);
    write_resp_integer(out, seq as i64);
    false
}

pub(super) fn exec_agent_checkpoint_get(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
) -> bool {
    let Command::AgentCheckpointGet { key, step_id } = cmd else {
        unreachable!()
    };
    match db.agent_checkpoint_get(key, step_id.as_ref()) {
        Some(node) => {
            write_resp_array_header(out, 10);
            write_resp_bulk(out, b"step_id");
            write_resp_bulk(out, &node.step_id);
            write_resp_bulk(out, b"parent_id");
            match node.parent_id {
                Some(p) => write_resp_bulk(out, &p),
                None => write_resp_null(out),
            }
            write_resp_bulk(out, b"seq");
            write_resp_integer(out, node.seq as i64);
            write_resp_bulk(out, b"state");
            write_resp_bulk(out, &node.state);
            write_resp_bulk(out, b"meta");
            match node.metadata {
                Some(m) => write_resp_bulk(out, &m),
                None => write_resp_null(out),
            }
        }
        None => write_resp_null(out),
    }
    false
}

pub(super) fn exec_agent_checkpoint_history(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
) -> bool {
    let Command::AgentCheckpointHistory {
        key,
        from_step,
        limit,
    } = cmd
    else {
        unreachable!()
    };
    let history = db.agent_checkpoint_history(key, from_step.as_ref(), *limit);
    write_resp_array_header(out, history.len());
    for node in history {
        write_resp_array_header(out, 10);
        write_resp_bulk(out, b"step_id");
        write_resp_bulk(out, &node.step_id);
        write_resp_bulk(out, b"parent_id");
        match node.parent_id {
            Some(p) => write_resp_bulk(out, &p),
            None => write_resp_null(out),
        }
        write_resp_bulk(out, b"seq");
        write_resp_integer(out, node.seq as i64);
        write_resp_bulk(out, b"state");
        write_resp_bulk(out, &node.state);
        write_resp_bulk(out, b"meta");
        match node.metadata {
            Some(m) => write_resp_bulk(out, &m),
            None => write_resp_null(out),
        }
    }
    false
}

pub(super) fn exec_agent_tool_claim(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::AgentToolClaim {
        key,
        call_id,
        ttl_ms,
        input,
    } = cmd
    else {
        unreachable!()
    };
    let res = db.agent_tool_claim(key.clone(), call_id.clone(), *ttl_ms, input.clone());
    if res.state == crate::agent::ToolClaimState::Claimed {
        changelog.record(cmd);
    }
    write_resp_array_header(out, 3);
    let status_str = match res.state {
        crate::agent::ToolClaimState::Claimed => b"CLAIMED" as &[u8],
        crate::agent::ToolClaimState::InProgress => b"IN_PROGRESS" as &[u8],
        crate::agent::ToolClaimState::Completed => b"COMPLETED" as &[u8],
    };
    write_resp_bulk(out, status_str);
    match res.output {
        Some(o) => write_resp_bulk(out, &o),
        None => write_resp_null(out),
    }
    write_resp_integer(out, res.meta_int as i64);
    false
}
