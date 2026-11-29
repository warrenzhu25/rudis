use crate::resp::*;

pub(in crate::resp) fn parse_semantic_set(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 7, "semantic.set")?;
    let namespace = args[1].clone();
    let id = args[2].clone();
    let prompt = args[3].clone();
    let response = args[4].clone();
    let mut vector = Vec::new();
    let mut ttl = None;
    let mut scope = None;
    let mut quantize = false;
    let mut tokens = None;
    let mut i = 5;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "VECTOR" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                if let Some(dim) = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    if dim == 0 || dim > args.len() - (i + 2) {
                        return Err(
                            "invalid VECTOR dimension in 'semantic.set' command".to_string()
                        );
                    }
                    vector.reserve(dim);
                    for k in 0..dim {
                        let v_str = std::str::from_utf8(&args[i + 2 + k])
                            .map_err(|_| "not a valid float".to_string())?;
                        let v: f32 = v_str.parse().map_err(|_| "not a valid float".to_string())?;
                        vector.push(v);
                    }
                    i += 2 + dim;
                } else if let Some(decoded) = crate::search::decode_vector(
                    &args[i + 1],
                    crate::search::VectorDataType::Float32,
                    0,
                ) {
                    vector = decoded;
                    i += 2;
                } else {
                    return Err("not a valid float".to_string());
                }
            }
            "EX" if i + 1 < args.len() => {
                let secs: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if secs == 0 {
                    return Err("invalid expire time in 'semantic.set' command".to_string());
                }
                ttl = Some(Duration::from_secs(secs));
                i += 2;
            }
            "PX" if i + 1 < args.len() => {
                let ms: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                if ms == 0 {
                    return Err("invalid expire time in 'semantic.set' command".to_string());
                }
                ttl = Some(Duration::from_millis(ms));
                i += 2;
            }
            "SCOPE" if i + 1 < args.len() => {
                scope = Some(args[i + 1].clone());
                i += 2;
            }
            "QUANTIZE" | "SQ8" => {
                quantize = true;
                i += 1;
            }
            "TOKENS" if i + 1 < args.len() => {
                let n: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                tokens = Some(n);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    if vector.is_empty() {
        return Err("missing or empty VECTOR in 'semantic.set' command".to_string());
    }
    Ok(Some(Command::SemanticSet {
        namespace,
        id,
        prompt,
        response,
        vector: Box::new(vector),
        ttl,
        scope: scope.map(Box::new),
        quantize,
        tokens,
    }))
}

pub(in crate::resp) fn parse_semantic_get(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "semantic.get")?;
    let namespace = args[1].clone();
    let mut query = Vec::new();
    let mut threshold = 0.90f32;
    let mut scope = None;
    let mut with_score = false;
    let mut with_prompt = false;
    let mut with_id = false;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "VECTOR" => {
                if i + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                if let Some(dim) = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    if dim == 0 || dim > args.len() - (i + 2) {
                        return Err(
                            "invalid VECTOR dimension in 'semantic.get' command".to_string()
                        );
                    }
                    query.reserve(dim);
                    for k in 0..dim {
                        let v_str = std::str::from_utf8(&args[i + 2 + k])
                            .map_err(|_| "not a valid float".to_string())?;
                        let v: f32 = v_str.parse().map_err(|_| "not a valid float".to_string())?;
                        query.push(v);
                    }
                    i += 2 + dim;
                } else if let Some(decoded) = crate::search::decode_vector(
                    &args[i + 1],
                    crate::search::VectorDataType::Float32,
                    0,
                ) {
                    query = decoded;
                    i += 2;
                } else {
                    return Err("not a valid float".to_string());
                }
            }
            "THRESHOLD" if i + 1 < args.len() => {
                let t: f32 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| "not a valid float".to_string())?
                    .parse()
                    .map_err(|_| "not a valid float".to_string())?;
                if !(0.0..=1.0).contains(&t) {
                    return Err(
                        "THRESHOLD must be between 0.0 and 1.0 in 'semantic.get' command"
                            .to_string(),
                    );
                }
                threshold = t;
                i += 2;
            }
            "SCOPE" if i + 1 < args.len() => {
                scope = Some(args[i + 1].clone());
                i += 2;
            }
            "WITHSCORE" | "WITHSCORES" => {
                with_score = true;
                i += 1;
            }
            "WITHPROMPT" => {
                with_prompt = true;
                i += 1;
            }
            "WITHID" => {
                with_id = true;
                i += 1;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    if query.is_empty() {
        return Err("missing or empty VECTOR in 'semantic.get' command".to_string());
    }
    Ok(Some(Command::SemanticGet {
        namespace,
        query,
        threshold,
        scope,
        with_score,
        with_prompt,
        with_id,
    }))
}

pub(in crate::resp) fn parse_agent_mem_add(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "agent.mem.add")?;
    let session = args[1].clone();
    let role = args[2].clone();
    let content = args[3].clone();
    let mut tokens = None;
    let mut vector = None;
    let mut meta = None;
    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "TOKENS" if i + 1 < args.len() => {
                let n: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                tokens = Some(n);
                i += 2;
            }
            "VEC" | "VECTOR" if i + 1 < args.len() => {
                if let Some(dim) = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    && dim > 0
                    && dim <= args.len() - (i + 2)
                {
                    let mut v = Vec::with_capacity(dim);
                    for k in 0..dim {
                        let s = std::str::from_utf8(&args[i + 2 + k])
                            .map_err(|_| "not a valid float".to_string())?;
                        let f: f32 = s.parse().map_err(|_| "not a valid float".to_string())?;
                        v.push(f);
                    }
                    vector = Some(v);
                    i += 2 + dim;
                } else if let Some(decoded) = crate::search::decode_vector(
                    &args[i + 1],
                    crate::search::VectorDataType::Float32,
                    0,
                ) {
                    vector = Some(decoded);
                    i += 2;
                } else {
                    return Err("not a valid vector in 'agent.mem.add' command".to_string());
                }
            }
            "META" if i + 1 < args.len() => {
                meta = Some(args[i + 1].clone());
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::AgentMemAdd {
        session,
        role,
        content,
        tokens,
        vector,
        meta,
    }))
}

pub(in crate::resp) fn parse_agent_mem_context(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "agent.mem.context")?;
    let session = args[1].clone();
    let mut max_tokens = 2048u64;
    let mut query = None;
    let mut recall_k = 0usize;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MAX_TOKENS" | "MAXTOKENS" if i + 1 < args.len() => {
                max_tokens = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                i += 2;
            }
            "QUERY" | "VEC" | "VECTOR" if i + 1 < args.len() => {
                if let Some(dim) = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    && dim > 0
                    && dim <= args.len() - (i + 2)
                {
                    let mut v = Vec::with_capacity(dim);
                    for k in 0..dim {
                        let s = std::str::from_utf8(&args[i + 2 + k])
                            .map_err(|_| "not a valid float".to_string())?;
                        let f: f32 = s.parse().map_err(|_| "not a valid float".to_string())?;
                        v.push(f);
                    }
                    query = Some(v);
                    i += 2 + dim;
                } else if let Some(decoded) = crate::search::decode_vector(
                    &args[i + 1],
                    crate::search::VectorDataType::Float32,
                    0,
                ) {
                    query = Some(decoded);
                    i += 2;
                } else {
                    return Err("not a valid vector in 'agent.mem.context' command".to_string());
                }
                if recall_k == 0 {
                    recall_k = 3;
                }
            }
            "RECALL" | "RECALL_K" if i + 1 < args.len() => {
                recall_k = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::AgentMemContext {
        session,
        max_tokens,
        query,
        recall_k,
    }))
}

pub(in crate::resp) fn parse_agent_mem_compact(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 6, "agent.mem.compact")?;
    let session = args[1].clone();
    let mut keep_recent = None;
    let mut summary = None;
    let mut tokens = None;
    let mut vector = None;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "KEEP_RECENT" | "KEEP" if i + 1 < args.len() => {
                let k: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                keep_recent = Some(k);
                i += 2;
            }
            "SUMMARY" if i + 1 < args.len() => {
                summary = Some(args[i + 1].clone());
                i += 2;
            }
            "TOKENS" if i + 1 < args.len() => {
                let n: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                tokens = Some(n);
                i += 2;
            }
            "VEC" | "VECTOR" if i + 1 < args.len() => {
                if let Some(dim) = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    && dim > 0
                    && dim <= args.len() - (i + 2)
                {
                    let mut v = Vec::with_capacity(dim);
                    for k in 0..dim {
                        let s = std::str::from_utf8(&args[i + 2 + k])
                            .map_err(|_| "not a valid float".to_string())?;
                        let f: f32 = s.parse().map_err(|_| "not a valid float".to_string())?;
                        v.push(f);
                    }
                    vector = Some(v);
                    i += 2 + dim;
                } else if let Some(decoded) = crate::search::decode_vector(
                    &args[i + 1],
                    crate::search::VectorDataType::Float32,
                    0,
                ) {
                    vector = Some(decoded);
                    i += 2;
                } else {
                    return Err("not a valid vector in 'agent.mem.compact' command".to_string());
                }
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    let Some(keep_recent) = keep_recent else {
        return Err("missing KEEP_RECENT in 'agent.mem.compact' command".to_string());
    };
    let Some(summary) = summary else {
        return Err("missing SUMMARY in 'agent.mem.compact' command".to_string());
    };
    Ok(Some(Command::AgentMemCompact {
        session,
        keep_recent,
        summary,
        tokens,
        vector,
    }))
}

pub(in crate::resp) fn parse_llm_quota_reserve(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 8, "llm.quota.reserve")?;
    let key = args[1].clone();
    let mut rpm = None;
    let mut tpm = None;
    let mut est_tokens = None;
    let mut window_ms = None;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "RPM" if i + 1 < args.len() => {
                let v: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                rpm = Some(v);
                i += 2;
            }
            "TPM" if i + 1 < args.len() => {
                let v: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                tpm = Some(v);
                i += 2;
            }
            "EST_TOKENS" | "TOKENS" if i + 1 < args.len() => {
                let v: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                est_tokens = Some(v);
                i += 2;
            }
            "WINDOW" | "WINDOW_MS" if i + 1 < args.len() => {
                let v: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                window_ms = Some(v);
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    let Some(rpm) = rpm else {
        return Err("missing RPM in 'llm.quota.reserve' command".to_string());
    };
    let Some(tpm) = tpm else {
        return Err("missing TPM in 'llm.quota.reserve' command".to_string());
    };
    let Some(est_tokens) = est_tokens else {
        return Err("missing EST_TOKENS in 'llm.quota.reserve' command".to_string());
    };
    Ok(Some(Command::LlmQuotaReserve {
        key,
        rpm,
        tpm,
        est_tokens,
        window_ms,
    }))
}

pub(in crate::resp) fn parse_llm_quota_settle(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "llm.quota.settle")?;
    let key = args[1].clone();
    let reservation_id: u64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_INTEGER.to_string())?
        .parse()
        .map_err(|_| errors::NOT_INTEGER.to_string())?;
    let actual_tokens: u64 = if args.len() == 4 {
        std::str::from_utf8(&args[3])
            .map_err(|_| errors::NOT_INTEGER.to_string())?
            .parse()
            .map_err(|_| errors::NOT_INTEGER.to_string())?
    } else if args.len() == 5
        && matches!(
            String::from_utf8_lossy(&args[3]).to_uppercase().as_str(),
            "ACTUAL_TOKENS" | "TOKENS"
        )
    {
        std::str::from_utf8(&args[4])
            .map_err(|_| errors::NOT_INTEGER.to_string())?
            .parse()
            .map_err(|_| errors::NOT_INTEGER.to_string())?
    } else {
        return Err(errors::SYNTAX.to_string());
    };
    Ok(Some(Command::LlmQuotaSettle {
        key,
        reservation_id,
        actual_tokens,
    }))
}

pub(in crate::resp) fn parse_agent_checkpoint_put(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "agent.checkpoint.put")?;
    let key = args[1].clone();
    let step_id = args[2].clone();
    let mut parent_id: Option<Bytes> = None;
    let mut state: Option<Bytes> = None;
    let mut meta: Option<Bytes> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "PARENT" if i + 1 < args.len() => {
                parent_id = Some(args[i + 1].clone());
                i += 2;
            }
            "STATE" if i + 1 < args.len() => {
                state = Some(args[i + 1].clone());
                i += 2;
            }
            "META" if i + 1 < args.len() => {
                meta = Some(args[i + 1].clone());
                i += 2;
            }
            _ if state.is_none() && i == 3 => {
                state = Some(args[i].clone());
                i += 1;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    let Some(state) = state else {
        return Err("missing STATE in 'agent.checkpoint.put' command".to_string());
    };
    Ok(Some(Command::AgentCheckpointPut {
        key,
        step_id,
        parent_id,
        state,
        meta,
    }))
}

pub(in crate::resp) fn parse_agent_checkpoint_get(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "agent.checkpoint.get")?;
    let key = args[1].clone();
    let step_id = if args.len() == 2 {
        None
    } else if args.len() == 3 {
        Some(args[2].clone())
    } else if args.len() == 4 && String::from_utf8_lossy(&args[2]).eq_ignore_ascii_case("STEP") {
        Some(args[3].clone())
    } else {
        return Err(errors::SYNTAX.to_string());
    };
    Ok(Some(Command::AgentCheckpointGet { key, step_id }))
}

pub(in crate::resp) fn parse_agent_checkpoint_history(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "agent.checkpoint.history")?;
    let key = args[1].clone();
    let mut from_step: Option<Bytes> = None;
    let mut limit: usize = 50;
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "FROM" | "STEP" if i + 1 < args.len() => {
                from_step = Some(args[i + 1].clone());
                i += 2;
            }
            "LIMIT" if i + 1 < args.len() => {
                let v: usize = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                limit = v;
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::AgentCheckpointHistory {
        key,
        from_step,
        limit,
    }))
}

pub(in crate::resp) fn parse_agent_tool_claim(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "agent.tool.claim")?;
    let key = args[1].clone();
    let call_id = args[2].clone();
    let mut ttl_ms: u64 = 30_000;
    let mut input: Option<Bytes> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "TTL" | "PX" if i + 1 < args.len() => {
                let v: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                ttl_ms = v;
                i += 2;
            }
            "INPUT" if i + 1 < args.len() => {
                input = Some(args[i + 1].clone());
                i += 2;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    Ok(Some(Command::AgentToolClaim {
        key,
        call_id,
        ttl_ms,
        input,
    }))
}

pub(in crate::resp) fn parse_agent_tool_complete(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "agent.tool.complete")?;
    let key = args[1].clone();
    let call_id = args[2].clone();
    let mut output: Option<Bytes> = None;
    let mut ttl_ms: Option<u64> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "OUTPUT" if i + 1 < args.len() => {
                output = Some(args[i + 1].clone());
                i += 2;
            }
            "TTL" | "PX" if i + 1 < args.len() => {
                let v: u64 = std::str::from_utf8(&args[i + 1])
                    .map_err(|_| errors::NOT_INTEGER.to_string())?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER.to_string())?;
                ttl_ms = Some(v);
                i += 2;
            }
            _ if output.is_none() && i == 3 => {
                output = Some(args[i].clone());
                i += 1;
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
    }
    let Some(output) = output else {
        return Err("missing OUTPUT in 'agent.tool.complete' command".to_string());
    };
    Ok(Some(Command::AgentToolComplete {
        key,
        call_id,
        output,
        ttl_ms,
    }))
}

pub(in crate::resp) fn parse_mcp_call(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 2 || args.len() > 3 {
        return Err(arity_error("mcp.call"));
    }
    let tool = String::from_utf8_lossy(&args[1]).to_string();
    let args_json = if args.len() == 3 {
        args[2].clone()
    } else {
        Bytes::from_static(b"{}")
    };
    Ok(Some(Command::McpCall { tool, args_json }))
}
