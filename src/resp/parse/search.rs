use crate::resp::*;

pub(in crate::resp) fn parse_ft_create(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "ft.create")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let mut on_type = "HASH".to_string();
    let mut prefixes = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "ON" && i + 1 < args.len() {
            on_type = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
            i += 2;
        } else if opt == "PREFIX" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(1);
            i += 2;
            for arg in counted_args(&args, i, count, "PREFIX")? {
                prefixes.push(String::from_utf8_lossy(arg).to_string());
            }
            i += count;
        } else if opt == "SCHEMA" {
            i += 1;
            break;
        } else {
            i += 1;
        }
    }

    let mut fields = std::collections::HashMap::new();
    let mut schema_fields = Vec::new();
    while i < args.len() {
        let identifier = String::from_utf8_lossy(&args[i]).to_string();
        i += 1;
        if i >= args.len() {
            break;
        }
        let mut alias = identifier.clone();
        if i < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "AS" {
            if i + 1 < args.len() {
                alias = String::from_utf8_lossy(&args[i + 1]).to_string();
                i += 2;
            }
        } else if alias.starts_with("$.") {
            alias = alias
                .trim_start_matches("$.")
                .trim_end_matches(".*")
                .trim_end_matches("[*]")
                .to_string();
        }

        if i >= args.len() {
            break;
        }

        let ftype_str = String::from_utf8_lossy(&args[i]).to_uppercase();
        i += 1;
        let field_type = match ftype_str.as_str() {
            "TEXT" => {
                let mut weight = 1.0;
                let mut sortable = false;
                let mut nostem = false;
                while i < args.len() {
                    let sub_opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub_opt == "WEIGHT" && i + 1 < args.len() {
                        weight = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(1.0);
                        i += 2;
                    } else if sub_opt == "SORTABLE" {
                        sortable = true;
                        i += 1;
                    } else if sub_opt == "NOSTEM" {
                        nostem = true;
                        i += 1;
                    } else {
                        break;
                    }
                }
                Some(crate::search::FieldType::Text {
                    weight,
                    sortable,
                    nostem,
                })
            }
            "NUMERIC" => {
                let mut sortable = false;
                if i < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "SORTABLE"
                {
                    sortable = true;
                    i += 1;
                }
                Some(crate::search::FieldType::Numeric { sortable })
            }
            "TAG" => {
                let mut separator = ',';
                let mut casesensitive = false;
                while i < args.len() {
                    let sub_opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub_opt == "SEPARATOR" && i + 1 < args.len() {
                        separator = String::from_utf8_lossy(&args[i + 1])
                            .chars()
                            .next()
                            .unwrap_or(',');
                        i += 2;
                    } else if sub_opt == "CASESENSITIVE" {
                        casesensitive = true;
                        i += 1;
                    } else {
                        break;
                    }
                }
                Some(crate::search::FieldType::Tag {
                    separator,
                    casesensitive,
                })
            }
            "VECTOR" => {
                if i >= args.len() {
                    return Err("Bad arguments for vector field: missing algorithm".to_string());
                }
                let algorithm = String::from_utf8_lossy(&args[i]).to_uppercase();
                if algorithm != "HNSW" && algorithm != "FLAT" {
                    return Err(format!(
                        "Bad arguments for vector similarity algorithm: {}",
                        algorithm
                    ));
                }
                i += 1;
                // `<nargs>` is mandatory in RediSearch; accept its absence for
                // backward compatibility and parse attribute pairs greedily instead.
                let nargs = if i < args.len() {
                    String::from_utf8_lossy(&args[i]).parse::<usize>().ok()
                } else {
                    None
                };
                let end = match nargs {
                    Some(n) => {
                        i += 1;
                        if n % 2 != 0 || n > args.len() - i {
                            return Err(format!(
                                "Bad arguments for vector similarity {} index arguments",
                                algorithm
                            ));
                        }
                        i + n
                    }
                    None => args.len(),
                };
                let mut dim: Option<usize> = None;
                let mut distance_metric: Option<String> = None;
                let mut data_type: Option<crate::search::VectorDataType> = None;
                let mut attrs = crate::search::VectorFieldAttrs::default();
                let bad = |attr: &str| {
                    format!(
                        "Bad arguments for vector similarity {} argument {}",
                        algorithm, attr
                    )
                };
                while i + 1 < args.len() && (nargs.is_none() || i < end) {
                    let attr = String::from_utf8_lossy(&args[i]).to_uppercase();
                    let val = String::from_utf8_lossy(&args[i + 1]).to_string();
                    let parse_usize = |v: &str| v.parse::<usize>().map_err(|_| bad(&attr));
                    match attr.as_str() {
                        "TYPE" => {
                            data_type = Some(
                                crate::search::VectorDataType::parse(&val)
                                    .ok_or_else(|| bad("TYPE"))?,
                            );
                        }
                        "DIM" => {
                            let d = parse_usize(&val)?;
                            if d == 0 || d > crate::vector::MAX_VECTOR_DIM {
                                return Err(bad("DIM"));
                            }
                            dim = Some(d);
                        }
                        "DISTANCE_METRIC" => {
                            let m = val.to_uppercase();
                            if !matches!(m.as_str(), "L2" | "IP" | "COSINE") {
                                return Err(bad("DISTANCE_METRIC"));
                            }
                            distance_metric = Some(m);
                        }
                        "INITIAL_CAP" => attrs.initial_cap = parse_usize(&val)?,
                        "BLOCK_SIZE" if algorithm == "FLAT" => {
                            attrs.block_size = parse_usize(&val)?
                        }
                        "M" if algorithm == "HNSW" => {
                            attrs.m = parse_usize(&val)?;
                            if attrs.m > crate::vector::MAX_HNSW_M {
                                return Err(bad("M"));
                            }
                        }
                        "EF_CONSTRUCTION" if algorithm == "HNSW" => {
                            attrs.ef_construction = parse_usize(&val)?
                        }
                        "EF_RUNTIME" if algorithm == "HNSW" => {
                            attrs.ef_runtime = parse_usize(&val)?
                        }
                        "EPSILON" if algorithm == "HNSW" => {
                            attrs.epsilon = val
                                .parse::<f64>()
                                .ok()
                                .filter(|e| *e > 0.0)
                                .ok_or_else(|| bad("EPSILON"))?
                        }
                        _ if nargs.is_none() => break,
                        _ => return Err(bad(&attr)),
                    }
                    i += 2;
                }
                if nargs.is_some() {
                    i = end;
                }
                let Some(dim) = dim else {
                    return Err(format!(
                        "Missing mandatory parameter: cannot create {} index without specifying DIM",
                        algorithm
                    ));
                };
                let Some(distance_metric) = distance_metric else {
                    return Err(format!(
                        "Missing mandatory parameter: cannot create {} index without specifying DISTANCE_METRIC",
                        algorithm
                    ));
                };
                let Some(data_type) = data_type else {
                    return Err(format!(
                        "Missing mandatory parameter: cannot create {} index without specifying TYPE",
                        algorithm
                    ));
                };
                attrs.data_type = data_type;
                Some(crate::search::FieldType::Vector {
                    dim,
                    distance_metric,
                    algorithm,
                    attrs,
                })
            }
            _ => None,
        };

        if let Some(ftype) = field_type {
            fields.insert(alias.clone(), ftype.clone());
            if alias != identifier {
                fields.insert(identifier.clone(), ftype.clone());
            }
            schema_fields.push(crate::search::SchemaField {
                identifier,
                alias,
                field_type: ftype,
            });
        }
    }
    Ok(Some(Command::FtCreate {
        index,
        on_type,
        prefixes,
        fields,
        schema_fields,
    }))
}

pub(in crate::resp) fn parse_ft_search(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "ft.search")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let query = String::from_utf8_lossy(&args[2]).to_string();
    let mut options = crate::search::SearchOptions::default();

    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "NOCONTENT" {
            options.nocontent = true;
            i += 1;
        } else if opt == "WITHSCORES" {
            options.withscores = true;
            i += 1;
        } else if opt == "RRF" {
            let mut k_val = 60.0;
            if i + 1 < args.len()
                && let Ok(parsed_k) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                && parsed_k > 0.0
            {
                k_val = parsed_k;
                i += 2;
            } else {
                i += 1;
            }
            options.rrf_k = Some(k_val);
            options.linear_weights = None;
        } else if opt == "LINEAR" {
            let mut alpha = 0.5;
            let mut beta = 0.5;
            if i + 2 < args.len()
                && let Ok(a) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                && let Ok(b) = String::from_utf8_lossy(&args[i + 2]).parse::<f64>()
            {
                alpha = a;
                beta = b;
                i += 3;
            } else {
                i += 1;
            }
            options.linear_weights = Some((alpha, beta));
            options.rrf_k = None;
        } else if opt == "SCORER" && i + 1 < args.len() {
            let scorer = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
            i += 2;
            if scorer == "RRF" {
                let mut k_val = 60.0;
                if i + 1 < args.len()
                    && String::from_utf8_lossy(&args[i]).eq_ignore_ascii_case("K")
                    && let Ok(parsed_k) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    && parsed_k > 0.0
                {
                    k_val = parsed_k;
                    i += 2;
                }
                options.rrf_k = Some(k_val);
                options.linear_weights = None;
            } else if scorer == "LINEAR" {
                let mut alpha = 0.5;
                let mut beta = 0.5;
                while i + 1 < args.len() {
                    let sub = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub == "ALPHA"
                        && let Ok(a) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    {
                        alpha = a;
                        i += 2;
                    } else if sub == "BETA"
                        && let Ok(b) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    {
                        beta = b;
                        i += 2;
                    } else {
                        break;
                    }
                }
                options.linear_weights = Some((alpha, beta));
                options.rrf_k = None;
            }
        } else if opt == "LIMIT" && i + 2 < args.len() {
            options.offset = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            options.limit = String::from_utf8_lossy(&args[i + 2]).parse().unwrap_or(10);
            i += 3;
        } else if opt == "SORTBY" && i + 1 < args.len() {
            let field = String::from_utf8_lossy(&args[i + 1]).to_string();
            let mut asc = true;
            i += 2;
            if i < args.len() {
                let dir = String::from_utf8_lossy(&args[i]).to_uppercase();
                if dir == "DESC" {
                    asc = false;
                    i += 1;
                } else if dir == "ASC" {
                    asc = true;
                    i += 1;
                }
            }
            options.sortby = Some((field, asc));
        } else if opt == "RETURN" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            let r_fields = counted_args(&args, i, count, "RETURN")?
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            i += count;
            options.return_fields = Some(r_fields);
        } else if opt == "PARAMS" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            i += parse_ft_params(&args, i, count, &mut options.params)?;
        } else if opt == "DIALECT" && i + 1 < args.len() {
            let d: u32 = String::from_utf8_lossy(&args[i + 1])
                .parse()
                .map_err(|_| "DIALECT requires a non-negative integer".to_string())?;
            if !(1..=4).contains(&d) {
                return Err(format!("Unsupported dialect version {}", d));
            }
            options.dialect = Some(d);
            i += 2;
        } else if opt == "TIMEOUT" && i + 1 < args.len() {
            let ms: u64 = String::from_utf8_lossy(&args[i + 1])
                .parse()
                .map_err(|_| "TIMEOUT requires a non-negative integer".to_string())?;
            options.timeout_ms = Some(ms);
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(Some(Command::FtSearch {
        index,
        query,
        options: Box::new(options),
    }))
}

pub(in crate::resp) fn parse_ft_aggregate(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "ft.aggregate")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let query = String::from_utf8_lossy(&args[2]).to_string();
    let mut options = crate::search::AggregateOptions::default();

    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "LOAD" && i + 1 < args.len() {
            let nargs: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            for a in counted_args(&args, i, nargs, "LOAD")? {
                options.load_fields.push(strip_field_sigil(a));
            }
            i += nargs;
        } else if opt == "GROUPBY" && i + 1 < args.len() {
            let num_fields: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            let group_fields: Vec<String> = counted_args(&args, i, num_fields, "GROUPBY")?
                .iter()
                .map(strip_field_sigil)
                .collect();
            i += num_fields;
            let mut reducers = Vec::new();
            while i < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "REDUCE" {
                i += 1;
                if i >= args.len() {
                    break;
                }
                let func = String::from_utf8_lossy(&args[i]).to_uppercase();
                i += 1;
                let nargs: usize = if i < args.len() {
                    String::from_utf8_lossy(&args[i]).parse().unwrap_or(0)
                } else {
                    0
                };
                i += 1;
                let reduce_args: Vec<String> = counted_args(&args, i, nargs, "REDUCE")?
                    .iter()
                    .map(strip_field_sigil)
                    .collect();
                i += nargs;
                let mut alias = func.to_lowercase();
                if i + 1 < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "AS" {
                    alias = String::from_utf8_lossy(&args[i + 1]).to_string();
                    i += 2;
                }
                match func.as_str() {
                    "COUNT" => reducers.push(crate::search::Reducer::Count { alias }),
                    "SUM" => {
                        let field = reduce_args.into_iter().next().unwrap_or_default();
                        reducers.push(crate::search::Reducer::Sum { field, alias });
                    }
                    "AVG" => {
                        let field = reduce_args.into_iter().next().unwrap_or_default();
                        reducers.push(crate::search::Reducer::Avg { field, alias });
                    }
                    "MIN" => {
                        let field = reduce_args.into_iter().next().unwrap_or_default();
                        reducers.push(crate::search::Reducer::Min { field, alias });
                    }
                    "MAX" => {
                        let field = reduce_args.into_iter().next().unwrap_or_default();
                        reducers.push(crate::search::Reducer::Max { field, alias });
                    }
                    _ => {}
                }
            }
            options.stages.push(crate::search::AggregateStage::Group(
                crate::search::GroupByStage {
                    fields: group_fields,
                    reducers,
                },
            ));
        } else if opt == "APPLY" && i + 1 < args.len() {
            let expr = String::from_utf8_lossy(&args[i + 1]).to_string();
            i += 2;
            let mut alias = expr.clone();
            if i + 1 < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "AS" {
                alias = String::from_utf8_lossy(&args[i + 1]).to_string();
                i += 2;
            }
            options.stages.push(crate::search::AggregateStage::Apply(
                crate::search::ApplyStage { expr, alias },
            ));
        } else if opt == "SORTBY" && i + 1 < args.len() {
            let nargs: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            let mut sort_fields = Vec::new();
            let mut count = 0;
            while count < nargs && i < args.len() {
                let mut f = String::from_utf8_lossy(&args[i]).to_string();
                if let Some(stripped) = f.strip_prefix('@') {
                    f = stripped.to_string();
                }
                i += 1;
                count += 1;
                let mut asc = true;
                if count < nargs && i < args.len() {
                    let dir = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if dir == "DESC" {
                        asc = false;
                        i += 1;
                        count += 1;
                    } else if dir == "ASC" {
                        asc = true;
                        i += 1;
                        count += 1;
                    }
                }
                sort_fields.push((f, asc));
            }
            options.stages.push(crate::search::AggregateStage::Sort(
                crate::search::SortByStage {
                    fields: sort_fields,
                    max: None,
                },
            ));
        } else if opt == "LIMIT" && i + 2 < args.len() {
            let offset: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            let num: usize = String::from_utf8_lossy(&args[i + 2]).parse().unwrap_or(10);
            i += 3;
            options
                .stages
                .push(crate::search::AggregateStage::Limit { offset, num });
        } else if opt == "FILTER" && i + 1 < args.len() {
            let expr = String::from_utf8_lossy(&args[i + 1]).to_string();
            i += 2;
            options
                .stages
                .push(crate::search::AggregateStage::Filter(expr));
        } else if (opt == "DIALECT" || opt == "TIMEOUT") && i + 1 < args.len() {
            i += 2;
        } else {
            i += 1;
        }
    }

    Ok(Some(Command::FtAggregate {
        index,
        query,
        options,
    }))
}

pub(in crate::resp) fn parse_ft_add(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "ft.add")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let doc_id = String::from_utf8_lossy(&args[2]).to_string();
    let score: f64 = String::from_utf8_lossy(&args[3]).parse().unwrap_or(1.0);
    let mut fields = Vec::new();
    let mut i = 4;
    while i < args.len() {
        if String::from_utf8_lossy(&args[i]).to_uppercase() == "FIELDS" {
            i += 1;
            break;
        }
        i += 1;
    }
    while i + 1 < args.len() {
        let f = String::from_utf8_lossy(&args[i]).to_string();
        let v = String::from_utf8_lossy(&args[i + 1]).to_string();
        fields.push((f, v));
        i += 2;
    }
    Ok(Some(Command::FtAdd {
        index,
        doc_id,
        score,
        fields,
    }))
}

pub(in crate::resp) fn parse_ft_alter(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "ft.alter")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let mut i = 2;
    while i < args.len() {
        let tok = String::from_utf8_lossy(&args[i]).to_uppercase();
        if tok == "SCHEMA" {
            i += 1;
            if i < args.len() && String::from_utf8_lossy(&args[i]).eq_ignore_ascii_case("ADD") {
                i += 1;
            }
            break;
        }
        i += 1;
    }
    if i >= args.len() {
        return Err("syntax error in 'ft.alter': expected SCHEMA ADD <field> <type>".to_string());
    }
    let mut fields = std::collections::HashMap::new();
    let mut schema_fields = Vec::new();
    while i < args.len() {
        let identifier = String::from_utf8_lossy(&args[i]).to_string();
        i += 1;
        if i >= args.len() {
            break;
        }
        let mut alias = identifier.clone();
        if i < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "AS" {
            if i + 1 < args.len() {
                alias = String::from_utf8_lossy(&args[i + 1]).to_string();
                i += 2;
            }
        } else if alias.starts_with("$.") {
            alias = alias
                .trim_start_matches("$.")
                .trim_end_matches(".*")
                .trim_end_matches("[*]")
                .to_string();
        }
        if i >= args.len() {
            break;
        }
        let ftype_str = String::from_utf8_lossy(&args[i]).to_uppercase();
        i += 1;
        let field_type = match ftype_str.as_str() {
            "TEXT" => {
                let mut weight = 1.0;
                let mut sortable = false;
                let mut nostem = false;
                while i < args.len() {
                    let sub_opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub_opt == "WEIGHT" && i + 1 < args.len() {
                        weight = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(1.0);
                        i += 2;
                    } else if sub_opt == "SORTABLE" {
                        sortable = true;
                        i += 1;
                    } else if sub_opt == "NOSTEM" {
                        nostem = true;
                        i += 1;
                    } else {
                        break;
                    }
                }
                Some(crate::search::FieldType::Text {
                    weight,
                    sortable,
                    nostem,
                })
            }
            "NUMERIC" => {
                let mut sortable = false;
                if i < args.len() && String::from_utf8_lossy(&args[i]).to_uppercase() == "SORTABLE"
                {
                    sortable = true;
                    i += 1;
                }
                Some(crate::search::FieldType::Numeric { sortable })
            }
            "TAG" => {
                let mut separator = ',';
                let mut casesensitive = false;
                while i < args.len() {
                    let sub_opt = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub_opt == "SEPARATOR" && i + 1 < args.len() {
                        separator = String::from_utf8_lossy(&args[i + 1])
                            .chars()
                            .next()
                            .unwrap_or(',');
                        i += 2;
                    } else if sub_opt == "CASESENSITIVE" {
                        casesensitive = true;
                        i += 1;
                    } else {
                        break;
                    }
                }
                Some(crate::search::FieldType::Tag {
                    separator,
                    casesensitive,
                })
            }
            "VECTOR" => {
                if i >= args.len() {
                    return Err("Bad arguments for vector field: missing algorithm".to_string());
                }
                let algorithm = String::from_utf8_lossy(&args[i]).to_uppercase();
                i += 1;
                let nargs = if i < args.len() {
                    String::from_utf8_lossy(&args[i]).parse::<usize>().ok()
                } else {
                    None
                };
                let end = match nargs {
                    Some(n) => {
                        i += 1;
                        (i + n).min(args.len())
                    }
                    None => args.len(),
                };
                let mut dim = 1usize;
                let mut distance_metric = "COSINE".to_string();
                let mut attrs = crate::search::VectorFieldAttrs::default();
                while i + 1 < args.len() && (nargs.is_none() || i < end) {
                    let attr = String::from_utf8_lossy(&args[i]).to_uppercase();
                    let val = String::from_utf8_lossy(&args[i + 1]).to_string();
                    match attr.as_str() {
                        "TYPE" => {
                            if let Some(dt) = crate::search::VectorDataType::parse(&val) {
                                attrs.data_type = dt;
                            }
                        }
                        "DIM" => dim = val.parse().unwrap_or(1),
                        "DISTANCE_METRIC" => distance_metric = val.to_uppercase(),
                        "INITIAL_CAP" => attrs.initial_cap = val.parse().unwrap_or(1024),
                        "M" => attrs.m = val.parse().unwrap_or(16),
                        "EF_CONSTRUCTION" => attrs.ef_construction = val.parse().unwrap_or(200),
                        "EF_RUNTIME" => attrs.ef_runtime = val.parse().unwrap_or(10),
                        "EPSILON" => attrs.epsilon = val.parse().unwrap_or(0.01),
                        _ if nargs.is_none() => break,
                        _ => {}
                    }
                    i += 2;
                }
                if nargs.is_some() {
                    i = end;
                }
                for (attr, val, max) in [
                    ("DIM", dim, crate::vector::MAX_VECTOR_DIM),
                    ("M", attrs.m, crate::vector::MAX_HNSW_M),
                ] {
                    if val > max {
                        return Err(format!(
                            "Bad arguments for vector similarity {} argument {}",
                            algorithm, attr
                        ));
                    }
                }
                Some(crate::search::FieldType::Vector {
                    dim,
                    distance_metric,
                    algorithm,
                    attrs,
                })
            }
            _ => None,
        };
        if let Some(ftype) = field_type {
            fields.insert(alias.clone(), ftype.clone());
            if alias != identifier {
                fields.insert(identifier.clone(), ftype.clone());
            }
            schema_fields.push(crate::search::SchemaField {
                identifier,
                alias,
                field_type: ftype,
            });
        }
    }
    if schema_fields.is_empty() {
        return Err("syntax error in 'ft.alter': no valid schema fields provided".to_string());
    }
    Ok(Some(Command::FtAlter {
        index,
        fields,
        schema_fields,
    }))
}

pub(in crate::resp) fn parse_ft_profile(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    // FT.PROFILE <index> SEARCH [LIMITED] QUERY <query> [options ...]
    arity_min(&args, 5, "ft.profile")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let mut i = 2;
    let mut query_opt = None;
    while i < args.len() {
        let tok = String::from_utf8_lossy(&args[i]).to_uppercase();
        if tok == "QUERY" && i + 1 < args.len() {
            query_opt = Some(String::from_utf8_lossy(&args[i + 1]).to_string());
            i += 2;
            break;
        }
        i += 1;
    }
    let query =
        query_opt.ok_or_else(|| "syntax error in 'ft.profile': missing QUERY".to_string())?;
    let mut options = crate::search::SearchOptions::default();
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "NOCONTENT" {
            options.nocontent = true;
            i += 1;
        } else if opt == "WITHSCORES" {
            options.withscores = true;
            i += 1;
        } else if opt == "LIMIT" && i + 2 < args.len() {
            options.offset = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            options.limit = String::from_utf8_lossy(&args[i + 2]).parse().unwrap_or(10);
            i += 3;
        } else if opt == "PARAMS" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            i += parse_ft_params(&args, i, count, &mut options.params)?;
        } else if (opt == "DIALECT" || opt == "TIMEOUT") && i + 1 < args.len() {
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(Some(Command::FtProfile {
        index,
        query,
        options: Box::new(options),
    }))
}

pub(in crate::resp) fn parse_ft_hybrid(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    // FT.HYBRID <index> <text_query> <vector_query> [SCORER RRF [K <k>] | LINEAR [ALPHA <a>] [BETA <b>]] [LIMIT ...] [PARAMS ...] [WITHSCORES] [NOCONTENT]
    arity_min(&args, 4, "ft.hybrid")?;
    let index = String::from_utf8_lossy(&args[1]).to_string();
    let text_query = String::from_utf8_lossy(&args[2]).to_string();
    let vec_query = String::from_utf8_lossy(&args[3]).to_string();
    let trimmed_vec = vec_query.trim();
    let query = if let Some(knn_tail) = trimmed_vec
        .strip_prefix("*=>")
        .or_else(|| trimmed_vec.strip_prefix("=>"))
    {
        format!("({})=>{}", text_query, knn_tail)
    } else if trimmed_vec.starts_with("[KNN") {
        format!("({})=>{}", text_query, trimmed_vec)
    } else {
        format!("{} {}", text_query, trimmed_vec)
    };
    let mut options = crate::search::SearchOptions {
        rrf_k: Some(60.0),
        ..Default::default()
    };
    let mut i = 4;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        if opt == "NOCONTENT" {
            options.nocontent = true;
            i += 1;
        } else if opt == "WITHSCORES" {
            options.withscores = true;
            i += 1;
        } else if opt == "RRF" {
            let mut k_val = 60.0;
            if i + 1 < args.len()
                && let Ok(parsed_k) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                && parsed_k > 0.0
            {
                k_val = parsed_k;
                i += 2;
            } else {
                i += 1;
            }
            options.rrf_k = Some(k_val);
            options.linear_weights = None;
        } else if opt == "LINEAR" {
            let mut alpha = 0.5;
            let mut beta = 0.5;
            if i + 2 < args.len()
                && let Ok(a) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                && let Ok(b) = String::from_utf8_lossy(&args[i + 2]).parse::<f64>()
            {
                alpha = a;
                beta = b;
                i += 3;
            } else {
                i += 1;
            }
            options.linear_weights = Some((alpha, beta));
            options.rrf_k = None;
        } else if opt == "SCORER" && i + 1 < args.len() {
            let scorer = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
            i += 2;
            if scorer == "RRF" {
                let mut k_val = 60.0;
                if i + 1 < args.len()
                    && String::from_utf8_lossy(&args[i]).eq_ignore_ascii_case("K")
                    && let Ok(parsed_k) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    && parsed_k > 0.0
                {
                    k_val = parsed_k;
                    i += 2;
                } else if i < args.len()
                    && let Ok(parsed_k) = String::from_utf8_lossy(&args[i]).parse::<f64>()
                    && parsed_k > 0.0
                {
                    k_val = parsed_k;
                    i += 1;
                }
                options.rrf_k = Some(k_val);
                options.linear_weights = None;
            } else if scorer == "LINEAR" {
                let mut alpha = 0.5;
                let mut beta = 0.5;
                while i + 1 < args.len() {
                    let sub = String::from_utf8_lossy(&args[i]).to_uppercase();
                    if sub == "ALPHA"
                        && let Ok(a) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    {
                        alpha = a;
                        i += 2;
                    } else if sub == "BETA"
                        && let Ok(b) = String::from_utf8_lossy(&args[i + 1]).parse::<f64>()
                    {
                        beta = b;
                        i += 2;
                    } else {
                        break;
                    }
                }
                options.linear_weights = Some((alpha, beta));
                options.rrf_k = None;
            }
        } else if opt == "LIMIT" && i + 2 < args.len() {
            options.offset = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            options.limit = String::from_utf8_lossy(&args[i + 2]).parse().unwrap_or(10);
            i += 3;
        } else if opt == "RETURN" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            let r_fields = counted_args(&args, i, count, "RETURN")?
                .iter()
                .map(|a| String::from_utf8_lossy(a).to_string())
                .collect();
            i += count;
            options.return_fields = Some(r_fields);
        } else if opt == "PARAMS" && i + 1 < args.len() {
            let count: usize = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
            i += 2;
            i += parse_ft_params(&args, i, count, &mut options.params)?;
        } else if (opt == "DIALECT" || opt == "TIMEOUT") && i + 1 < args.len() {
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(Some(Command::FtSearch {
        index,
        query,
        options: Box::new(options),
    }))
}
