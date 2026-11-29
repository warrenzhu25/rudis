use crate::resp::*;

pub(in crate::resp) fn parse_json_set(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "json.set")?;
    let key = args[1].clone();
    let path = String::from_utf8_lossy(&args[2]).to_string();
    let json_val = String::from_utf8_lossy(&args[3]).to_string();
    let mut nx = false;
    let mut xx = false;
    for arg in &args[4..] {
        let opt = String::from_utf8_lossy(arg).to_uppercase();
        if opt == "NX" {
            nx = true;
        } else if opt == "XX" {
            xx = true;
        }
    }
    Ok(Some(Command::JsonSet {
        key,
        path,
        json_val,
        nx,
        xx,
    }))
}

pub(in crate::resp) fn parse_json_get(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.get")?;
    let key = args[1].clone();
    let paths = if args.len() > 2 {
        args[2..]
            .iter()
            .map(|a| String::from_utf8_lossy(a).to_string())
            .collect()
    } else {
        vec!["$".to_string()]
    };
    Ok(Some(Command::JsonGet { key, paths }))
}

pub(in crate::resp) fn parse_json_del(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.del")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonDel { key, path }))
}

pub(in crate::resp) fn parse_json_type(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.type")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonType { key, path }))
}

pub(in crate::resp) fn parse_json_strappend(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 3, "json.strappend")?;
    let key = args[1].clone();
    let (path, value) = if args.len() == 3 {
        (None, String::from_utf8_lossy(&args[2]).to_string())
    } else {
        (
            Some(String::from_utf8_lossy(&args[2]).to_string()),
            String::from_utf8_lossy(&args[3]).to_string(),
        )
    };
    Ok(Some(Command::JsonStrAppend { key, path, value }))
}

pub(in crate::resp) fn parse_json_strlen(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.strlen")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonStrLen { key, path }))
}

pub(in crate::resp) fn parse_json_arrappend(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "json.arrappend")?;
    let key = args[1].clone();
    let path = String::from_utf8_lossy(&args[2]).to_string();
    let values = args[3..]
        .iter()
        .map(|a| String::from_utf8_lossy(a).to_string())
        .collect();
    Ok(Some(Command::JsonArrAppend { key, path, values }))
}

pub(in crate::resp) fn parse_json_arrlen(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.arrlen")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonArrLen { key, path }))
}

pub(in crate::resp) fn parse_json_arrpop(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.arrpop")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    let index = if args.len() > 3 {
        String::from_utf8_lossy(&args[3]).parse::<isize>().ok()
    } else {
        None
    };
    Ok(Some(Command::JsonArrPop { key, path, index }))
}

pub(in crate::resp) fn parse_json_objkeys(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.objkeys")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonObjKeys { key, path }))
}

pub(in crate::resp) fn parse_json_objlen(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.objlen")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonObjLen { key, path }))
}

pub(in crate::resp) fn parse_json_clear(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "json.clear")?;
    let key = args[1].clone();
    let path = if args.len() > 2 {
        Some(String::from_utf8_lossy(&args[2]).to_string())
    } else {
        None
    };
    Ok(Some(Command::JsonClear { key, path }))
}
