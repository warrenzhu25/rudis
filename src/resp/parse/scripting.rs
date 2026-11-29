use crate::resp::*;

pub(in crate::resp) fn parse_eval(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let cmd_name = String::from_utf8_lossy(&args[0]).to_uppercase();
    let read_only = cmd_name == "EVAL_RO";
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let script = args[1].clone();
    let numkeys_str = std::str::from_utf8(&args[2]).unwrap_or("");
    if numkeys_str.starts_with('-') {
        return Err("ERR Number of keys can't be negative".to_string());
    }
    let numkeys: usize = match numkeys_str.parse::<usize>() {
        Ok(n) => n,
        Err(_) => return Err("ERR value is not an integer or out of range".to_string()),
    };
    if numkeys > args.len() - 3 {
        return Err("ERR Number of keys can't be greater than number of args".to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    let script_args = args[3 + numkeys..].to_vec();
    Ok(Some(Command::Eval {
        script,
        keys,
        args: script_args,
        read_only,
        auth_user: String::new(),
    }))
}

pub(in crate::resp) fn parse_evalsha(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let cmd_name = String::from_utf8_lossy(&args[0]).to_uppercase();
    let read_only = cmd_name == "EVALSHA_RO";
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let sha = args[1].clone();
    let numkeys_str = std::str::from_utf8(&args[2]).unwrap_or("");
    if numkeys_str.starts_with('-') {
        return Err("ERR Number of keys can't be negative".to_string());
    }
    let numkeys: usize = match numkeys_str.parse::<usize>() {
        Ok(n) => n,
        Err(_) => return Err("ERR value is not an integer or out of range".to_string()),
    };
    if numkeys > args.len() - 3 {
        return Err("ERR Number of keys can't be greater than number of args".to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    let script_args = args[3 + numkeys..].to_vec();
    Ok(Some(Command::Evalsha {
        sha,
        keys,
        args: script_args,
        read_only,
        auth_user: String::new(),
    }))
}

pub(in crate::resp) fn parse_script(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "script")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "LOAD" => {
            arity_exact(&args, 3, "script|load")?;
            Ok(Some(Command::ScriptLoad(args[2].clone())))
        }
        "EXISTS" => {
            arity_min(&args, 3, "script|exists")?;
            Ok(Some(Command::ScriptExists(args[2..].to_vec())))
        }
        "FLUSH" => Ok(Some(Command::ScriptFlush)),
        "KILL" if args.len() == 2 => Ok(Some(Command::ScriptKill)),
        "HELP" if args.len() == 2 => Ok(Some(Command::Unknown("SCRIPT HELP".to_string()))),
        _ => Err(format!(
            "ERR Unknown SCRIPT subcommand or wrong number of arguments for '{}'",
            sub
        )),
    }
}

pub(in crate::resp) fn parse_function(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "function")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "LOAD" => {
            arity_min(&args, 3, "function|load")?;
            let (replace, code) = if args.len() == 3 {
                (false, args[2].clone())
            } else if args.len() == 4 {
                let opt = String::from_utf8_lossy(&args[2]).to_uppercase();
                if opt == "REPLACE" {
                    (true, args[3].clone())
                } else {
                    return Err(format!(
                        "ERR Unknown option given: '{}'",
                        String::from_utf8_lossy(&args[2])
                    ));
                }
            } else {
                return Err(format!(
                    "ERR Unknown option given: '{}'",
                    String::from_utf8_lossy(&args[2])
                ));
            };
            Ok(Some(Command::FunctionLoad { replace, code }))
        }
        "DUMP" => {
            arity_exact(&args, 2, "function|dump")?;
            Ok(Some(Command::FunctionDump))
        }
        "RESTORE" => {
            if args.len() < 3 || args.len() > 4 {
                return Err("ERR unknown subcommand or wrong number of arguments for 'restore'. Try FUNCTION HELP.".to_string());
            }
            let payload = args[2].clone();
            let policy = if args.len() == 4 {
                let p = String::from_utf8_lossy(&args[3]).to_uppercase();
                if p != "FLUSH" && p != "APPEND" && p != "REPLACE" {
                    return Err("ERR unknown subcommand or wrong number of arguments for 'restore'. Try FUNCTION HELP.".to_string());
                }
                p
            } else {
                "APPEND".to_string()
            };
            Ok(Some(Command::FunctionRestore { payload, policy }))
        }
        "LIST" => {
            let mut library_name_pattern = None;
            let mut with_code = false;
            let mut i = 2;
            while i < args.len() {
                let arg = String::from_utf8_lossy(&args[i]);
                if arg.eq_ignore_ascii_case("WITHCODE") && !with_code {
                    with_code = true;
                } else if arg.eq_ignore_ascii_case("LIBRARYNAME") && library_name_pattern.is_none()
                {
                    if i + 1 >= args.len() {
                        return Err("ERR library name argument was not given".to_string());
                    }
                    i += 1;
                    library_name_pattern = Some(String::from_utf8_lossy(&args[i]).to_string());
                } else {
                    let sanitized: String = arg
                        .chars()
                        .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
                        .collect();
                    return Err(format!("ERR Unknown argument {}", sanitized));
                }
                i += 1;
            }
            Ok(Some(Command::FunctionList {
                library_name_pattern,
                with_code,
            }))
        }
        "FLUSH" => {
            if args.len() > 3 {
                return Err("ERR unknown subcommand or wrong number of arguments for 'flush'. Try FUNCTION HELP.".to_string());
            }
            if args.len() == 3 {
                let mode = String::from_utf8_lossy(&args[2]).to_uppercase();
                if mode != "ASYNC" && mode != "SYNC" {
                    return Err("ERR FUNCTION FLUSH only supports SYNC|ASYNC option".to_string());
                }
            }
            Ok(Some(Command::FunctionFlush))
        }
        "STATS" => Ok(Some(Command::FunctionStats)),
        "KILL" => Ok(Some(Command::FunctionKill)),
        "HELP" => Ok(Some(Command::Unknown("FUNCTION HELP".to_string()))),
        "DELETE" => {
            arity_exact(&args, 3, "function|delete")?;
            let lib = String::from_utf8_lossy(&args[2]).to_string();
            Ok(Some(Command::FunctionDelete(lib)))
        }
        _ => Err(
            "ERR unknown subcommand or wrong number of arguments for 'function' command"
                .to_string(),
        ),
    }
}

pub(in crate::resp) fn parse_fcall(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let cmd_name = String::from_utf8_lossy(&args[0]).to_uppercase();
    let read_only = cmd_name == "FCALL_RO";
    if args.len() < 3 {
        return Err(arity_error(&cmd_name.to_lowercase()));
    }
    let function = String::from_utf8_lossy(&args[1]).to_string();
    let numkeys_str = std::str::from_utf8(&args[2]).unwrap_or("");
    if numkeys_str.starts_with('-') {
        return Err("ERR Number of keys can't be negative".to_string());
    }
    let numkeys: usize = match numkeys_str.parse::<usize>() {
        Ok(n) => n,
        Err(_) => {
            return Err(
                "ERR Bad number of keys provided, please give a non negative number".to_string(),
            );
        }
    };
    if numkeys > args.len() - 3 {
        return Err("ERR Number of keys can't be greater than number of args".to_string());
    }
    let keys = args[3..3 + numkeys].to_vec();
    let func_args = args[3 + numkeys..].to_vec();
    Ok(Some(Command::Fcall {
        function,
        keys,
        args: func_args,
        read_only,
        auth_user: String::new(),
    }))
}
