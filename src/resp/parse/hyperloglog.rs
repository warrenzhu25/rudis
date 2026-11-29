use crate::resp::*;

pub(in crate::resp) fn parse_pfdebug(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 2, "pfdebug")?;
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "GETREG" => {
            arity_exact(&args, 3, "pfdebug")?;
            Ok(Some(Command::PfdebugGetreg(args[2].clone())))
        }
        "ENCODING" => {
            arity_exact(&args, 3, "pfdebug")?;
            Ok(Some(Command::PfdebugEncoding(args[2].clone())))
        }
        "TODENSE" => {
            arity_exact(&args, 3, "pfdebug")?;
            Ok(Some(Command::PfdebugTodense(args[2].clone())))
        }
        "SIMD" => {
            arity_exact(&args, 3, "pfdebug")?;
            let on = matches!(
                args[2].to_ascii_lowercase().as_slice(),
                b"on" | b"1" | b"yes"
            );
            Ok(Some(Command::PfdebugSimd(on)))
        }
        _ => Err("unknown subcommand for 'pfdebug' command".to_string()),
    }
}
