//! `execute_local_command` for this command group.

use super::*;

/// From this shard's AOF: every shard logs the index definitions
/// (see `Router::create_search_index`), so replay (re)defines the
/// index on this shard alone and re-indexes its keys.
pub(super) fn exec_ft_create(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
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
    db.define_search_index(crate::search::IndexSchema {
        name: index.clone(),
        on_type: on_type.clone(),
        prefixes: prefixes.clone(),
        fields: (**fields).clone(),
        schema_fields: (**schema_fields).clone(),
    });
    changelog.record(cmd);
    out.extend_from_slice(b"+OK\r\n");
    false
}

pub(super) fn exec_ft_alter(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::FtAlter {
        index,
        fields,
        schema_fields,
    } = cmd
    else {
        unreachable!()
    };
    match db.alter_search_index(index, fields.clone(), schema_fields.clone()) {
        Ok(()) => {
            changelog.record(cmd);
            out.extend_from_slice(b"+OK\r\n");
        }
        Err(e) => write_resp_err(out, format!("ERR {}", e)),
    }
    false
}

pub(super) fn exec_ft_drop_index(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::FtDropIndex { index, .. } = cmd else {
        unreachable!()
    };
    let dropped = db.drop_search_index(index);
    if crate::search::drop_search_index(index).is_ok() || dropped {
        changelog.record(cmd);
        out.extend_from_slice(b"+OK\r\n");
    } else {
        write_resp_err(out, format!("ERR Unknown Index name: {}", index));
    }
    false
}
