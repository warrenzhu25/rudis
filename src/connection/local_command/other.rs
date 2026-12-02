//! `execute_local_command` for this command group.

use super::*;

pub(in crate::connection) fn exec_pubsub_help(out: &mut Vec<u8>) -> bool {
    let help_lines = [
        "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CHANNELS [<pattern>]",
        "    Return the currently active channels matching a <pattern> (default: '*').",
        "NUMPAT",
        "    Return number of subscriptions to patterns (that are performed using",
        "    the PSUBSCRIBE command).",
        "NUMSUB [<channel> ...]",
        "    Return the number of subscribers for the specified channels, excluding",
        "    pattern subscriptions(default: no channels).",
        "SHARDCHANNELS [<pattern>]",
        "    Return the currently active shard level channels matching a <pattern> (default: '*').",
        "SHARDNUMSUB [<shardchannel> ...]",
        "    Return the number of subscribers for the specified shard level channels.",
        "HELP",
        "    Print this help.",
    ];
    write_resp_array_header(out, help_lines.len());
    for line in help_lines {
        write_resp_status(out, line);
    }
    false
}

pub(in crate::connection) fn exec_unknown(cmd: &Command, out: &mut Vec<u8>) -> bool {
    let Command::Unknown(cmd_name) = cmd else {
        unreachable!()
    };
    // No modules can be loaded: the list is always empty.
    if cmd_name == "MODULE LIST" {
        write_resp_array_header(out, 0);
        return false;
    }
    if let Some(cmd_prefix) = cmd_name.strip_suffix(" HELP") {
        let first_line = format!(
            "{} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            cmd_prefix
        );
        let help_lines = [first_line.as_str(), "HELP -- Print this help."];
        write_resp_array_header(out, help_lines.len());
        for line in help_lines {
            write_resp_status(out, line);
        }
        return false;
    }
    let resp = format!("-ERR unknown command '{}'\r\n", err_arg(cmd_name));
    out.extend_from_slice(resp.as_bytes());
    false
}
