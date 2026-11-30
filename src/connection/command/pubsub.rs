//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_unsubscribe(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Unsubscribe(channels) = cmd else {
        unreachable!()
    };
    if channels.is_empty() {
        out.extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n");
    } else {
        for ch in channels {
            out.extend_from_slice(&unsubscribe_reply("unsubscribe", &ch, 0));
        }
    }
    false
}

pub(super) async fn exec_sunsubscribe(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Sunsubscribe(channels) = cmd else {
        unreachable!()
    };
    if channels.is_empty() {
        out.extend_from_slice(b"*3\r\n$12\r\nsunsubscribe\r\n$-1\r\n:0\r\n");
    } else {
        for ch in channels {
            out.extend_from_slice(&unsubscribe_reply("sunsubscribe", &ch, 0));
        }
    }
    false
}

pub(super) async fn exec_punsubscribe(cmd: Command, out: &mut Vec<u8>) -> bool {
    let Command::Punsubscribe(patterns) = cmd else {
        unreachable!()
    };
    if patterns.is_empty() {
        out.extend_from_slice(b"*3\r\n$12\r\npunsubscribe\r\n$-1\r\n:0\r\n");
    } else {
        for pat in patterns {
            out.extend_from_slice(&unsubscribe_reply("punsubscribe", &pat, 0));
        }
    }
    false
}
