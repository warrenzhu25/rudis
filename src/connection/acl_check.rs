//! ACL checks of commands, channels and blocked clients.

use super::*;

/// Extracts the first argument for commands that support first-arg ACL rules
/// (`+select|0`, `+debug|object`).
pub fn acl_first_arg(cmd: &Command) -> Option<Vec<u8>> {
    match cmd {
        Command::Select(db) => Some(db.to_string().into_bytes()),
        Command::Debug(args) => args.first().map(|a| a.to_vec()),
        _ => None,
    }
}

/// Checks whether `user` is permitted to execute `cmd` without recording
/// metrics or `ACL LOG` entries (used by `ACL DRYRUN` and pipeline squashing).
pub fn acl_check_user_cmd(user: &crate::acl::AclUser, cmd: &Command) -> Option<Vec<u8>> {
    let acl_name = acl_cmd_name(cmd);
    let first_arg = acl_first_arg(cmd);
    if !user.can_execute_command_with_first_arg(acl_name, first_arg.as_deref()) {
        return Some(
            format!(
                "-NOPERM this user has no permissions to run the '{}' command\r\n",
                err_arg(&acl_name.to_lowercase())
            )
            .into_bytes(),
        );
    }
    let need = acl_key_perm(cmd);
    for key in cmd_keys(cmd) {
        if !user.can_access_key(key, need) {
            return Some(
                b"-NOPERM this user has no permissions to access one of the keys used as arguments\r\n"
                    .to_vec(),
            );
        }
    }
    if acl_first_denied_channel(user, cmd).is_some() {
        return Some(NOPERM_CHANNEL.to_vec());
    }
    None
}

pub(crate) fn format_acl_log_client_info(auth_user: &str, cmd_for_info: &str) -> String {
    let cid = requesting_client_id();
    format!(
        "id={} addr=127.0.0.1:0 laddr=127.0.0.1:6379 fd=0 name= age=0 idle=0 flags=N db={} sub=0 psub=0 ssub=0 multi=-1 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user={}",
        cid,
        CURRENT_DB.get(),
        cmd_for_info.to_ascii_lowercase(),
        auth_user
    )
}

pub fn record_acl_denial(
    port: u16,
    reason: crate::acl::AclDeniedReason,
    context: &str,
    object: &str,
    username: &str,
    cmd_for_info: &str,
) {
    use crate::acl::AclDeniedReason;
    use crate::server_stats::{Stat, add};
    match reason {
        AclDeniedReason::Auth => add(Stat::AclAccessDeniedAuth, 1),
        AclDeniedReason::Command => add(Stat::AclAccessDeniedCmd, 1),
        AclDeniedReason::Key => add(Stat::AclAccessDeniedKey, 1),
        AclDeniedReason::Channel => add(Stat::AclAccessDeniedChannel, 1),
    }
    let client_info = format_acl_log_client_info(username, cmd_for_info);
    let acl = crate::acl::get_acl_for_port(port);
    acl.write()
        .add_log_entry(reason, context, object, username, client_info);
}

/// The ACL check every command goes through (Redis `ACLCheckAllPerm`):
/// command, key and channel permissions of `auth_user`. Returns the NOPERM
/// reply if denied. Free when no custom ACL exists and the user is default.
pub fn acl_denied(port: u16, auth_user: &str, cmd: &Command) -> Option<Vec<u8>> {
    acl_denied_in_context(port, auth_user, cmd, None)
}

pub fn acl_denied_in_context(
    port: u16,
    auth_user: &str,
    cmd: &Command,
    explicit_ctx: Option<(&str, &str)>,
) -> Option<Vec<u8>> {
    if !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed) && auth_user == "default" {
        return None;
    }
    let acl_name = acl_cmd_name(cmd);
    let is_exec = explicit_ctx.is_none() && in_tx(requesting_client_id());
    let (ctx, info_cmd) = explicit_ctx.unwrap_or(if is_exec {
        ("multi", "exec")
    } else {
        ("toplevel", acl_name)
    });
    let denial = {
        let acl = crate::acl::get_acl_for_port(port);
        let guard = acl.read();
        let user = guard.users.get(auth_user)?;
        let first_arg = acl_first_arg(cmd);
        if !user.can_execute_command_with_first_arg(acl_name, first_arg.as_deref()) {
            let lower = acl_name.to_lowercase();
            let reply = if is_exec {
                b"-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to execute the command or subcommand\r\n".to_vec()
            } else {
                format!(
                    "-NOPERM this user has no permissions to run the '{}' command\r\n",
                    err_arg(&lower)
                )
                .into_bytes()
            };
            Some((crate::acl::AclDeniedReason::Command, lower, reply))
        } else {
            let need = acl_key_perm(cmd);
            let mut denied_key: Option<String> = None;
            for key in cmd_keys(cmd) {
                if !user.can_access_key(key, need) {
                    denied_key = Some(String::from_utf8_lossy(key).into_owned());
                    break;
                }
            }
            if let Some(k) = denied_key {
                let reply = if is_exec {
                    b"-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to touch the specified keys\r\n".to_vec()
                } else {
                    b"-NOPERM this user has no permissions to access one of the keys used as arguments\r\n".to_vec()
                };
                Some((crate::acl::AclDeniedReason::Key, k, reply))
            } else {
                acl_first_denied_channel(user, cmd).map(|ch| {
                    let reply = if is_exec {
                        b"-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to access one of the channels used as arguments\r\n".to_vec()
                    } else {
                        NOPERM_CHANNEL.to_vec()
                    };
                    (
                        crate::acl::AclDeniedReason::Channel,
                        String::from_utf8_lossy(ch).into_owned(),
                        reply,
                    )
                })
            }
        }
    };
    if let Some((reason, obj, reply)) = denial {
        record_acl_denial(port, reason, ctx, &obj, auth_user, info_cmd);
        Some(reply)
    } else {
        None
    }
}

/// First Pub/Sub channel (or PSUBSCRIBE pattern) in `cmd` that `user` may not
/// access, or `None` if all are permitted.
pub fn acl_first_denied_channel<'a>(
    user: &crate::acl::AclUser,
    cmd: &'a Command,
) -> Option<&'a [u8]> {
    if user.all_channels {
        return None;
    }
    let (channels, is_pattern): (&[Bytes], bool) = match cmd {
        Command::Subscribe(c) | Command::Ssubscribe(c) => (c, false),
        Command::Psubscribe(p) => (p, true),
        Command::Publish { channel, .. } | Command::Spublish { channel, .. } => {
            (std::slice::from_ref(channel), false)
        }
        _ => return None,
    };
    channels
        .iter()
        .find(|c| !user.can_access_channel(c, is_pattern))
        .map(|c| c.as_ref())
}

/// True if `cmd` names a Pub/Sub channel (or PSUBSCRIBE pattern) the user's
/// `&` permissions do not cover.
pub fn acl_channels_denied(user: &crate::acl::AclUser, cmd: &Command) -> bool {
    acl_first_denied_channel(user, cmd).is_some()
}

/// Disconnects another client of the server on `port` (ACL DELUSER, ACL
/// LOAD, a revoked subscription): marks it killed, shuts its socket down so
/// its task ends, and drops any blocked-command wait it has.
pub(crate) fn kill_registered_client(port: u16, cid: u64, entry: &GlobalClientEntry) {
    if entry
        .stats
        .killed
        .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
    }
    // SAFETY: shutdown(2) takes no pointers; the caller holds the
    // GLOBAL_CLIENTS lock, under which raw_fd is the client's open socket.
    unsafe {
        libc::shutdown(entry.raw_fd, libc::SHUT_RDWR);
    }
    crate::block::get_block_hub_for_port(port)
        .lock()
        .remove_waiters_for_client(cid);
}

/// The clients in `hub` (one shard's Pub/Sub registry) subscribed to a
/// channel, pattern or shard channel their user may no longer access, or
/// whose user is gone.
pub(crate) fn revoked_subscribers(port: u16, hub: &crate::pubsub::PubSubHub) -> Vec<u64> {
    let acl = crate::acl::get_acl_for_port(port);
    let acl = acl.read();
    let clients = GLOBAL_CLIENTS.read();
    let denied = |subs: &hashbrown::HashMap<u64, hashbrown::HashSet<Bytes>>,
                  cid: u64,
                  user: &crate::acl::AclUser,
                  is_pattern: bool| {
        subs.get(&cid)
            .is_some_and(|s| s.iter().any(|c| !user.can_access_channel(c, is_pattern)))
    };
    let mut ids: Vec<u64> = hub
        .client_channels
        .keys()
        .chain(hub.client_patterns.keys())
        .chain(hub.client_shard_channels.keys())
        .copied()
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids.retain(|&cid| {
        let Some(entry) = clients.get(&(port, cid)) else {
            return false;
        };
        match acl.users.get(&entry.auth_user) {
            None => true,
            Some(user) if user.all_channels => false,
            Some(user) => {
                denied(&hub.client_channels, cid, user, false)
                    || denied(&hub.client_shard_channels, cid, user, false)
                    || denied(&hub.client_patterns, cid, user, true)
            }
        }
    });
    ids
}

/// Redis ACLKillPubsubClientsIfNeeded, for one shard: after ACL SETUSER or
/// ACL LOAD, disconnects the clients in `hub` subscribed to anything their
/// user may no longer access, so a revoked user stops receiving messages.
/// Their subscriptions go at once, as Redis frees such a client before the
/// ACL command replies: left to each connection's own cleanup, a PUBLISH
/// right after the +OK still counted (and tried) the revoked subscribers.
/// Returns whether `self_id`, the client that ran the ACL command, is one of
/// them: it gets its reply first, then its caller closes it.
pub fn kill_revoked_subscribers(
    port: u16,
    hub: &mut crate::pubsub::PubSubHub,
    presence: Option<(usize, &crate::pubsub::ShardedPresenceTable)>,
    self_id: u64,
) -> bool {
    if hub.client_channels.is_empty()
        && hub.client_patterns.is_empty()
        && hub.client_shard_channels.is_empty()
    {
        return false;
    }
    let revoked = revoked_subscribers(port, hub);
    let mut kill_self = false;
    {
        let clients = GLOBAL_CLIENTS.read();
        for &cid in &revoked {
            if cid == self_id {
                kill_self = true;
            } else if let Some(entry) = clients.get(&(port, cid)) {
                kill_registered_client(port, cid, entry);
            }
        }
    }
    for cid in revoked {
        hub.remove_client_with_presence(cid, presence);
    }
    kill_self
}

/// Clients whose blocked command was refused when data arrived: their
/// command counts as a rejected call, not a call (`CmdStatGuard`).
pub(crate) static BLOCKED_REJECTED: std::sync::LazyLock<parking_lot::Mutex<Vec<(u16, u64)>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));
pub(crate) static ANY_BLOCKED_REJECTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Notes that client `cid`'s blocked command was refused (see
/// [`BLOCKED_REJECTED`]).
pub(crate) fn note_blocked_rejected(port: u16, cid: u64) {
    BLOCKED_REJECTED.lock().push((port, cid));
    ANY_BLOCKED_REJECTED.store(true, Ordering::Release);
}

/// Whether client `cid`'s blocked command was refused (the note stays).
pub(crate) fn blocked_rejected_pending(port: u16, cid: u64) -> bool {
    ANY_BLOCKED_REJECTED.load(Ordering::Acquire) && BLOCKED_REJECTED.lock().contains(&(port, cid))
}

/// Whether client `cid`'s blocked command was refused; clears the note.
pub(crate) fn take_blocked_rejected(port: u16, cid: u64) -> bool {
    if !ANY_BLOCKED_REJECTED.load(Ordering::Acquire) {
        return false;
    }
    let mut v = BLOCKED_REJECTED.lock();
    let Some(i) = v.iter().position(|&e| e == (port, cid)) else {
        return false;
    };
    v.swap_remove(i);
    if v.is_empty() {
        ANY_BLOCKED_REJECTED.store(false, Ordering::Release);
    }
    true
}

/// The ACL user client `cid` of the server on `port` is authenticated as,
/// for the block hub's checks: `None` when no ACL beyond the default
/// all-access user exists (nothing to check).
pub(crate) fn blocked_client_user(port: u16, cid: u64) -> Option<String> {
    if !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed) {
        return None;
    }
    GLOBAL_CLIENTS
        .read()
        .get(&(port, cid))
        .map(|e| e.auth_user.clone())
}

/// For the block hub, about to serve a client blocked on list or sorted
/// set `keys`: whether its user lost read/write access to one of them since
/// it blocked (an ACL SETUSER in between). Redis reprocesses the command
/// when data arrives, ACL check included; the client is refused with
/// NOPERM instead of being served. (Only keys are checked: the waiter
/// doesn't record which blocking command it runs.)
pub fn blocked_client_denied<'a>(
    port: u16,
    cid: u64,
    mut keys: impl Iterator<Item = &'a [u8]>,
) -> bool {
    let Some(user) = blocked_client_user(port, cid) else {
        return false;
    };
    let acl = crate::acl::get_acl_for_port(port);
    let acl = acl.read();
    let denied = match acl.users.get(&user) {
        None => true,
        Some(u) => keys.any(|k| !u.can_access_key(k, crate::acl::KEY_READ | crate::acl::KEY_WRITE)),
    };
    if denied {
        note_blocked_rejected(port, cid);
    }
    denied
}

/// [`blocked_client_denied`] for a blocked XREAD / XREADGROUP, whose full
/// command the waiter keeps: the NOPERM reply if its user may no longer
/// run it.
pub fn blocked_stream_client_denied(port: u16, cid: u64, cmd: &Command) -> Option<Vec<u8>> {
    let user = blocked_client_user(port, cid)?;
    let err = acl_denied_in_context(port, &user, cmd, Some(("toplevel", acl_cmd_name(cmd))))?;
    note_blocked_rejected(port, cid);
    Some(err)
}

/// The reply of a blocked command its user lost key access for.
pub const BLOCKED_NOPERM_REPLY: &[u8] = b"-NOPERM No permissions to access a key\r\n";

/// The reply to a client unblocked because its key's `slot` moved to
/// another node (`ClientUnblockType::Moved`): -MOVED to the slot's owner
/// as this node knows it, as Redis answers when it reprocesses the
/// command, or -CLUSTERDOWN if no node serves it.
pub(crate) fn blocked_moved_reply(router: &Router, slot: u16, out: &mut Vec<u8>) {
    let hub = crate::cluster::get_cluster_hub(router.base_port);
    // Unblocked because the cluster went down (see
    // `ClusterHub::unblock_all_for_cluster_down`), as Redis answers then.
    if hub.is_down() {
        out.extend_from_slice(b"-CLUSTERDOWN The cluster is down\r\n");
        return;
    }
    let nodes = hub.nodes.read();
    match nodes.values().find(|n| {
        n.is_master()
            && n.fail != crate::cluster::FailState::Fail
            && n.slots.iter().any(|&(s, e)| slot >= s && slot <= e)
    }) {
        Some(peer) => out.extend_from_slice(
            format!(
                "-MOVED {} {}:{}\r\n",
                slot,
                hub.endpoint(&peer.ip, &peer.hostname),
                peer.port_for_slot(slot)
            )
            .as_bytes(),
        ),
        None => out.extend_from_slice(b"-CLUSTERDOWN Hash slot not served\r\n"),
    }
}
