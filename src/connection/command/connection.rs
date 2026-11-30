//! `execute_command_inner` for this command group.

use super::*;

pub(super) async fn exec_auth(
    cmd: Command,
    router: &Router,
    client_id: u64,
    out: &mut Vec<u8>,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> bool {
    let Command::Auth { username, password } = cmd else {
        unreachable!()
    };
    let uname = username.as_deref().unwrap_or("default");
    let pass = password.as_str();
    let acl = crate::acl::get_acl_for_port(router.port);
    // As Redis does, the one-argument form is an error while the
    // default user has no password (it used to reply +OK, hiding a
    // client configured with a password the server doesn't have).
    if username.is_none() && acl.read().users.get("default").is_some_and(|u| u.nopass) {
        out.extend_from_slice(
            b"-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n",
        );
        return false;
    }
    let res = acl.read().check_auth(Some(uname), pass);
    if let Ok(authed_user) = res {
        *authenticated = true;
        *auth_user = authed_user.clone();
        update_global_client_auth(router.port, client_id, &authed_user);
        out.extend_from_slice(b"+OK\r\n");
    } else {
        let ctx = if in_tx(requesting_client_id()) {
            "multi"
        } else {
            "toplevel"
        };
        record_acl_denial(
            router.port,
            crate::acl::AclDeniedReason::Auth,
            ctx,
            "AUTH",
            uname,
            "auth",
        );
        out.extend_from_slice(
            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n",
        );
    }
    false
}

pub(super) async fn exec_hello(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> bool {
    let Command::Hello {
        proto,
        ref auth,
        ref setname,
    } = cmd
    else {
        unreachable!()
    };
    if let Some(p) = proto
        && p != 2
        && p != 3
    {
        out.extend_from_slice(b"-NOPROTO unsupported protocol version\r\n");
        return false;
    }

    let acl = crate::acl::get_acl_for_port(router.port);
    let default_requires_auth = acl.read().is_auth_required_for_default();

    if let Some((uname, pass)) = auth {
        if let Ok(user) = acl.read().check_auth(Some(uname), pass) {
            *authenticated = true;
            *auth_user = user.clone();
            update_global_client_auth(router.port, client_id, &user);
        } else {
            record_acl_denial(
                router.port,
                crate::acl::AclDeniedReason::Auth,
                "toplevel",
                "AUTH",
                uname,
                "hello",
            );
            out.extend_from_slice(
                b"-WRONGPASS invalid username-password pair or user is disabled.\r\n",
            );
            return false;
        }
    } else if !*authenticated && default_requires_auth {
        out.extend_from_slice(
            b"-NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and set the protocol.\r\n",
        );
        return false;
    }

    if let Some(name) = setname {
        if name.bytes().any(|b| !(b'!'..=b'~').contains(&b)) {
            out.extend_from_slice(
                b"-ERR Client names cannot contain spaces, newlines or special characters.\r\n",
            );
            return false;
        }
        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
            c.name = Some(name.clone());
        }
    }

    let cur_resp3 = client_registry
        .borrow()
        .get(&client_id)
        .map(|c| c.is_resp3)
        .unwrap_or(false);
    let proto_ver = proto.unwrap_or(if cur_resp3 { 3 } else { 2 });
    if proto_ver == 3 {
        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
            c.is_resp3 = true;
        }
        CURRENT_CLIENT_RESP3.set(true);
        update_global_client_resp3(router.port, client_id, true);
        out.extend_from_slice(b"%7\r\n");
    } else {
        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
            c.is_resp3 = false;
        }
        CURRENT_CLIENT_RESP3.set(false);
        update_global_client_resp3(router.port, client_id, false);
        out.extend_from_slice(b"*14\r\n");
    }
    out.extend_from_slice(b"$6\r\nserver\r\n$6\r\nvalkey\r\n");
    out.extend_from_slice(b"$7\r\nversion\r\n$5\r\n7.2.0\r\n");
    out.extend_from_slice(format!("$5\r\nproto\r\n:{}\r\n", proto_ver).as_bytes());
    out.extend_from_slice(format!("$2\r\nid\r\n:{}\r\n", client_id).as_bytes());

    let is_cluster = router.cluster_enabled
        || crate::cluster::get_cluster_hub(router.base_port)
            .cluster_enabled
            .load(atomic::Ordering::Relaxed);
    if is_cluster {
        out.extend_from_slice(b"$4\r\nmode\r\n$7\r\ncluster\r\n");
    } else {
        out.extend_from_slice(b"$4\r\nmode\r\n$10\r\nstandalone\r\n");
    }

    let is_replica = crate::replication::HAS_SLAVE_INSTANCE.load(atomic::Ordering::Relaxed)
        && crate::replication::cached_hub(router.base_port).is_slave();
    if is_replica {
        out.extend_from_slice(b"$4\r\nrole\r\n$7\r\nreplica\r\n");
    } else {
        out.extend_from_slice(b"$4\r\nrole\r\n$6\r\nmaster\r\n");
    }

    out.extend_from_slice(b"$7\r\nmodules\r\n*0\r\n");
    false
}

pub(super) async fn exec_reset(
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
    asking: &mut bool,
    authenticated: &mut bool,
    auth_user: &mut String,
) -> bool {
    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
        c.himport_fieldsets.clear();
        c.name = None;
        c.is_resp3 = client_default_resp3();
        c.db = 0;
        c.is_monitor = false;
        c.reply_mode = crate::resp::ClientReplyMode::On;
    }
    CURRENT_CLIENT_RESP3.set(client_default_resp3());
    CURRENT_DB.set(0);
    router.local_db.borrow_mut().select_db(0);
    update_global_client_resp3(router.port, client_id, client_default_resp3());
    update_global_client_auth(router.port, client_id, "default");
    unregister_client_tracking(router.port, client_id);
    unregister_monitor_client(router.port, client_id);
    *asking = false;
    reset_client_pubsub(router, client_id);

    let acl = crate::acl::get_acl_for_port(router.port);
    let default_requires_auth = acl.read().is_auth_required_for_default();
    *authenticated = !default_requires_auth;
    *auth_user = "default".to_string();
    CLIENT_NO_TOUCH.set(false);
    out.extend_from_slice(b"+RESET\r\n");
    false
}

pub(super) async fn exec_select(
    cmd: Command,
    router: &Router,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out: &mut Vec<u8>,
) -> bool {
    let Command::Select(idx) = cmd else {
        unreachable!()
    };
    let is_cluster = router.cluster_enabled
        || crate::cluster::get_cluster_hub(router.base_port)
            .cluster_enabled
            .load(atomic::Ordering::Relaxed);
    if is_cluster && idx != 0 {
        out.extend_from_slice(b"-ERR SELECT is not allowed in cluster mode\r\n");
    } else if idx as usize >= crate::config::databases_count() {
        out.extend_from_slice(errors::DB_INDEX_OUT_OF_RANGE_REPLY);
    } else {
        let db_idx = idx as usize;
        CURRENT_DB.set(db_idx);
        router.local_db.borrow_mut().select_db(db_idx);
        if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
            c.db = db_idx;
        }
        out.extend_from_slice(b"+OK\r\n");
    }
    false
}
