//! One-command diagnostics (`rudis doctor`) and redacted support bundle
//! exporter (`rudis support-bundle`) for local development and production triage.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Entry point for `rudis doctor [--addr host:port] [--no-connect]`.
pub fn run_doctor(args: &[String]) -> i32 {
    let mut addr = "127.0.0.1:6379".to_string();
    let mut no_connect = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" | "-a" => {
                if let Some(v) = args.get(i + 1) {
                    addr = v.clone();
                    i += 2;
                    continue;
                }
            }
            "--no-connect" => {
                no_connect = true;
            }
            "-h" | "--help" => {
                println!(
                    "Usage: rudis doctor [--addr HOST:PORT] [--no-connect]\n\n\
                     Checks host kernel/io_uring/ulimit readiness and (optionally)\n\
                     inspects a live Rudis instance."
                );
                return 0;
            }
            _ => {}
        }
        i += 1;
    }

    println!("============================================================");
    println!("  Rudis Doctor ({})", crate::version::long_version());
    println!("============================================================");

    let mut warnings = 0usize;

    // 1. OS & CPU Topology
    let logical = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    println!(
        "[OK]   Platform: {} / {} ({} logical CPUs)",
        std::env::consts::OS,
        std::env::consts::ARCH,
        logical
    );

    // 2. io_uring / I/O backend check
    let driver = crate::connection::io_driver_name();
    if driver == "io_uring" {
        println!("[OK]   I/O backend: Linux io_uring (Monoio)");
    } else {
        warnings += 1;
        println!(
            "[WARN] I/O backend: {} (reason: {})",
            driver,
            crate::connection::io_uring_unavailable_reason()
        );
        println!(
            "       Hint: in Docker, pass `--security-opt seccomp=./deploy/seccomp/rudis-io-uring.json`"
        );
    }

    // 3. Host kernel & limits (Linux)
    #[cfg(target_os = "linux")]
    {
        if let Some(nofile) = read_rlimit_nofile() {
            if nofile >= 10_000 {
                println!("[OK]   ulimit -n (RLIMIT_NOFILE): {}", nofile);
            } else {
                warnings += 1;
                println!(
                    "[WARN] ulimit -n (RLIMIT_NOFILE) is {} (recommended >= 65536)",
                    nofile
                );
            }
        }
        if let Ok(overcommit) = std::fs::read_to_string("/proc/sys/vm/overcommit_memory") {
            let v = overcommit.trim();
            if v == "1" {
                println!("[OK]   vm.overcommit_memory = 1");
            } else {
                warnings += 1;
                println!(
                    "[WARN] vm.overcommit_memory = {} (recommended: 1 for background snapshots)",
                    v
                );
            }
        }
        if let Ok(thp) = std::fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled") {
            let t = thp.trim();
            if t.contains("[always]") {
                warnings += 1;
                println!(
                    "[WARN] Transparent Huge Pages enabled ({}); recommended: madvise or never",
                    t
                );
            } else {
                println!("[OK]   Transparent Huge Pages: {}", t);
            }
        }
    }

    // 4. Live server probe
    if !no_connect {
        println!("------------------------------------------------------------");
        match probe_live_server(&addr) {
            Ok(report) => {
                println!("[OK]   Live server reachable at {}", addr);
                for line in report {
                    println!("       {}", line);
                }
            }
            Err(e) => {
                println!("[INFO] No live server probed at {} ({})", addr, e);
            }
        }
    }

    println!("============================================================");
    if warnings == 0 {
        println!("Summary: all checks passed!");
    } else {
        println!("Summary: {} warning(s) found.", warnings);
    }
    0
}

/// Entry point for `rudis support-bundle [--addr host:port] [-o output.txt]`.
pub fn run_support_bundle(args: &[String]) -> i32 {
    let mut addr = "127.0.0.1:6379".to_string();
    let mut out_path = "rudis-support-bundle.txt".to_string();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" | "-a" => {
                if let Some(v) = args.get(i + 1) {
                    addr = v.clone();
                    i += 2;
                    continue;
                }
            }
            "-o" | "--output" => {
                if let Some(v) = args.get(i + 1) {
                    out_path = v.clone();
                    i += 2;
                    continue;
                }
            }
            "-h" | "--help" => {
                println!(
                    "Usage: rudis support-bundle [--addr HOST:PORT] [-o FILE]\n\n\
                     Collects redacted diagnostics (host info, INFO ALL, SLOWLOG, LATENCY,\n\
                     CONFIG GET *) into a single file for troubleshooting."
                );
                return 0;
            }
            _ => {}
        }
        i += 1;
    }

    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut bundle = String::new();
    bundle.push_str(&format!(
        "# Rudis Support Bundle\n# Generated: unix={}\n# Version: {}\n# Target: {}\n\n",
        ts,
        crate::version::long_version(),
        addr
    ));
    bundle.push_str(&format!(
        "## Host\nos={}\narch={}\nio_driver={}\n\n",
        std::env::consts::OS,
        std::env::consts::ARCH,
        crate::connection::io_driver_name()
    ));

    let commands: &[(&str, &[&str])] = &[
        ("INFO ALL", &["INFO", "ALL"]),
        ("SLOWLOG GET 20", &["SLOWLOG", "GET", "20"]),
        ("LATENCY LATEST", &["LATENCY", "LATEST"]),
        ("CONFIG GET *", &["CONFIG", "GET", "*"]),
    ];

    for (title, cmd) in commands {
        bundle.push_str(&format!("## {}\n", title));
        match send_resp_command(&addr, cmd) {
            Ok(resp) => {
                let text = if *title == "CONFIG GET *" {
                    redact_config_output(&resp)
                } else {
                    resp
                };
                bundle.push_str(&text);
                bundle.push('\n');
            }
            Err(e) => {
                bundle.push_str(&format!("<unavailable: {}>\n\n", e));
            }
        }
    }

    match std::fs::write(&out_path, &bundle) {
        Ok(()) => {
            println!(
                "Support bundle written to {} ({} bytes, secrets redacted).",
                out_path,
                bundle.len()
            );
            0
        }
        Err(e) => {
            eprintln!("Failed to write support bundle {}: {}", out_path, e);
            1
        }
    }
}

#[cfg(target_os = "linux")]
fn read_rlimit_nofile() -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes into our valid stack `rlimit` struct.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) };
    if rc == 0 { Some(lim.rlim_cur) } else { None }
}

fn probe_live_server(addr: &str) -> Result<Vec<String>, String> {
    let ping = send_resp_command(addr, &["PING"])?;
    if !ping.contains("PONG") {
        return Err(format!("unexpected PING reply: {}", ping.trim()));
    }
    let info = send_resp_command(addr, &["INFO"])?;
    let mut lines = Vec::new();
    for key in [
        "redis_version",
        "uptime_in_seconds",
        "connected_clients",
        "used_memory_human",
        "mem_fragmentation_ratio",
        "instantaneous_ops_per_sec",
        "role",
        "connected_slaves",
    ] {
        if let Some(val) = extract_info_field(&info, key) {
            lines.push(format!("{}: {}", key, val));
        }
    }
    if let Ok(slow) = send_resp_command(addr, &["SLOWLOG", "LEN"]) {
        let n = slow.trim().trim_start_matches(':');
        lines.push(format!("slowlog_len: {}", n));
    }
    Ok(lines)
}

fn extract_info_field<'a>(info: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{}:", key);
    info.lines().find_map(|l| l.trim().strip_prefix(&prefix))
}

fn send_resp_command(addr: &str, args: &[&str]) -> Result<String, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {}: {}", addr, e))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut req = format!("*{}\r\n", args.len());
    for a in args {
        req.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
    }
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write: {}", e))?;

    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if n < tmp.len() {
                    break;
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(e) => return Err(format!("read: {}", e)),
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Redacts sensitive configuration values from `CONFIG GET *` output.
pub fn redact_config_output(raw: &str) -> String {
    let sensitive = [
        "requirepass",
        "masterauth",
        "tls-key-file-pass",
        "s3-snapshot-uri",
    ];
    let lines: Vec<&str> = raw.lines().collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut redact_next_value = false;
    for line in lines {
        if redact_next_value {
            if line.starts_with("$-1") {
                out.push(line.to_string());
                redact_next_value = false;
                continue;
            }
            if line.starts_with('$') {
                out.push("$10".to_string());
                continue;
            }
            out.push("<REDACTED>".to_string());
            redact_next_value = false;
            continue;
        }
        let lower = line.trim().to_ascii_lowercase();
        if sensitive.iter().any(|s| lower == *s) {
            redact_next_value = true;
        }
        out.push(line.to_string());
    }
    out.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_config_output() {
        let sample = "*4\r\n$11\r\nrequirepass\r\n$9\r\nsupersec1\r\n$4\r\nport\r\n$4\r\n6379\r\n";
        let redacted = redact_config_output(sample);
        assert!(!redacted.contains("supersec1"));
        assert!(redacted.contains("<REDACTED>"));
        assert!(redacted.contains("6379"));
    }

    #[test]
    fn test_extract_info_field() {
        let info = "# Server\r\nredis_version:8.0.0\r\nrole:master\r\n";
        assert_eq!(extract_info_field(info, "redis_version"), Some("8.0.0"));
        assert_eq!(extract_info_field(info, "role"), Some("master"));
        assert_eq!(extract_info_field(info, "missing"), None);
    }
}
