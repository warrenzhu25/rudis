//! RESP reply writers.

use super::*;

pub const RESP_ERR_CROSSSLOT: &[u8] = b"-CROSSSLOT Keys in request don't hash to the same slot\r\n";
pub const RESP_ERR_UNBLOCKED: &[u8] = b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n";
pub const RESP_ERR_OOM: &[u8] = b"-OOM command not allowed when used memory > 'maxmemory'.\r\n";

#[inline]
pub fn write_resp_null(out: &mut Vec<u8>) {
    if CURRENT_CLIENT_RESP3.get() {
        out.extend_from_slice(b"_\r\n");
    } else {
        out.extend_from_slice(b"$-1\r\n");
    }
}

/// Appends `<tag><decimal n>\r\n` without heap allocation.
#[inline]
fn write_resp_tagged_len(out: &mut Vec<u8>, tag: u8, mut n: usize) {
    let mut digits = [0u8; 20];
    let mut i = digits.len();
    loop {
        i -= 1;
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push(tag);
    out.extend_from_slice(&digits[i..]);
    out.extend_from_slice(b"\r\n");
}

/// A map header of `pairs` entries: RESP3 `%`, or RESP2's flat array of
/// twice as many elements.
#[inline]
pub fn write_resp_map_len(out: &mut Vec<u8>, pairs: usize) {
    if CURRENT_CLIENT_RESP3.get() {
        write_resp_tagged_len(out, b'%', pairs);
    } else {
        write_resp_array_header(out, pairs * 2);
    }
}

/// FUNCTION STATS `running_script`: null, or the running function's
/// `name`, `command` and `duration_ms`.
#[inline(never)]
pub(crate) fn write_function_stats_running(out: &mut Vec<u8>, port: u16) {
    let Some((name, argv, ms)) = crate::scripting::running_function(port) else {
        write_resp_null(out);
        return;
    };
    write_resp_map_len(out, 3);
    write_resp_bulk(out, b"name");
    write_resp_bulk(out, name.as_bytes());
    write_resp_bulk(out, b"command");
    write_resp_array_header(out, argv.len());
    for a in &argv {
        write_resp_bulk(out, a);
    }
    write_resp_bulk(out, b"duration_ms");
    write_resp_integer(out, ms.min(i64::MAX as u128) as i64);
}

/// A double already formatted as `text`: RESP3 `,`, or a RESP2 bulk
/// string (GEO coordinates, which Redis prints with their own precision).
#[inline]
pub fn write_resp_double_text(out: &mut Vec<u8>, text: &str) {
    if CURRENT_CLIENT_RESP3.get() {
        out.push(b',');
        out.extend_from_slice(text.as_bytes());
        out.extend_from_slice(b"\r\n");
    } else {
        write_resp_bulk(out, text.as_bytes());
    }
}

/// A simple-string reply line (`+text`), as Redis sends HELP lines.
#[inline]
pub fn write_resp_status(out: &mut Vec<u8>, text: &str) {
    out.push(b'+');
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// A set header of `len` members: RESP3 `~`, or a RESP2 array.
#[inline]
pub fn write_resp_set_len(out: &mut Vec<u8>, len: usize) {
    let tag = if CURRENT_CLIENT_RESP3.get() {
        b'~'
    } else {
        b'*'
    };
    write_resp_tagged_len(out, tag, len);
}

#[inline]
pub fn write_resp_null_array(out: &mut Vec<u8>) {
    if CURRENT_CLIENT_RESP3.get() {
        out.extend_from_slice(b"_\r\n");
    } else {
        out.extend_from_slice(b"*-1\r\n");
    }
}

/// Digits of `val` when it is a whole number below 10^15 in magnitude, the
/// common case for scores, exactly as `%.17g` prints it: no `snprintf`.
#[inline]
pub(crate) fn integral_score_digits(val: f64, buf: &mut [u8; 20]) -> Option<usize> {
    if val.fract() != 0.0 || val.abs() >= 1e15 || val == 0.0 {
        return None;
    }
    let neg = val < 0.0;
    let mut n = val.abs() as u64;
    let mut i = buf.len();
    while n > 0 {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    Some(i)
}

#[inline]
pub fn format_score(val: f64) -> String {
    let mut digits = [0u8; 20];
    if let Some(start) = integral_score_digits(val, &mut digits) {
        // ASCII digits and '-' only.
        return String::from_utf8_lossy(&digits[start..]).into_owned();
    }
    if val.is_nan() {
        "nan".to_string()
    } else if val.is_infinite() {
        if val.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        }
    } else if val == 0.0 {
        "0".to_string()
    } else {
        let mut buf = [0u8; 64];
        // SAFETY: `buf` is a 64-byte local array and snprintf writes at most
        // `buf.len()` bytes including the NUL; the format is a NUL-terminated C
        // literal whose single `%.17g` is matched by one f64 vararg.
        let len = unsafe {
            libc::snprintf(
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                c"%.17g".as_ptr(),
                val,
            )
        };
        if len > 0 && (len as usize) < buf.len() {
            String::from_utf8_lossy(&buf[..len as usize]).into_owned()
        } else {
            val.to_string()
        }
    }
}

#[inline]
pub fn write_resp_score(out: &mut Vec<u8>, val: f64) {
    if CURRENT_CLIENT_RESP3.get() {
        if val.is_infinite() {
            if val.is_sign_positive() {
                out.extend_from_slice(b",inf\r\n");
            } else {
                out.extend_from_slice(b",-inf\r\n");
            }
        } else if val.is_nan() {
            out.extend_from_slice(b",nan\r\n");
        } else {
            let mut digits = [0u8; 20];
            out.push(b',');
            if let Some(start) = integral_score_digits(val, &mut digits) {
                out.extend_from_slice(&digits[start..]);
            } else {
                let s = format_score(val);
                out.extend_from_slice(s.as_bytes());
            }
            out.extend_from_slice(b"\r\n");
        }
    } else {
        let mut digits = [0u8; 20];
        if let Some(start) = integral_score_digits(val, &mut digits) {
            write_resp_bulk(out, &digits[start..]);
            return;
        }
        let s = format_score(val);
        write_resp_bulk(out, s.as_bytes());
    }
}

#[inline]
pub fn format_zmpop_response(out: &mut Vec<u8>, key: &Bytes, items: &[(Bytes, f64)]) {
    out.extend_from_slice(b"*2\r\n");
    write_resp_bulk(out, key);
    write_resp_array_header(out, items.len());
    for (m, s) in items {
        out.extend_from_slice(b"*2\r\n");
        write_resp_bulk(out, m);
        write_resp_score(out, *s);
    }
}

#[inline]
pub fn format_bzpop_response(out: &mut Vec<u8>, key: &Bytes, m: &Bytes, s: f64) {
    out.extend_from_slice(b"*3\r\n");
    write_resp_bulk(out, key);
    write_resp_bulk(out, m);
    write_resp_score(out, s);
}

#[inline(always)]
pub fn write_resp_integer(out: &mut Vec<u8>, val: i64) {
    match val {
        0 => out.extend_from_slice(b":0\r\n"),
        1 => out.extend_from_slice(b":1\r\n"),
        2 => out.extend_from_slice(b":2\r\n"),
        3 => out.extend_from_slice(b":3\r\n"),
        4 => out.extend_from_slice(b":4\r\n"),
        5 => out.extend_from_slice(b":5\r\n"),
        -1 => out.extend_from_slice(b":-1\r\n"),
        _ => {
            let mut buf = [0u8; 24];
            let mut i = buf.len();
            let neg = val < 0;
            let mut uval = if neg {
                if val == i64::MIN {
                    out.extend_from_slice(b":-9223372036854775808\r\n");
                    return;
                }
                (-val) as u64
            } else {
                val as u64
            };
            while uval > 0 {
                i -= 1;
                buf[i] = b'0' + (uval % 10) as u8;
                uval /= 10;
            }
            if neg {
                i -= 1;
                buf[i] = b'-';
            }
            out.push(b':');
            out.extend_from_slice(&buf[i..]);
            out.extend_from_slice(b"\r\n");
        }
    }
}

#[inline(always)]
pub fn write_resp_bulk(out: &mut Vec<u8>, val: &[u8]) {
    let v_len = val.len();
    out.reserve(v_len + 16);
    out.push(b'$');
    match v_len {
        0 => out.extend_from_slice(b"0\r\n"),
        1..=9 => {
            out.push(b'0' + v_len as u8);
            out.extend_from_slice(b"\r\n");
        }
        10..=99 => {
            let p = v_len * 2;
            out.push(crate::shard::DIGIT_PAIRS[p]);
            out.push(crate::shard::DIGIT_PAIRS[p + 1]);
            out.extend_from_slice(b"\r\n");
        }
        100..=999 => {
            let h = (v_len / 100) as u8;
            let p = (v_len % 100) * 2;
            out.push(b'0' + h);
            out.push(crate::shard::DIGIT_PAIRS[p]);
            out.push(crate::shard::DIGIT_PAIRS[p + 1]);
            out.extend_from_slice(b"\r\n");
        }
        1000..=9999 => {
            let p1 = (v_len / 100) * 2;
            let p2 = (v_len % 100) * 2;
            out.push(crate::shard::DIGIT_PAIRS[p1]);
            out.push(crate::shard::DIGIT_PAIRS[p1 + 1]);
            out.push(crate::shard::DIGIT_PAIRS[p2]);
            out.push(crate::shard::DIGIT_PAIRS[p2 + 1]);
            out.extend_from_slice(b"\r\n");
        }
        _ => {
            let mut buf = [0u8; 20];
            let mut i = buf.len();
            let mut uval = v_len;
            while uval > 0 {
                i -= 1;
                buf[i] = b'0' + (uval % 10) as u8;
                uval /= 10;
            }
            out.extend_from_slice(&buf[i..]);
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(val);
    out.extend_from_slice(b"\r\n");
}

#[inline(always)]
pub fn write_resp_bulk_bytesmut(out: &mut BytesMut, val: &[u8]) {
    let v_len = val.len();
    out.reserve(v_len + 16);
    out.extend_from_slice(b"$");
    match v_len {
        0 => out.extend_from_slice(b"0\r\n"),
        1..=9 => {
            out.extend_from_slice(&[b'0' + v_len as u8, b'\r', b'\n']);
        }
        10..=99 => {
            let p = v_len * 2;
            out.extend_from_slice(&[
                crate::shard::DIGIT_PAIRS[p],
                crate::shard::DIGIT_PAIRS[p + 1],
                b'\r',
                b'\n',
            ]);
        }
        100..=999 => {
            let h = (v_len / 100) as u8;
            let p = (v_len % 100) * 2;
            out.extend_from_slice(&[
                b'0' + h,
                crate::shard::DIGIT_PAIRS[p],
                crate::shard::DIGIT_PAIRS[p + 1],
                b'\r',
                b'\n',
            ]);
        }
        1000..=9999 => {
            let p1 = (v_len / 100) * 2;
            let p2 = (v_len % 100) * 2;
            out.extend_from_slice(&[
                crate::shard::DIGIT_PAIRS[p1],
                crate::shard::DIGIT_PAIRS[p1 + 1],
                crate::shard::DIGIT_PAIRS[p2],
                crate::shard::DIGIT_PAIRS[p2 + 1],
                b'\r',
                b'\n',
            ]);
        }
        _ => {
            let mut buf = [0u8; 20];
            let mut i = buf.len();
            let mut uval = v_len;
            while uval > 0 {
                i -= 1;
                buf[i] = b'0' + (uval % 10) as u8;
                uval /= 10;
            }
            out.extend_from_slice(&buf[i..]);
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(val);
    out.extend_from_slice(b"\r\n");
}

#[inline(always)]
pub fn write_resp_array_header(out: &mut Vec<u8>, len: usize) {
    out.push(b'*');
    match len {
        0 => out.extend_from_slice(b"0\r\n"),
        1..=9 => {
            out.push(b'0' + len as u8);
            out.extend_from_slice(b"\r\n");
        }
        10..=99 => {
            let p = len * 2;
            out.push(crate::shard::DIGIT_PAIRS[p]);
            out.push(crate::shard::DIGIT_PAIRS[p + 1]);
            out.extend_from_slice(b"\r\n");
        }
        100..=999 => {
            let h = (len / 100) as u8;
            let p = (len % 100) * 2;
            out.push(b'0' + h);
            out.push(crate::shard::DIGIT_PAIRS[p]);
            out.push(crate::shard::DIGIT_PAIRS[p + 1]);
            out.extend_from_slice(b"\r\n");
        }
        _ => {
            let mut buf = [0u8; 20];
            let mut i = buf.len();
            let mut uval = len;
            while uval > 0 {
                i -= 1;
                buf[i] = b'0' + (uval % 10) as u8;
                uval /= 10;
            }
            out.extend_from_slice(&buf[i..]);
            out.extend_from_slice(b"\r\n");
        }
    }
}

#[inline(always)]
pub fn write_resp_array_header_bytesmut(out: &mut BytesMut, len: usize) {
    match len {
        0 => out.extend_from_slice(b"*0\r\n"),
        1..=9 => {
            out.extend_from_slice(&[b'*', b'0' + len as u8, b'\r', b'\n']);
        }
        10..=99 => {
            let p = len * 2;
            out.extend_from_slice(&[
                b'*',
                crate::shard::DIGIT_PAIRS[p],
                crate::shard::DIGIT_PAIRS[p + 1],
                b'\r',
                b'\n',
            ]);
        }
        100..=999 => {
            let h = (len / 100) as u8;
            let p = (len % 100) * 2;
            out.extend_from_slice(&[
                b'*',
                b'0' + h,
                crate::shard::DIGIT_PAIRS[p],
                crate::shard::DIGIT_PAIRS[p + 1],
                b'\r',
                b'\n',
            ]);
        }
        _ => {
            out.extend_from_slice(b"*");
            let mut buf = [0u8; 20];
            let mut i = buf.len();
            let mut uval = len;
            while uval > 0 {
                i -= 1;
                buf[i] = b'0' + (uval % 10) as u8;
                uval /= 10;
            }
            out.extend_from_slice(&buf[i..]);
            out.extend_from_slice(b"\r\n");
        }
    }
}

/// A client-supplied string made safe to echo inside an error reply: CR and
/// LF become spaces, as Redis does (`addReplyErrorFormat`). Left in, they end
/// the error line early and the rest is read as further replies, so an
/// argument like `"x\r\n+OK"` could forge a reply to the client's next
/// command.
pub fn err_arg(s: &str) -> std::borrow::Cow<'_, str> {
    if s.contains(['\r', '\n']) {
        std::borrow::Cow::Owned(s.replace(['\r', '\n'], " "))
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

/// LCS builds an (m+1) x (n+1) table of u32. Like Redis, refuse inputs whose
/// table would exceed `proto-max-bulk-len` instead of trying to allocate it:
/// two 400 KB strings already need ~640 GB.
pub(crate) fn lcs_table_too_big(m: usize, n: usize) -> Option<&'static str> {
    if m >= u32::MAX as usize - 1 || n >= u32::MAX as usize - 1 {
        return Some("String too long for LCS");
    }
    let cells = (m as u128 + 1) * (n as u128 + 1);
    let bytes = cells * std::mem::size_of::<u32>() as u128;
    if bytes > crate::resp::get_proto_max_bulk_len() as u128 {
        return Some("Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len");
    }
    None
}

/// Error stats for a command the parser refused (wrong arity, unknown
/// command, bad syntax), as Redis's rejectCommand keeps them: the error in
/// `errorstat_*` and `total_error_replies`, and a rejected call of the
/// command when it is a known one with the wrong number of arguments.
/// These were not counted at all.
pub(crate) fn record_parse_error_stats(err: &str) {
    let line = err.lines().next().unwrap_or(err);
    let mut out = Vec::new();
    write_resp_err(&mut out, line);
    let prefix = std::str::from_utf8(&out[1..])
        .ok()
        .and_then(|l| l.split([' ', '\r']).next())
        .unwrap_or("ERR");
    record_error_stat(prefix, None);
    let msg = line.strip_prefix("ERR ").unwrap_or(line);
    if let Some(rest) = msg.strip_prefix("wrong number of arguments for '")
        && let Some(name) = rest.split('\'').next()
    {
        record_rejected_stat(name);
    }
}

#[inline]
pub fn write_resp_err(out: &mut Vec<u8>, err: impl AsRef<str>) {
    let err = err.as_ref();
    let err_single_line = err.lines().next().unwrap_or(err);
    if err_single_line.starts_with("WRONGTYPE")
        || err_single_line.starts_with("CROSSSLOT")
        || err_single_line.starts_with("MOVED")
        || err_single_line.starts_with("ASK")
        || err_single_line.starts_with("NOSCRIPT")
        || err_single_line.starts_with("EXECABORT")
        || err_single_line.starts_with("BUSYGROUP")
        || err_single_line.starts_with("NOGROUP")
        || err_single_line.starts_with("INVALIDOBJ")
        || err_single_line.starts_with("NOREPLICAS")
        || err_single_line.starts_with("OOM")
        || err_single_line.starts_with("READONLY")
        || err_single_line.starts_with("NOPERM")
        || err_single_line.starts_with("ERR")
    {
        out.extend_from_slice(b"-");
        out.extend_from_slice(err_single_line.as_bytes());
        out.extend_from_slice(b"\r\n");
    } else {
        out.extend_from_slice(b"-ERR ");
        out.extend_from_slice(err_single_line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}
