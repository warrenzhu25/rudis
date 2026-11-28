//! Error texts shared by many commands.
//!
//! The `&str` forms are the bare message (callers add `-ERR `/RESP framing
//! where needed); the `*_REPLY` forms are complete RESP error replies. Texts
//! must match Redis byte for byte: clients and the TCL suite compare them.

macro_rules! define_errors {
    ($($name:ident, $reply:ident = $prefix:literal $msg:literal;)*) => {
        $(
            pub const $name: &str = $msg;
            pub const $reply: &[u8] = concat!("-", $prefix, $msg, "\r\n").as_bytes();
        )*
    };
}

define_errors! {
    NOT_INTEGER, NOT_INTEGER_REPLY = "ERR " "value is not an integer or out of range";
    NOT_FLOAT, NOT_FLOAT_REPLY = "ERR " "value is not a valid float";
    SYNTAX, SYNTAX_REPLY = "ERR " "syntax error";
    WRONGTYPE, WRONGTYPE_REPLY = ""
        "WRONGTYPE Operation against a key holding the wrong kind of value";
    DB_INDEX_OUT_OF_RANGE, DB_INDEX_OUT_OF_RANGE_REPLY = "ERR " "DB index is out of range";
    SHARD_ROUTING, SHARD_ROUTING_REPLY = "ERR " "internal shard routing error";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_are_framed() {
        assert_eq!(
            WRONGTYPE_REPLY,
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
        assert_eq!(SYNTAX_REPLY, b"-ERR syntax error\r\n");
        assert_eq!(
            SHARD_ROUTING_REPLY,
            b"-ERR internal shard routing error\r\n"
        );
    }
}
