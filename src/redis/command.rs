//! RESP2 COMMAND metadata and routing keys for cluster clients.
use super::protocol::{extract_bytes, field_count};
use bytes::Bytes;
use redis_protocol::resp2::types::BytesFrame as Frame;

#[derive(Clone, Copy)]
enum Keys {
    Keyless,
    First,
    All,
    Field,
    Fields,
    FieldPairs,
}

use Keys::*;

struct Command {
    name: &'static str,
    arity: i64,
    flags: &'static [&'static str],
    keys: Keys,
}

const fn command(
    name: &'static str,
    arity: i64,
    flags: &'static [&'static str],
    keys: Keys,
) -> Command {
    Command {
        name,
        arity,
        flags,
        keys,
    }
}

// Arity includes the command name. Negative values specify a minimum.
const COMMANDS: &[Command] = &[
    command("get", 2, &["readonly"], First),
    command("set", -3, &["write"], First),
    command("del", -2, &["write"], All),
    command("exists", 2, &["readonly"], First),
    command("ttl", 2, &["readonly"], First),
    command("expire", 3, &["write"], First),
    command("hget", 3, &["readonly"], Field),
    command("hset", 4, &["write"], Field),
    command("hdel", 3, &["write"], Field),
    command("hexists", 3, &["readonly"], Field),
    command("hsetex", -6, &["write"], FieldPairs),
    command("hexpire", -6, &["write"], Fields),
    command("hexpireat", -6, &["write"], Fields),
    command("ping", -1, &["fast"], Keyless),
    command("info", -1, &[], Keyless),
    command("command", -1, &[], Keyless),
    command("cluster", -2, &[], Keyless),
    command("blobasaur.vacuum", -7, &["admin"], Keyless),
    command("hello", -1, &[], Keyless),
    command("client", -2, &[], Keyless),
    command("quit", 1, &["fast"], Keyless),
];

fn lookup(name: &[u8]) -> Option<&'static Command> {
    COMMANDS
        .iter()
        .find(|cmd| cmd.name.as_bytes().eq_ignore_ascii_case(name))
}

impl Command {
    fn routing_keys(&self, by_field: bool) -> Keys {
        match self.keys {
            Field | Fields | FieldPairs if !by_field => First,
            keys => keys,
        }
    }

    fn descriptor(&self, by_field: bool) -> Frame {
        let mut flags: Vec<_> = self
            .flags
            .iter()
            .map(|&flag| Frame::SimpleString(flag.into()))
            .collect();
        let (first, last, step) = match self.routing_keys(by_field) {
            Keyless => (0, 0, 0),
            First => (1, 1, 1),
            All => (1, -1, 1),
            Field => (2, 2, 1),
            Fields | FieldPairs => {
                flags.push(Frame::SimpleString("movablekeys".into()));
                (0, 0, 0)
            }
        };
        Frame::Array(vec![
            Frame::BulkString(self.name.into()),
            Frame::Integer(self.arity),
            Frame::Array(flags),
            Frame::Integer(first),
            Frame::Integer(last),
            Frame::Integer(step),
        ])
    }
}

pub(crate) fn get_keys(args: Vec<Frame>, by_field: bool) -> Frame {
    let Some(cmd) = args
        .first()
        .and_then(|arg| extract_bytes(arg).ok())
        .and_then(|name| lookup(&name))
    else {
        return Frame::Error("ERR Invalid command specified".into());
    };
    let argc = args.len() as i64;
    let invalid = || Frame::Error("ERR Invalid arguments specified for command".into());
    if argc < cmd.arity.abs() || (cmd.arity > 0 && argc != cmd.arity) {
        return invalid();
    }
    match cmd.routing_keys(by_field) {
        Keyless => Frame::Error("ERR The command has no key arguments".into()),
        First => Frame::Array(vec![args[1].clone()]),
        Field => Frame::Array(vec![args[2].clone()]),
        All => Frame::Array(args.into_iter().skip(1).collect()),
        FieldPairs => field_keys(&args[2..], 2).unwrap_or_else(invalid),
        Fields => field_keys(&args[3..], 1).unwrap_or_else(invalid),
    }
}

// GETKEYS only needs the layout. The owner validates expiry times, conflicting
// options and UTF-8 when it runs the command. redis-py treats an invalid
// GETKEYS response as a missing key and would hide the owner's error.
fn field_keys(mut args: &[Frame], step: usize) -> Option<Frame> {
    let mut fields = None;
    while let Some((option, rest)) = args.split_first() {
        let option = extract_bytes(option).ok()?;
        args = rest;
        match option.to_ascii_uppercase().as_slice() {
            b"FIELDS" if fields.is_none() => {
                let (count, rest) = args.split_first()?;
                let count = field_count(count, "invalid number of fields").ok()? as usize;
                let (items, tail) = rest.split_at_checked(count.checked_mul(step)?)?;
                fields = Some(items);
                args = tail;
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" if step == 2 => args = args.get(1..)?,
            b"FNX" | b"FXX" | b"KEEPTTL" if step == 2 => {}
            b"NX" | b"XX" | b"GT" | b"LT" if step == 1 => {}
            _ => return None,
        }
    }
    Some(Frame::Array(
        fields?.iter().step_by(step).cloned().collect(),
    ))
}

pub(crate) fn count() -> usize {
    COMMANDS.len()
}

pub(crate) fn info(names: &[Bytes], by_field: bool) -> Frame {
    if names.is_empty() {
        return Frame::Array(
            COMMANDS
                .iter()
                .map(|cmd| cmd.descriptor(by_field))
                .collect(),
        );
    }
    Frame::Array(
        names
            .iter()
            .map(|name| lookup(name).map_or(Frame::Null, |cmd| cmd.descriptor(by_field)))
            .collect(),
    )
}
