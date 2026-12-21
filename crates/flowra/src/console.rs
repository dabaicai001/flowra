use crate::config::valid_id;
use std::io::{self, BufRead, Read};
use std::sync::mpsc::SyncSender;

const MAX_LINE_BYTES: u64 = 256;

#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    Submit(String, u8, String),
    Cancel(String),
    Status(String),
    Health,
    Stop(&'static str),
    Invalid(&'static str),
    ReadError,
}

fn parse(line: &[u8]) -> Command {
    let Ok(line) = std::str::from_utf8(line) else {
        return Command::Invalid("invalid_utf8");
    };
    let parts: Vec<_> = line.split_ascii_whitespace().collect();
    match parts.as_slice() {
        ["submit" | "status" | "cancel", id, ..] if !valid_id(id) => {
            Command::Invalid("invalid_job_id")
        }
        ["submit", id, rest @ ..] if rest.len() <= 2 => {
            let Ok(units) = rest.first().unwrap_or(&"1").parse::<u8>() else {
                return Command::Invalid("invalid_units");
            };
            if !(1..=crate::dispatch::MAX_UNITS).contains(&units) {
                return Command::Invalid("invalid_units");
            }
            let capability = *rest.get(1).unwrap_or(&"probe");
            if !valid_id(capability) {
                return Command::Invalid("invalid_capability");
            }
            Command::Submit((*id).into(), units, capability.into())
        }
        ["status", id] => Command::Status((*id).into()),
        ["cancel", id] => Command::Cancel((*id).into()),
        ["health"] => Command::Health,
        ["shutdown"] => Command::Stop("shutdown"),
        _ => Command::Invalid("invalid_command"),
    }
}

fn read_command(input: &mut impl BufRead) -> io::Result<Command> {
    let mut line = Vec::new();
    input
        .take(MAX_LINE_BYTES + 1)
        .read_until(b'\n', &mut line)?;
    if line.is_empty() {
        return Ok(Command::Stop("eof"));
    }
    if line.last() == Some(&b'\n') {
        line.pop();
    } else if line.len() as u64 > MAX_LINE_BYTES {
        // Consume the whole rejected line so its tail cannot become a command.
        input.skip_until(b'\n')?;
        return Ok(Command::Invalid("line_too_long"));
    }
    Ok(parse(&line))
}

pub(crate) fn listen(tx: SyncSender<Command>) {
    let mut input = io::stdin().lock();
    loop {
        let command = read_command(&mut input).unwrap_or(Command::ReadError);
        let done = matches!(command, Command::Stop(_) | Command::ReadError);
        if tx.send(command).is_err() || done {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_command_cannot_inject_a_second_command() {
        let text = format!("{:256}\n{:257}shutdown\nhealth\r\n", "health", "");
        let mut input = text.as_bytes();
        assert_eq!(read_command(&mut input).unwrap(), Command::Health);
        assert_eq!(
            read_command(&mut input).unwrap(),
            Command::Invalid("line_too_long")
        );
        assert_eq!(read_command(&mut input).unwrap(), Command::Health);
        assert_eq!(read_command(&mut input).unwrap(), Command::Stop("eof"));
    }

    #[test]
    fn invalid_input_is_not_echoed() {
        assert_eq!(parse(b"\xff"), Command::Invalid("invalid_utf8"));
        assert_eq!(parse(b"submit a/b"), Command::Invalid("invalid_job_id"));
        assert_eq!(
            parse(b"shutdown extra"),
            Command::Invalid("invalid_command")
        );
    }
}
