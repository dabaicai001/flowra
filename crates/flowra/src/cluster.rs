//! Batched metadata dispatch for trusted development networks.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const TIMEOUT: Duration = Duration::from_secs(5);
const WINDOW: usize = 16;
const MAX_FRAME: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Frame {
    Register {
        worker: String,
        plugins: Vec<String>,
    },
    Describe {
        plugins: Vec<String>,
    },
    NoMatch,
    Completed {
        entry: Value,
    },
    Accepted,
}

struct Channel {
    socket: TcpStream,
    buffer: Vec<u8>,
}

impl Channel {
    fn new(socket: TcpStream) -> Result<Self> {
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        socket.set_nodelay(true)?;
        Ok(Self {
            socket,
            buffer: Vec::with_capacity(4096),
        })
    }

    fn send(&mut self, frame: Frame) -> Result<()> {
        self.buffer.clear();
        self.buffer.extend_from_slice(&[0; 4]);
        serde_json::to_writer(&mut self.buffer, &frame)?;
        let len = self.buffer.len() - 4;
        if len > MAX_FRAME {
            return Err("frame too large".into());
        }
        self.buffer[..4].copy_from_slice(&(len as u32).to_be_bytes());
        self.socket.write_all(&self.buffer)?;
        Ok(())
    }

    fn recv(&mut self) -> Result<Frame> {
        let mut header = [0; 4];
        self.socket.read_exact(&mut header)?;
        let len = u32::from_be_bytes(header) as usize;
        if !(1..=MAX_FRAME).contains(&len) {
            return Err("invalid frame length".into());
        }
        self.buffer.resize(len, 0);
        self.socket.read_exact(&mut self.buffer)?;
        Ok(serde_json::from_slice(&self.buffer)?)
    }
}

fn valid_worker(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn dispatch(socket: TcpStream, pending: &mut BTreeSet<String>) -> Result<()> {
    let mut channel = Channel::new(socket)?;
    let Frame::Register { worker, plugins } = channel.recv()? else {
        return Err("expected registration".into());
    };
    if !valid_worker(&worker) {
        return Err("invalid worker id".into());
    }
    let targets: Vec<_> = plugins
        .into_iter()
        .filter(|p| pending.contains(p))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if targets.is_empty() {
        return channel.send(Frame::NoMatch);
    }
    // A single request permits a bounded window of ordered replies without per-item ACKs.
    for batch in targets.chunks(WINDOW) {
        channel.send(Frame::Describe {
            plugins: batch.to_vec(),
        })?;
        for target in batch {
            let Frame::Completed { entry } = channel.recv()? else {
                return Err("expected catalog entry".into());
            };
            let plugin = &entry["plugin"];
            let (Some(id), Some(version)) = (plugin["id"].as_str(), plugin["version"].as_str())
            else {
                return Err("missing plugin identity".into());
            };
            if format!("{id}@{version}") != *target {
                return Err("plugin mismatch".into());
            }
            println!("{}", serde_json::json!({"worker": worker, "entry": entry}));
            pending.remove(target);
        }
    }
    channel.send(Frame::Accepted)
}

pub fn coordinate(addr: &str, targets: &[String]) -> Result<()> {
    if targets.iter().any(|target| !matches!(target.split_once('@'), Some((id, version)) if !id.is_empty() && !version.is_empty())) {
        return Err("expected plugin-id@version".into());
    }
    let mut pending: BTreeSet<_> = targets.iter().cloned().collect();
    let listener = TcpListener::bind(addr.parse::<SocketAddr>()?)?;
    eprintln!("listening {}", listener.local_addr()?);
    for socket in listener.incoming() {
        if let Err(e) = dispatch(socket?, &mut pending) {
            eprintln!("worker session failed: {e}");
        }
        if pending.is_empty() {
            return Ok(());
        }
    }
    Err(io::Error::other("listener stopped").into())
}

pub fn work(addr: &str, id: &str, paths: &[String]) -> Result<()> {
    if !valid_worker(id) {
        return Err("invalid worker id".into());
    }
    let mut catalog = BTreeMap::new();
    for path in paths {
        let entry = super::load(Path::new(path))?;
        if catalog.insert(entry.coordinate(), entry).is_some() {
            return Err("duplicate plugin id and version".into());
        }
    }
    let mut channel = Channel::new(TcpStream::connect_timeout(&addr.parse()?, TIMEOUT)?)?;
    channel.send(Frame::Register {
        worker: id.into(),
        plugins: catalog.keys().cloned().collect(),
    })?;
    let mut completed = Vec::new();
    loop {
        match channel.recv()? {
            Frame::NoMatch if completed.is_empty() => {
                println!("no matching task");
                return Ok(());
            }
            Frame::Describe { plugins } if (1..=WINDOW).contains(&plugins.len()) => {
                for plugin in plugins {
                    let entry = catalog
                        .remove(&plugin)
                        .ok_or("unregistered or repeated plugin")?;
                    channel.send(Frame::Completed {
                        entry: serde_json::to_value(entry)?,
                    })?;
                    completed.push(plugin);
                }
            }
            Frame::Accepted if !completed.is_empty() => {
                for plugin in completed {
                    println!("completed {plugin}");
                }
                return Ok(());
            }
            _ => return Err("unexpected task".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_oversize_before_allocating_payload() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(server.local_addr().unwrap()).unwrap();
        let mut channel = Channel::new(server.accept().unwrap().0).unwrap();
        client.write_all(&u32::MAX.to_be_bytes()).unwrap();
        assert!(channel.recv().is_err());
        assert!(channel.buffer.capacity() < MAX_FRAME);
    }
}
