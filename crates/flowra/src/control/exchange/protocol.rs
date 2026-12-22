use super::{Metrics, Result, Stats};
#[cfg(test)]
mod tests;
use crate::dispatch::Allocation;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};

pub(super) const MAX_RECORDS: usize = 128;
const RECORD: usize = 64;
const DEPTH: usize = 4;
const TIMEOUT: Duration = Duration::from_secs(2);
const SAMPLES: usize = 2048;
const MAGIC: &[u8; 4] = b"FLX\x01";

async fn read(stream: &mut (impl AsyncRead + Unpin), buf: &mut [u8]) -> Result<()> {
    timeout(TIMEOUT, stream.read_exact(buf))
        .await
        .map_err(|_| "data_timeout")?
        .map(|_| ())
        .map_err(|_| "data_truncated")
}

async fn write(stream: &mut (impl AsyncWrite + Unpin), buf: &[u8]) -> Result<()> {
    timeout(TIMEOUT, async {
        stream.write_all(buf).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| "data_timeout")?
    .map_err(|_| "data_disconnected")
}

// Fixed-width preface binds both directions to one attempt. No allocation
// depends on the peer's batch length until the range has been checked.
fn hello(id: &Allocation, bytes: usize) -> Result<[u8; 32]> {
    if !(RECORD..=MAX_RECORDS * RECORD).contains(&bytes) || !bytes.is_multiple_of(RECORD) {
        return Err("data_length");
    }
    let mut frame = [0; 32];
    frame[..4].copy_from_slice(MAGIC);
    let run = u128::from_str_radix(&id.run_id, 16).map_err(|_| "data_run")?;
    frame[4..20].copy_from_slice(&run.to_be_bytes());
    frame[20..28].copy_from_slice(&id.generation.to_be_bytes());
    frame[28..].copy_from_slice(&(bytes as u32).to_be_bytes());
    Ok(frame)
}

fn credit(next: u64, bytes: usize) -> [u8; 12] {
    let mut frame = [0; 12];
    frame[..8].copy_from_slice(&next.to_be_bytes());
    frame[8..].copy_from_slice(&(bytes as u32).to_be_bytes());
    frame
}

// The synthetic input is generated on demand. Every word is checked by the sink.
fn record(index: u64) -> [u8; RECORD] {
    let mut row = [0; RECORD];
    for (i, word) in row.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        word.copy_from_slice(&index.wrapping_add(i as u64).to_be_bytes());
    }
    row
}

pub(super) struct Flow {
    stats: Metrics,
    deadline: watch::Receiver<Instant>,
}

impl Flow {
    pub fn new(stats: Metrics, deadline: watch::Receiver<Instant>) -> Self {
        Self { stats, deadline }
    }

    fn live(&self) -> Result<()> {
        if self.deadline.has_changed().is_err() || Instant::now() >= *self.deadline.borrow() {
            return Err("data_expired");
        }
        Ok(())
    }

    fn connected(&self, window: usize) {
        *self.stats.lock().unwrap() = Stats {
            connected: true,
            window,
            ..Default::default()
        };
    }

    pub async fn send(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        id: &Allocation,
        count: usize,
    ) -> Result<()> {
        let bytes = count * RECORD;
        let preface = hello(id, bytes)?;
        self.live()?;
        write(stream, &preface).await?;
        let mut echo = [0; 32];
        read(stream, &mut echo).await?;
        if echo != preface {
            return Err("data_attempt");
        }
        let mut ack = [0; 12];
        read(stream, &mut ack).await?;
        let window = DEPTH * bytes;
        if ack != credit(0, window) {
            return Err("data_credit");
        }
        self.live()?;
        self.connected(window);
        let mut available = window;
        let mut pending = VecDeque::with_capacity(DEPTH);
        let mut sent = 0u64;
        let mut frame = vec![0; 4 + bytes];
        frame[..4].copy_from_slice(&(bytes as u32).to_be_bytes());
        loop {
            while available >= bytes {
                self.live()?;
                let next = sent.checked_add(count as u64).ok_or("data_exhausted")?;
                for (row, index) in frame[4..]
                    .as_chunks_mut::<RECORD>()
                    .0
                    .iter_mut()
                    .zip(sent..next)
                {
                    row.copy_from_slice(&record(index));
                }
                pending.push_back((next, Instant::now()));
                available -= bytes;
                write(stream, &frame).await?;
                sent = next;
                let mut s = self.stats.lock().unwrap();
                s.in_flight = window - available;
                s.peak = s.peak.max(s.in_flight);
            }
            // Only an exact, in-order acknowledgement replenishes the window.
            let blocked = Instant::now();
            read(stream, &mut ack).await?;
            self.live()?;
            let (next, start) = pending.pop_front().ok_or("data_credit")?;
            if ack != credit(next, bytes) {
                return Err("data_credit");
            }
            available += bytes;
            {
                let mut s = self.stats.lock().unwrap();
                s.credit_wait_us += blocked.elapsed().as_micros() as u64;
                let sample = start.elapsed().as_micros() as u64;
                let slot = s.frames as usize % SAMPLES;
                if s.latency_us.len() < SAMPLES {
                    s.latency_us.push(sample);
                } else {
                    s.latency_us[slot] = sample;
                }
                s.frames += 1;
                s.records = next;
                s.in_flight = window - available;
            }
            tokio::task::yield_now().await;
        }
    }

    pub async fn receive(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        id: &Allocation,
        delay: Duration,
    ) -> Result<()> {
        let mut preface = [0; 32];
        read(stream, &mut preface).await?;
        let bytes = u32::from_be_bytes(preface[28..].try_into().unwrap()) as usize;
        if preface != hello(id, bytes)? {
            return Err("data_attempt");
        }
        self.live()?;
        write(stream, &preface).await?;
        write(stream, &credit(0, DEPTH * bytes)).await?;
        self.connected(DEPTH * bytes);
        let mut frame = vec![0; bytes];
        let mut next = 0u64;
        loop {
            self.live()?;
            let mut len = [0; 4];
            read(stream, &mut len).await?;
            if u32::from_be_bytes(len) as usize != bytes {
                return Err("data_length");
            }
            read(stream, &mut frame).await?;
            if !delay.is_zero() {
                sleep(delay).await;
            }
            self.live()?;
            for row in frame.as_chunks::<RECORD>().0 {
                if *row != record(next) {
                    return Err("data_sequence");
                }
                next = next.checked_add(1).ok_or("data_exhausted")?;
            }
            {
                let mut s = self.stats.lock().unwrap();
                s.records = next;
                s.frames += 1;
            }
            write(stream, &credit(next, bytes)).await?;
            tokio::task::yield_now().await;
        }
    }
}
