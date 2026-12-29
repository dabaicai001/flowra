//! Explicit maintenance operator: confirm head-of-line stream outputs after a
//! separate `flowra-doris-sink` process verifies the Stream Load.
use std::path::PathBuf;

fn usage() -> ! {
    eprintln!("usage: flowra-stream-settle --config <absolute-path> [--once] [--max <batches>]");
    std::process::exit(1)
}

fn main() {
    let mut config: Option<PathBuf> = None;
    let mut once = false;
    let mut max_batches = 0;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" if config.is_none() => config = args.next().map(PathBuf::from),
            "--once" if !once => once = true,
            "--max" if max_batches == 0 => {
                max_batches = args
                    .next()
                    .and_then(|value| value.parse::<u64>().ok())
                    .filter(|value| (1..=1_000_000).contains(value))
                    .unwrap_or_else(|| usage())
            }
            _ => usage(),
        }
    }
    let Some(config) = config else { usage() };
    std::process::exit(flowra_stream_io::settle::run(&config, once, max_batches));
}
