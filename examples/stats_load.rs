//! HTTP load generator for the statistics endpoints.
//!
//! Opens `--clients` keep-alive connections and requests the given targets
//! round robin, either at a fixed offered rate or as fast as the server
//! answers. Prints one JSON object with the offered and achieved rate, errors,
//! response sizes and latency percentiles.
//!
//! With a fixed rate, a request that could not be sent on time because the
//! previous one was still running counts its latency from the moment it was
//! due, so a stalling server is not hidden by the clients waiting for it.
//!
//! Usage:
//!   stats_load --addr 127.0.0.1:8080 --targets targets.txt
//!              [--clients N] [--rate R] [--secs S] [--spread-ips]
//!
//! `targets.txt` holds one request per line: a path, optionally followed by a
//! tab and a Bearer token. `--rate 0` (the default) sends without a target
//! rate. `--spread-ips` gives every client its own `X-Forwarded-For` address,
//! so the per-client HTTP rate limit sees them as separate clients; the server
//! has to list the generator's address in `HTTP_TRUSTED_PROXIES`.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep_until, timeout};

/// A response slower than this counts as an error.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);

struct Args {
    addr: String,
    targets: Vec<String>,
    clients: usize,
    rate: f64,
    secs: f64,
    spread_ips: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        addr: "127.0.0.1:8080".to_string(),
        targets: Vec::new(),
        clients: 1,
        rate: 0.0,
        secs: 10.0,
        spread_ips: false,
    };
    let mut raw = std::env::args().skip(1);
    while let Some(flag) = raw.next() {
        if flag == "--spread-ips" {
            args.spread_ips = true;
            continue;
        }
        let value = raw.next().ok_or(format!("{flag} needs a value"))?;
        let bad = |e: &dyn std::fmt::Display| format!("{flag} {value}: {e}");
        match flag.as_str() {
            "--addr" => args.addr = value,
            "--targets" => {
                let text = std::fs::read_to_string(&value).map_err(|e| bad(&e))?;
                args.targets = text
                    .lines()
                    .filter(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect();
            }
            "--clients" => args.clients = value.parse().map_err(|e| bad(&e))?,
            "--rate" => args.rate = value.parse().map_err(|e| bad(&e))?,
            "--secs" => args.secs = value.parse().map_err(|e| bad(&e))?,
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    if args.targets.is_empty() || args.clients == 0 {
        return Err("--targets with at least one line and --clients >= 1 are required".into());
    }
    Ok(args)
}

fn build_request(target: &str, addr: &str, client: usize, spread_ips: bool) -> Vec<u8> {
    let (path, token) = target.split_once('\t').unwrap_or((target, ""));
    let mut request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n");
    if !token.is_empty() {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if spread_ips {
        let [_, a, b, c] = (client as u32).to_be_bytes();
        request.push_str(&format!("X-Forwarded-For: 10.{a}.{b}.{c}\r\n"));
    }
    request.push_str("\r\n");
    request.into_bytes()
}

/// Reads one `Content-Length` response; returns its status and body length.
async fn read_response(stream: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<(u16, usize)> {
    use std::io::{Error, ErrorKind};
    buf.clear();
    let header_end = loop {
        if stream.read_buf(buf).await? == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_ascii_lowercase();
    let status = head.get(9..12).and_then(|s| s.parse().ok());
    let length = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .and_then(|v| v.trim().parse::<usize>().ok());
    let (Some(status), Some(length)) = (status, length) else {
        return Err(Error::new(ErrorKind::InvalidData, "unexpected response"));
    };
    while buf.len() < header_end + length {
        if stream.read_buf(buf).await? == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
    }
    Ok((status, length))
}

#[derive(Default)]
struct ClientResult {
    latencies_us: Vec<u32>,
    body_bytes: u64,
    non_200: u64,
    io_errors: u64,
}

async fn run_client(args: Arc<Args>, client: usize, start: Instant) -> ClientResult {
    let end = start + Duration::from_secs_f64(args.secs);
    let requests: Vec<Vec<u8>> = args
        .targets
        .iter()
        .map(|t| build_request(t, &args.addr, client, args.spread_ips))
        .collect();
    let period = (args.rate > 0.0).then(|| args.clients as f64 / args.rate);
    let first = start
        + Duration::from_secs_f64(period.unwrap_or(0.0) * client as f64 / args.clients as f64);
    let mut result = ClientResult::default();
    let mut buf = Vec::with_capacity(16 * 1024);
    let mut stream = None;
    for n in 0usize.. {
        let mut begin = Instant::now();
        if let Some(period) = period {
            let due = first + Duration::from_secs_f64(period * n as f64);
            if due >= end {
                break;
            }
            if due > begin {
                sleep_until(due).await;
                begin = Instant::now();
            } else {
                begin = due;
            }
        } else {
            sleep_until(first.max(begin)).await;
            begin = Instant::now();
        }
        if Instant::now() >= end {
            break;
        }
        let exchange = async {
            if stream.is_none() {
                let conn = TcpStream::connect(&args.addr).await?;
                conn.set_nodelay(true)?;
                stream = Some(conn);
            }
            let conn = stream.as_mut().expect("just connected");
            conn.write_all(&requests[(client + n) % requests.len()])
                .await?;
            read_response(conn, &mut buf).await
        };
        match timeout(RESPONSE_TIMEOUT, exchange).await {
            Ok(Ok((status, length))) => {
                if status == 200 {
                    let micros = begin.elapsed().as_micros();
                    result
                        .latencies_us
                        .push(u32::try_from(micros).unwrap_or(u32::MAX));
                    result.body_bytes += length as u64;
                } else {
                    result.non_200 += 1;
                }
            }
            Ok(Err(_)) | Err(_) => {
                result.io_errors += 1;
                stream = None;
            }
        }
    }
    result
}

async fn run(args: Args) {
    let args = Arc::new(args);
    // Connect-up time is part of the first requests, not of the schedule.
    let start = Instant::now() + Duration::from_millis(100);
    let clients: Vec<_> = (0..args.clients)
        .map(|n| tokio::spawn(run_client(Arc::clone(&args), n, start)))
        .collect();
    let mut total = ClientResult::default();
    for client in clients {
        let r = client.await.expect("client task panicked");
        total.latencies_us.extend(r.latencies_us);
        total.body_bytes += r.body_bytes;
        total.non_200 += r.non_200;
        total.io_errors += r.io_errors;
    }
    let elapsed = start.elapsed().as_secs_f64().max(args.secs);
    let lat = &mut total.latencies_us;
    lat.sort_unstable();
    let ms = |q: f64| match lat.len() {
        0 => 0.0,
        len => f64::from(lat[((len - 1) as f64 * q).round() as usize]) / 1000.0,
    };
    let ok = lat.len();
    println!(
        "{}",
        serde_json::json!({
            "clients": args.clients,
            "offered_rps": args.rate,
            "ok": ok,
            "ok_rps": ok as f64 / elapsed,
            "non_200": total.non_200,
            "io_errors": total.io_errors,
            "avg_body_bytes": total.body_bytes as f64 / ok.max(1) as f64,
            "latency_ms": {
                "min": ms(0.0), "p50": ms(0.5), "p95": ms(0.95),
                "p99": ms(0.99), "max": ms(1.0),
            },
        })
    );
}

fn main() -> ExitCode {
    match parse_args() {
        Ok(args) => {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime")
                .block_on(run(args));
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("stats_load: {e}");
            ExitCode::from(2)
        }
    }
}
