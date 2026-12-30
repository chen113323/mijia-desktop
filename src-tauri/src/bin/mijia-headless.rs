//! mijia-headless CLI (方案 B): headless Xiaomi camera streamer.
//!
//! Build: cargo build --release --no-default-features --features headless --bin mijia-headless
//! stdout carries video-only MPEG-TS; logs go to stderr.
//! Exit codes: 0 ok, 1 other, 2 authExpired, 3 usage/credentials, 4 retries exhausted.

use mijia_desktop::headless::{self, Options};

const USAGE: &str = "\
mijia-headless - headless Xiaomi camera streamer (video-only MPEG-TS on stdout)

Usage: mijia-headless --did <DID> [options]

Options:
  --did <DID>          Camera DID (required)
  --quality <q>        auto | sd | hd        (default: auto)
  --creds <file>       Credentials JSON (default: system store from desktop login)
  --region <r>         Cloud region          (default: from credentials / cn)
  --no-lan             Skip LAN discovery, go cross-network (default)
  --lan                Try LAN discovery first, then fall back to remote
  --duration <s>       Stop after s seconds  (default: 0 = until killed)
  --max-retries <n>    Max reconnect attempts (default: 10)
  --help               Show this help
  --version            Show version
";

fn main() {
    std::process::exit(real_main());
}

fn real_main() -> i32 {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        print!("{USAGE}");
        return 0;
    }
    if argv.iter().any(|a| a == "--version" || a == "-V") {
        println!("mijia-headless {}", env!("CARGO_PKG_VERSION"));
        return 0;
    }

    let mut did = String::new();
    let mut quality = "auto".to_string();
    let mut creds_path: Option<String> = None;
    let mut region: Option<String> = None;
    let mut lan = false;
    let mut duration_s: u64 = 0;
    let mut max_retries: u32 = 10;

    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        let take_value = |name: &str, i: &mut usize| -> Result<String, i32> {
            *i += 1;
            if *i >= argv.len() {
                eprintln!("error: {name} requires a value\n{USAGE}");
                Err(3)
            } else {
                Ok(argv[*i].clone())
            }
        };
        match arg {
            "--did" => match take_value("--did", &mut i) {
                Ok(v) => did = v,
                Err(c) => return c,
            },
            "--quality" => match take_value("--quality", &mut i) {
                Ok(v) => quality = v,
                Err(c) => return c,
            },
            "--creds" => match take_value("--creds", &mut i) {
                Ok(v) => creds_path = Some(v),
                Err(c) => return c,
            },
            "--region" => match take_value("--region", &mut i) {
                Ok(v) => region = Some(v),
                Err(c) => return c,
            },
            "--duration" => match take_value("--duration", &mut i) {
                Ok(v) => match v.parse::<u64>() {
                    Ok(n) => duration_s = n,
                    Err(_) => {
                        eprintln!("error: invalid --duration {v:?}\n{USAGE}");
                        return 3;
                    }
                },
                Err(c) => return c,
            },
            "--max-retries" => match take_value("--max-retries", &mut i) {
                Ok(v) => match v.parse::<u32>() {
                    Ok(n) => max_retries = n,
                    Err(_) => {
                        eprintln!("error: invalid --max-retries {v:?}\n{USAGE}");
                        return 3;
                    }
                },
                Err(c) => return c,
            },
            "--no-lan" => lan = false,
            "--lan" => lan = true,
            other => {
                eprintln!("error: unexpected argument {other:?}\n{USAGE}");
                return 3;
            }
        }
        i += 1;
    }

    if did.is_empty() {
        eprintln!("error: --did is required\n{USAGE}");
        return 3;
    }
    if !matches!(quality.as_str(), "auto" | "sd" | "hd") {
        eprintln!("error: invalid --quality {quality:?} (expected: auto, sd, hd)");
        return 3;
    }

    let opts = Options {
        did,
        quality,
        creds_path,
        region,
        lan,
        duration_s,
        max_retries,
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: tokio runtime: {e}");
            return 1;
        }
    };
    runtime.block_on(headless::run(opts))
}
