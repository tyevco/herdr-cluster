//! `herdr-bridge --addr host:9478`: the command a local hc dials the cluster
//! with, `hc machine add --via "herdr-bridge --addr host:9478" --name k3s`.

use std::process::ExitCode;

const USAGE: &str = "\
Pipe stdin/stdout to a herdr-cluster client listener, so a local hc can add the
cluster as a machine:

  hc machine add --via \"herdr-bridge --addr <host>:9478\" --name k3s

Usage: herdr-bridge [bridge] --addr <ADDR> [IGNORED]...

Options:
  --addr <ADDR>   host:port of the cluster's client listener (or, on unix, a
                  socket path) [env: HERDR_CLUSTER_CLIENT_ADDR]
  -h, --help      Print help
  -V, --version   Print version

Anything after the options (the remote shell line hc appends) is ignored.";

fn parse(args: impl IntoIterator<Item = String>) -> Result<Option<String>, String> {
    let mut addr = None;
    let mut args = args.into_iter().peekable();
    // `herdr-bridge bridge --addr ...` reads like `herdr-cluster bridge --addr ...`.
    if args.peek().map(String::as_str) == Some("bridge") {
        args.next();
    }
    while let Some(a) = args.next() {
        match a.as_str() {
            "-h" | "--help" => return Ok(None),
            "-V" | "--version" => {
                println!("herdr-bridge {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--addr" => addr = Some(args.next().ok_or("--addr needs a value")?),
            _ if a.starts_with("--addr=") => addr = Some(a["--addr=".len()..].to_string()),
            // The first other argument starts what hc appends: stop here.
            _ => break,
        }
    }
    match addr.or_else(|| std::env::var("HERDR_CLUSTER_CLIENT_ADDR").ok()) {
        Some(a) if !a.is_empty() => Ok(Some(a)),
        _ => Err("--addr is required (or HERDR_CLUSTER_CLIENT_ADDR)".into()),
    }
}

fn main() -> ExitCode {
    let addr = match parse(std::env::args().skip(1)) {
        Ok(Some(a)) => a,
        Ok(None) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("herdr-bridge: {e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("herdr-bridge: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = match rt.block_on(herdr_bridge::run(&addr)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("herdr-bridge: {addr}: {e}");
            1
        }
    };
    // Exit without dropping the runtime: a blocking stdin read cannot be
    // cancelled, and dropping the runtime would wait for it.
    std::process::exit(code)
}

#[cfg(test)]
mod tests {
    use super::parse;

    fn p(a: &[&str]) -> Result<Option<String>, String> {
        parse(a.iter().map(|s| s.to_string()))
    }

    #[test]
    fn addr_forms_and_hc_trailing_line() {
        assert_eq!(p(&["--addr", "h:1"]), Ok(Some("h:1".into())));
        assert_eq!(p(&["--addr=h:1"]), Ok(Some("h:1".into())));
        assert_eq!(p(&["bridge", "--addr", "h:1"]), Ok(Some("h:1".into())));
        assert_eq!(
            p(&["--addr", "h:1", "exec hc connect --session x"]),
            Ok(Some("h:1".into()))
        );
        assert_eq!(p(&["-h"]), Ok(None));
        assert!(p(&["--addr"]).is_err());
    }
}
