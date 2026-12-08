//! `herdr-bridge --addr host:9478`: the command a local hc dials the cluster
//! with, `hc machine add --via "herdr-bridge --addr host:9478" --name k3s`.

use std::process::ExitCode;

const USAGE: &str = "\
Pipe stdin/stdout to a herdr-cluster client listener, so a local hc can add the
cluster as a machine:

  hc machine add --via \"herdr-bridge --addr <host>:9478\" --name k3s

A workload (a service in the cluster) authenticates with its projected
ServiceAccount token on the workload listener; --listen serves a local socket
for HC_SOCKET:

  herdr-bridge --addr herdr-cluster.herdr:9480 --token-file <file> --listen /run/herdr/hc.sock

Check the path to the cluster (who it takes you for, your pods, latency,
direct or relayed tailnet path); runs nothing, takes no session slot:

  herdr-bridge doctor --addr <host>:9478

Make one call on the cluster and print its result as JSON (params: a JSON
object on stdin, empty for none), e.g. your own documents, which the cluster
keeps itself:

  echo '{\"prefix\": \"~/\"}' | herdr-bridge call --addr <host>:9478 doc.list

Usage: herdr-bridge [bridge] --addr <ADDR> [--token-file <FILE>] [--listen <SOCKET>] [IGNORED]...
       herdr-bridge doctor --addr <ADDR> [--token-file <FILE>] [--json] [--no-tailscale]
       herdr-bridge call --addr <ADDR> [--token-file <FILE>] <METHOD>

Options:
  --addr <ADDR>        host:port of the cluster's client listener (or, on unix, a
                       socket path) [env: HERDR_CLUSTER_CLIENT_ADDR]
  --token-file <FILE>  present this token (re-read per connection) with
                       cluster.authenticate first [env: HERDR_WORKLOAD_TOKEN_FILE]
  --listen <SOCKET>    (unix) serve this socket instead of stdin/stdout; needs
                       --token-file
  -h, --help           Print help
  -V, --version        Print version

Anything after the options (the remote shell line hc appends) is ignored.";

#[derive(Debug, PartialEq, Eq)]
struct Args {
    addr: String,
    token_file: Option<String>,
    listen: Option<String>,
    /// `doctor` instead of bridging.
    doctor: bool,
    /// `call <method>` instead of bridging: the method.
    call: Option<String>,
    json: bool,
    tailscale: bool,
}

fn parse(args: impl IntoIterator<Item = String>) -> Result<Option<Args>, String> {
    let mut addr = None;
    let mut token_file = None;
    let mut listen = None;
    let mut doctor = false;
    let mut calling = false;
    let mut call = None;
    let mut json = false;
    let mut tailscale = true;
    let mut args = args.into_iter().peekable();
    // `herdr-bridge bridge --addr ...` reads like `herdr-cluster bridge --addr ...`.
    match args.peek().map(String::as_str) {
        Some("bridge") => {
            args.next();
        }
        Some("doctor") => {
            args.next();
            doctor = true;
        }
        Some("call") => {
            args.next();
            calling = true;
        }
        _ => {}
    }
    while let Some(a) = args.next() {
        let (flag, inline) = match a.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (a.clone(), None),
        };
        let mut value = |name: &str| -> Result<String, String> {
            match inline.clone() {
                Some(v) => Ok(v),
                None => args.next().ok_or(format!("{name} needs a value")),
            }
        };
        match flag.as_str() {
            "-h" | "--help" => return Ok(None),
            "-V" | "--version" => {
                println!("herdr-bridge {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--addr" => addr = Some(value("--addr")?),
            "--token-file" => token_file = Some(value("--token-file")?),
            "--listen" => listen = Some(value("--listen")?),
            "--json" if doctor => json = true,
            "--no-tailscale" if doctor => tailscale = false,
            m if calling && call.is_none() && !m.starts_with('-') => call = Some(m.to_string()),
            // The first other argument starts what hc appends: stop here.
            _ => break,
        }
    }
    let addr = match addr.or_else(|| std::env::var("HERDR_CLUSTER_CLIENT_ADDR").ok()) {
        Some(a) if !a.is_empty() => a,
        _ => return Err("--addr is required (or HERDR_CLUSTER_CLIENT_ADDR)".into()),
    };
    let token_file = token_file
        .or_else(|| std::env::var("HERDR_WORKLOAD_TOKEN_FILE").ok())
        .filter(|t| !t.is_empty());
    if calling && call.is_none() {
        return Err("call needs a method, e.g. doc.list".into());
    }
    if calling && listen.is_some() {
        return Err("call makes one call: --listen does not apply".into());
    }
    if doctor && listen.is_some() {
        return Err("doctor checks a connection: --listen does not apply".into());
    }
    if listen.is_some() && token_file.is_none() {
        return Err("--listen serves a workload: it needs --token-file".into());
    }
    if listen.is_some() && cfg!(not(unix)) {
        return Err("--listen needs a unix socket (not on this platform)".into());
    }
    Ok(Some(Args {
        addr,
        token_file,
        listen,
        doctor,
        call,
        json,
        tailscale,
    }))
}

fn main() -> ExitCode {
    let args = match parse(std::env::args().skip(1)) {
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
        .enable_time()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("herdr-bridge: {e}");
            return ExitCode::FAILURE;
        }
    };
    let token = args.token_file.as_deref().map(std::path::Path::new);
    if let Some(method) = &args.call {
        let mut input = String::new();
        if let Err(e) = std::io::Read::read_to_string(&mut std::io::stdin(), &mut input) {
            eprintln!("herdr-bridge: reading params: {e}");
            return ExitCode::from(2);
        }
        let params = if input.trim().is_empty() {
            serde_json::json!({})
        } else {
            match serde_json::from_str(&input) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("herdr-bridge: params on stdin are not JSON: {e}");
                    return ExitCode::from(2);
                }
            }
        };
        return match rt.block_on(herdr_bridge::doctor::call(
            &args.addr, token, method, params,
        )) {
            Ok(v) => {
                println!("{v}");
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("herdr-bridge: {method}: {e}");
                ExitCode::FAILURE
            }
        };
    }
    if args.doctor {
        let report = rt.block_on(herdr_bridge::doctor::doctor(
            &args.addr,
            token,
            args.tailscale,
        ));
        if args.json {
            let checks: Vec<serde_json::Value> = report
                .checks
                .iter()
                .map(|c| serde_json::json!({"check": c.name, "level": c.level.as_str().to_lowercase(), "detail": c.detail}))
                .collect();
            println!(
                "{}",
                serde_json::json!({"addr": args.addr, "checks": checks, "whoami": report.whoami})
            );
        } else {
            print!("{}", report.render(&args.addr));
        }
        std::process::exit(if report.failed() { 1 } else { 0 });
    }
    let r = match (&args.listen, token) {
        #[cfg(unix)]
        (Some(listen), Some(token)) => rt.block_on(herdr_bridge::serve_unix(
            std::path::Path::new(listen),
            &args.addr,
            token,
        )),
        _ => rt.block_on(herdr_bridge::run_with(&args.addr, token)),
    };
    let code = match r {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("herdr-bridge: {}: {e}", args.addr);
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
        parse(a.iter().map(|s| s.to_string())).map(|o| o.map(|a| a.addr))
    }

    #[test]
    fn call_takes_a_method() {
        let a = |v: &[&str]| parse(v.iter().map(|s| s.to_string()));
        let got = a(&["call", "--addr", "h:1", "doc.list"]).unwrap().unwrap();
        assert_eq!(
            (got.addr.as_str(), got.call.as_deref()),
            ("h:1", Some("doc.list"))
        );
        assert!(a(&["call", "--addr", "h:1"]).is_err(), "no method");
        assert!(a(&["call", "--addr", "h:1", "--listen", "/s", "doc.get"]).is_err());
        assert_eq!(a(&["--addr", "h:1"]).unwrap().unwrap().call, None);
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
        let d = parse(
            ["doctor", "--addr", "h:1", "--json"]
                .iter()
                .map(|s| s.to_string()),
        )
        .unwrap()
        .unwrap();
        assert!(d.doctor && d.json && d.tailscale);
        assert!(
            p(&["--addr", "h:1", "--json"]).is_ok(),
            "--json outside doctor ends the options"
        );
        assert!(p(&["--addr"]).is_err());
    }

    #[test]
    fn workload_options() {
        let a = parse(
            [
                "--addr",
                "h:9480",
                "--token-file=/t",
                "--listen",
                "/run/hc.sock",
            ]
            .iter()
            .map(|s| s.to_string()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(a.token_file.as_deref(), Some("/t"));
        assert_eq!(a.listen.as_deref(), Some("/run/hc.sock"));
        // A socket that would hand out the workload's identity needs its token.
        if std::env::var("HERDR_WORKLOAD_TOKEN_FILE").is_err() {
            assert!(parse(
                ["--addr", "h:1", "--listen", "/x"]
                    .iter()
                    .map(|s| s.to_string())
            )
            .is_err());
        }
    }
}
