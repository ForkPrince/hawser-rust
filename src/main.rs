//! Hawser entry point, port of `cmd/hawser/main.go` including Go `flag`
//! package parsing semantics: `-help`/`--help`, `-version`/`--version`,
//! parsing stops at the first positional argument (e.g. `standard`, which
//! is accepted and ignored — mode is chosen by environment, as in Go).

use hawser::config::{self, Config};
use hawser::{edge, logger, server, COMMIT, VERSION};
use std::sync::Arc;

enum FlagOutcome {
    Run,
    Exit(i32),
}

fn parse_flags(args: &[String], prog: &str) -> FlagOutcome {
    let mut show_help = false;
    let mut show_version = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            break; // first positional stops flag parsing (Go flag package)
        }
        let name_value = arg.trim_start_matches('-');
        if name_value.is_empty() {
            break;
        }
        let (name, inline_value) = match name_value.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (name_value, None),
        };
        match name {
            "help" | "version" => {
                let value = match inline_value {
                    None => true,
                    Some(v) => match parse_go_bool(&v) {
                        Some(b) => b,
                        None => {
                            println!("invalid boolean value {v:?} for -{name}: parse error");
                            print_usage(prog);
                            return FlagOutcome::Exit(2);
                        }
                    },
                };
                if name == "help" {
                    show_help = value;
                } else {
                    show_version = value;
                }
            }
            "h" => {
                // Go flag package: -h with no defined "h" prints usage, exit 0.
                print_usage(prog);
                return FlagOutcome::Exit(0);
            }
            other => {
                println!("flag provided but not defined: -{other}");
                print_usage(prog);
                return FlagOutcome::Exit(2);
            }
        }
        i += 1;
    }
    if show_help {
        print_help();
        return FlagOutcome::Exit(0);
    }
    if show_version {
        println!("hawser version {VERSION} ({COMMIT})");
        return FlagOutcome::Exit(0);
    }
    FlagOutcome::Run
}

fn parse_go_bool(v: &str) -> Option<bool> {
    match v {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

fn print_usage(prog: &str) {
    println!("Usage of {prog}:");
    println!("  -help");
    println!("    \tShow help message");
    println!("  -version");
    println!("    \tShow version information");
}

fn print_banner(cfg: &Config) {
    println!("╭─────────────────────────────────────╮");
    println!("│           HAWSER AGENT              │");
    println!("│     Remote Docker Agent for         │");
    println!("│           Dockhand                  │");
    println!("╰─────────────────────────────────────╯");
    println!("Version: {VERSION} ({COMMIT})");
    println!("Agent ID: {}", cfg.agent_id);
    println!("Agent Name: {}", cfg.agent_name);
    println!("Docker Socket: {}", cfg.docker_socket);
    println!("Log Level: {}", logger::get_level());
    println!();
}

fn print_help() {
    println!("Hawser - Remote Docker Agent for Dockhand");
    println!("Version: {VERSION} ({COMMIT})\n");
    println!("USAGE:");
    println!("  hawser              Run in Edge mode (connects outbound to Dockhand)");
    println!("  hawser standard     Run in Standard mode (HTTP server)");
    println!();
    println!("OPTIONS:");
    println!("  --help       Show this help message");
    println!("  --version    Show version information");
    println!();
    println!("ENVIRONMENT VARIABLES:");
    println!("  Edge Mode (connects outbound to Dockhand):");
    println!("    DOCKHAND_SERVER_URL  WebSocket URL (e.g., wss://dockhand.example.com/api/hawser/connect)");
    println!("    TOKEN                Authentication token from Dockhand");
    println!(
        "    TOKEN_FILE           Path to file containing token (takes precedence over TOKEN)"
    );
    println!();
    println!("  Standard Mode (listens for incoming connections):");
    println!("    PORT        Port to listen on (default: 2376)");
    println!("    TOKEN       Authentication token (required for non-loopback binds)");
    println!("    TOKEN_FILE  Path to file containing token (takes precedence over TOKEN)");
    println!("    TLS_CERT    Path to TLS certificate");
    println!("    TLS_KEY     Path to TLS private key");
    println!("    ALLOW_INSECURE_NO_AUTH  Permit a non-loopback bind with no TOKEN (insecure)");
    println!();
    println!("  Common:");
    println!("    DOCKER_SOCKET   Path to Docker socket (default: /var/run/docker.sock)");
    println!("    BIND_ADDRESS    Address to bind to (default: 0.0.0.0)");
    println!("    AGENT_NAME      Human-readable name for this agent");
    println!("    LOG_LEVEL       Logging level: debug, info, warn, error (default: info)");
    println!();
    println!("CONFIGURATION:");
    println!("  Config file: /etc/hawser/config (sourced by systemd)");
    println!("  Edit config and restart: sudo systemctl restart hawser");
    println!();
    println!("EXAMPLES:");
    println!("  # Standard mode (manual run)");
    println!("  PORT=2376 TOKEN=secret hawser standard");
    println!();
    println!("  # Edge mode (manual run)");
    println!("  DOCKHAND_SERVER_URL=wss://dockhand.example.com/api/hawser/connect \\");
    println!("  TOKEN=your-token \\");
    println!("  hawser");
    println!();
    println!("For more information, visit: https://github.com/ForkPrince/hawser-rust");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let prog = args
        .first()
        .cloned()
        .unwrap_or_else(|| "hawser".to_string());
    match parse_flags(&args[1..], &prog) {
        FlagOutcome::Exit(code) => std::process::exit(code),
        FlagOutcome::Run => {}
    }

    let mut cfg = match config::load() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Error loading config: {e}");
            std::process::exit(1);
        }
    };
    logger::init(&cfg.log_level);
    cfg.version = VERSION.to_string();
    cfg.commit = COMMIT.to_string();
    print_banner(&cfg);
    let cfg = Arc::new(cfg);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    let exit_code = runtime.block_on(async move {
        let (stop_tx, stop_rx) = edge::stop_channel();
        let signal_task = tokio::spawn(async move {
            wait_for_signal().await;
            let _ = stop_tx.send(true);
        });

        let run_result = if cfg.edge_mode() {
            hawser::log_info!(
                "Starting in Edge mode, connecting to {}",
                cfg.dockhand_server_url
            );
            let mut stop_wait = stop_rx.clone();
            tokio::select! {
                result = edge::run(cfg.clone(), stop_rx) => result,
                _ = wait_stop(&mut stop_wait) => Ok(()),
            }
        } else {
            hawser::log_info!("Starting in Standard mode on port {}", cfg.port);
            let mut stop_wait = stop_rx.clone();
            tokio::select! {
                result = server::run(cfg.clone(), wait_stop_owned(stop_rx)) => result,
                _ = wait_stop(&mut stop_wait) => Ok(()),
            }
        };
        signal_task.abort();
        match run_result {
            Ok(()) => {
                // Distinguish signal shutdown from a clean server exit the
                // same way Go main does: both log the same lines.
                hawser::log_info!("Shutdown signal received, stopping...");
                hawser::log_info!("Hawser stopped");
                0
            }
            Err(e) => {
                hawser::log_error!("Error: {}", e);
                1
            }
        }
    });
    std::process::exit(exit_code);
}

async fn wait_stop(stop: &mut edge::StopReceiver) {
    loop {
        if *stop.borrow() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_stop_owned(mut stop: edge::StopReceiver) {
    wait_stop(&mut stop).await;
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");
        let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
