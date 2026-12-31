//! Shared CLI argument parsing, `models --json` output, and stdio Tokio runner for drivers.

use std::path::PathBuf;
use std::process::ExitCode;

use open_audioctl_contract::{AudioDeviceDriver, DriverModelSummary};
use open_audioctl_transport::proxy::parse_proxy_url;

use crate::{ActiveJobTracker, serve_stdio, serve_stdio_with_tracker};

/// CLI flag profile supported by a driver binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliProfile {
    /// Network-capable driver (`--proxy`, `--fixture-dir`, `-h`/`--help`, `models`, `mode-dry-run`).
    Network,
    /// Offline-only driver (`--fixture-dir`, `models`, `mode-dry-run`).
    Offline,
    /// Template/example driver (`--fixture`, `--fixture-dir`, `models`, `mode-dry-run`).
    Example,
}

/// Runtime mode selected for stdio RPC serving.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeMode {
    /// Live hardware transport mode.
    Live,
    /// Deterministic offline fixture mode with an optional fixture directory.
    Fixture(Option<PathBuf>),
}

/// Parsed top-level driver CLI action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction<'a> {
    /// Print usage text and exit 0 (supported only by [`CliProfile::Network`]).
    Help,
    /// Print canonical JSON model catalog and exit 0.
    ModelsJson,
    /// Dispatch `mode-dry-run` with the uncopied trailing argument slice.
    ModeDryRun(&'a [String]),
    /// Serve `DriverRpc v1` over stdio.
    Serve {
        /// Selected live or fixture mode.
        mode: ServeMode,
        /// Optional validated outbound proxy URL (`CliProfile::Network` only).
        proxy: Option<String>,
    },
}

fn parse_proxy_flag(raw: &str) -> Result<String, String> {
    parse_proxy_url(raw)
        .map(|parsed| parsed.raw.to_owned())
        .map_err(|_| {
            "invalid --proxy URL (expected http://, https://, socks5://, or socks5h:// with host)"
                .to_owned()
        })
}

/// Parse driver CLI arguments according to `profile`.
///
/// Missing, empty, repeated, or unknown arguments return `Err(message)` without leaking raw
/// `--proxy` input values.
///
/// # Errors
///
/// Returns a usage or diagnostic error string suitable for stderr with exit code 2.
pub fn parse_cli_args<'a>(
    args: &'a [String],
    profile: CliProfile,
    usage: &str,
) -> Result<CliAction<'a>, String> {
    match args {
        [cmd] if cmd == "models" => return Ok(CliAction::ModelsJson),
        [cmd, flag] if cmd == "models" && flag == "--json" => return Ok(CliAction::ModelsJson),
        [cmd, rest @ ..] if cmd == "mode-dry-run" => return Ok(CliAction::ModeDryRun(rest)),
        _ => {}
    }

    let mut fixture: Option<Option<PathBuf>> = None;
    let mut proxy: Option<String> = None;
    let mut idx = 0;

    while idx < args.len() {
        let arg = args[idx].as_str();
        if profile == CliProfile::Network && (arg == "-h" || arg == "--help") {
            return Ok(CliAction::Help);
        } else if profile == CliProfile::Example && arg == "--fixture" {
            if fixture.is_some() {
                return Err("duplicate --fixture flag".to_owned());
            }
            fixture = Some(None);
            idx += 1;
        } else if arg == "--fixture-dir" {
            let Some(dir) = args.get(idx + 1).filter(|d| !d.trim().is_empty()) else {
                return Err(usage.to_owned());
            };
            if fixture.is_some() {
                return Err("duplicate --fixture-dir flag".to_owned());
            }
            fixture = Some(Some(PathBuf::from(dir)));
            idx += 2;
        } else if let Some(dir) = arg.strip_prefix("--fixture-dir=") {
            if dir.trim().is_empty() {
                return Err(usage.to_owned());
            }
            if fixture.is_some() {
                return Err("duplicate --fixture-dir flag".to_owned());
            }
            fixture = Some(Some(PathBuf::from(dir)));
            idx += 1;
        } else if profile == CliProfile::Network && arg == "--proxy" {
            let Some(raw) = args.get(idx + 1) else {
                return Err("missing value for --proxy".to_owned());
            };
            if proxy.is_some() {
                return Err("duplicate --proxy flag".to_owned());
            }
            proxy = Some(parse_proxy_flag(raw)?);
            idx += 2;
        } else if profile == CliProfile::Network
            && let Some(raw) = arg.strip_prefix("--proxy=")
        {
            if proxy.is_some() {
                return Err("duplicate --proxy flag".to_owned());
            }
            proxy = Some(parse_proxy_flag(raw)?);
            idx += 1;
        } else {
            return Err(usage.to_owned());
        }
    }

    let mode = fixture.map_or(ServeMode::Live, ServeMode::Fixture);
    Ok(CliAction::Serve { mode, proxy })
}

/// Serialize `entries` as pretty JSON to stdout.
pub fn print_models_json(binary: &str, entries: &[DriverModelSummary]) -> ExitCode {
    match serde_json::to_string_pretty(entries) {
        Ok(json) => {
            println!("{json}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{binary}: failed to serialize models: {err}");
            ExitCode::FAILURE
        }
    }
}

/// Initialize a single-threaded Tokio runtime and serve `driver` over stdio.
pub fn run_stdio<D: AudioDeviceDriver + 'static>(
    binary: &str,
    driver: Result<D, serde_json::Error>,
    tracker: Option<ActiveJobTracker>,
) -> ExitCode {
    let driver = match driver {
        Ok(driver) => driver,
        Err(err) => {
            eprintln!("{binary}: failed to initialize driver: {err}");
            return ExitCode::FAILURE;
        }
    };

    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("{binary}: failed to start tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let result = if let Some(tracker) = tracker {
        runtime.block_on(serve_stdio_with_tracker(driver, tracker))
    } else {
        runtime.block_on(serve_stdio(driver))
    };

    if let Err(err) = result {
        eprintln!("{binary}: rpc server terminated with error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn network_profile_parses_proxy_fixture_help_models_and_dry_run() {
        assert_eq!(
            parse_cli_args(&s(&[]), CliProfile::Network, "usage"),
            Ok(CliAction::Serve {
                mode: ServeMode::Live,
                proxy: None,
            })
        );
        assert_eq!(
            parse_cli_args(
                &s(&["--proxy", "http://127.0.0.1:8080"]),
                CliProfile::Network,
                "usage"
            ),
            Ok(CliAction::Serve {
                mode: ServeMode::Live,
                proxy: Some("http://127.0.0.1:8080".to_owned()),
            })
        );
        assert_eq!(
            parse_cli_args(
                &s(&[
                    "--fixture-dir",
                    "/tmp/fx",
                    "--proxy=socks5h://127.0.0.1:1080"
                ]),
                CliProfile::Network,
                "usage"
            ),
            Ok(CliAction::Serve {
                mode: ServeMode::Fixture(Some(PathBuf::from("/tmp/fx"))),
                proxy: Some("socks5h://127.0.0.1:1080".to_owned()),
            })
        );
        assert_eq!(
            parse_cli_args(&s(&["--help"]), CliProfile::Network, "usage"),
            Ok(CliAction::Help)
        );
        assert_eq!(
            parse_cli_args(&s(&["-h"]), CliProfile::Network, "usage"),
            Ok(CliAction::Help)
        );
        assert_eq!(
            parse_cli_args(&s(&["models"]), CliProfile::Network, "usage"),
            Ok(CliAction::ModelsJson)
        );
        assert_eq!(
            parse_cli_args(&s(&["models", "--json"]), CliProfile::Network, "usage"),
            Ok(CliAction::ModelsJson)
        );
        let dry_args = s(&["mode-dry-run", "sony", "anc", "--json"]);
        assert_eq!(
            parse_cli_args(&dry_args, CliProfile::Network, "usage"),
            Ok(CliAction::ModeDryRun(&dry_args[1..]))
        );

        let err = parse_cli_args(
            &s(&["--proxy", "ftp://alice:secret-pass@127.0.0.1:21"]),
            CliProfile::Network,
            "usage",
        )
        .expect_err("must reject unsupported proxy scheme");
        assert!(!err.contains("alice"));
        assert!(!err.contains("secret-pass"));

        assert!(parse_cli_args(&s(&["--proxy"]), CliProfile::Network, "usage").is_err());
        assert!(parse_cli_args(&s(&["--proxy="]), CliProfile::Network, "usage").is_err());
        assert!(
            parse_cli_args(
                &s(&[
                    "--proxy",
                    "http://127.0.0.1:8080",
                    "--proxy=http://127.0.0.1:8081"
                ]),
                CliProfile::Network,
                "usage"
            )
            .is_err()
        );
        assert!(parse_cli_args(&s(&["--fixture"]), CliProfile::Network, "usage").is_err());
        assert!(parse_cli_args(&s(&["--fixture-dir="]), CliProfile::Network, "usage").is_err());
    }

    #[test]
    fn offline_and_example_profiles_enforce_flag_boundaries() {
        assert_eq!(
            parse_cli_args(&s(&["--fixture-dir=/tmp/fx"]), CliProfile::Offline, "usage"),
            Ok(CliAction::Serve {
                mode: ServeMode::Fixture(Some(PathBuf::from("/tmp/fx"))),
                proxy: None,
            })
        );
        assert!(parse_cli_args(&s(&["--help"]), CliProfile::Offline, "usage").is_err());
        assert!(
            parse_cli_args(
                &s(&["--proxy", "http://127.0.0.1:8080"]),
                CliProfile::Offline,
                "usage"
            )
            .is_err()
        );
        assert!(parse_cli_args(&s(&["--fixture"]), CliProfile::Offline, "usage").is_err());

        assert_eq!(
            parse_cli_args(&s(&["--fixture"]), CliProfile::Example, "usage"),
            Ok(CliAction::Serve {
                mode: ServeMode::Fixture(None),
                proxy: None,
            })
        );
        assert_eq!(
            parse_cli_args(
                &s(&["--fixture-dir", "/tmp/example"]),
                CliProfile::Example,
                "usage"
            ),
            Ok(CliAction::Serve {
                mode: ServeMode::Fixture(Some(PathBuf::from("/tmp/example"))),
                proxy: None,
            })
        );
        assert!(
            parse_cli_args(
                &s(&["--fixture", "--fixture-dir=/tmp/example"]),
                CliProfile::Example,
                "usage"
            )
            .is_err()
        );
        assert!(parse_cli_args(&s(&["--help"]), CliProfile::Example, "usage").is_err());
        assert!(
            parse_cli_args(
                &s(&["--proxy=http://127.0.0.1:8080"]),
                CliProfile::Example,
                "usage"
            )
            .is_err()
        );
    }
}
