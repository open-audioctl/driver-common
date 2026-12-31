<p align="center">
  <img src="docs/assets/logo.svg" alt="open-audioctl/driver-common" width="640">
</p>

[![CI](https://github.com/open-audioctl/driver-common/actions/workflows/ci.yml/badge.svg)](https://github.com/open-audioctl/driver-common/actions/workflows/ci.yml)
[![License: MITNC-1.1](https://img.shields.io/badge/License-MITNC--1.1-blue.svg)](LICENSE)
[![Contract](https://img.shields.io/badge/Contract-v1.0-0ea5e9.svg)](https://github.com/open-audioctl/contract)
[![MSRV](https://img.shields.io/badge/MSRV-1.100.1-orange.svg)](rust-toolchain.toml)

Shared Rust crates for open-audioctl v1.0 drivers, covering driver sessions, Linux device access, and Airoha protocols.

## Workspace crates

| Crate | Responsibility |
| --- | --- |
| [`open-audioctl-driver-runtime`](crates/open-audioctl-driver-runtime) | Serves DriverRpc over stdin and stdout, manages device sessions, and supplies Tokio stream adapters and shared firmware job helpers. |
| [`open-audioctl-transport-linux`](crates/open-audioctl-transport-linux) | Implements Linux transport adapters for RFCOMM, BLE GATT, ATT, USB HID, and HTTP. |
| [`open-audioctl-airoha`](crates/open-audioctl-airoha) | Provides platform-independent Airoha RACE frame encoding and decoding and shared FOTA routines. |

## Design boundaries

Driver binaries use the shared runtime and Linux adapters. Keep reusable protocol code portable by using the transport traits from the contract SDK.

## Installation (crates.io)

Add the crates you need to your Rust driver workspace:

```sh
cargo add open-audioctl-driver-runtime open-audioctl-transport-linux
# Optional: shared Airoha RACE/FOTA framing
cargo add open-audioctl-airoha
```

## Development setup

Use the pinned Rust toolchain and check out `contract` next to `driver-common`. On Debian or Ubuntu, install `libdbus-1-dev`, `libudev-dev`, `libssl-dev`, and `pkg-config`.

Run this from the root of `driver-common` to configure Cargo to use the local SDK.

```sh
../contract/scripts/export-sdk.sh --contract-only --dev-config .
```

## Proxy Support

`LinuxHttpClient::new()` and `LinuxHttpClient::from_env()` select a proxy from the first non-empty value among `OPEN_AUDIOCTL_PROXY`, `HTTPS_PROXY`, `https_proxy`, `ALL_PROXY`, and `all_proxy`. The supported schemes are `http://`, `https://`, `socks5://`, and `socks5h://`.

Use `LinuxHttpClient::with_default_proxy` to override the environment-derived default or pass `None` to clear it. An explicit `HttpRequest::proxy` takes precedence over the client's default. Diagnostic output redacts proxy credentials.

## Testing

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
```

## License

Licensed under [MITNC-1.1](LICENSE) (`LicenseRef-MITNC-1.1`).
