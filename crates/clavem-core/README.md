# clavem-core

[![stability: experimental](https://img.shields.io/badge/stability-experimental-orange)](https://github.com/cienvita/.github/blob/main/STABILITY.md)
[![crates.io](https://img.shields.io/crates/v/clavem-core.svg)](https://crates.io/crates/clavem-core)
[![docs.rs](https://img.shields.io/docsrs/clavem-core)](https://docs.rs/clavem-core)
[![license](https://img.shields.io/crates/l/clavem-core.svg)](https://github.com/cienvita/clavem#license)

> **Experimental.** This project is an experiment. Do not rely on it in
> production or for any other work that matters: it may have serious bugs
> and can change in incompatible ways at any time. See the
> [stability stages](https://github.com/cienvita/.github/blob/main/STABILITY.md).

The library behind [clavem](https://github.com/cienvita/clavem), an AI API
gateway. It routes requests to providers, swaps in the real credential,
forwards the request, and reads token usage off the response.

To run the gateway, use the `clavem` crate. Use this one to embed the proxy
in your own program: implement `hooks::Hooks` to decide who may call, which
upstream credential a request uses, and what happens to the usage figures,
and pass it to `proxy::AppState::with_hooks`. `tests/hooks.rs` is a small
worked example.

The interface is not stable yet.

## How it was written

Much of clavem was written by AI models, using Anthropic's Claude Code,
under human direction. A person sets the goals, makes the decisions and is
responsible for the result. It is tested with unit and integration tests,
and with manual checks against real provider APIs.

## License

MIT or Apache-2.0, at your option.
