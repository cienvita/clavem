# clavem-core

The library behind [clavem](https://github.com/cienvita/clavem), an AI API
gateway. It routes requests to providers, swaps in the real credential,
forwards the request, and reads token usage off the response.

To run the gateway, use the `clavem` crate. Use this one to embed the proxy
in your own program: implement `hooks::Hooks` to decide who may call, which
upstream credential a request uses, and what happens to the usage figures,
and pass it to `proxy::AppState::with_hooks`. `tests/hooks.rs` is a small
worked example.

The interface is not stable yet.

## License

MIT or Apache-2.0, at your option.
