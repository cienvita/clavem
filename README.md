# clavem

[![stability: experimental](https://img.shields.io/badge/stability-experimental-orange)](https://github.com/cienvita/.github/blob/main/STABILITY.md)
[![crates.io](https://img.shields.io/crates/v/clavem.svg)](https://crates.io/crates/clavem)
[![license](https://img.shields.io/crates/l/clavem.svg)](#license)

> **Experimental.** This project is an experiment. Do not rely on it in
> production or for any other work that matters: it may have serious bugs
> and can change in incompatible ways at any time. See the
> [stability stages](https://github.com/cienvita/.github/blob/main/STABILITY.md).

An AI API gateway. Clients point their existing SDK at clavem, clavem holds
the real provider credentials, forwards the request unchanged, and records
token usage on the way back.

There is no format translation between providers: each client speaks its
provider's native wire format, so only `base_url` changes.

Early. Routing and usage accounting work. Usage totals are kept in memory.

## Install

```sh
cargo install clavem
```

Or build a checkout with `cargo build --release`.

## Configure

Copy [`clavem.example.toml`](https://github.com/cienvita/clavem/blob/main/clavem.example.toml) to `~/.config/clavem/clavem.toml` and edit it.
Each `[[provider]]` block is one upstream instance:

```toml
[[provider]]
name = "anthropic"
kind = "anthropic"
base_url = "https://api.anthropic.com"
key_file = "~/.config/clavem/anthropic.key"
```

`name` is the path prefix clients use. `kind` selects the wire dialect and
decides which header carries the credential:

| kind | credential header | for |
|---|---|---|
| `anthropic` | `x-api-key` | the Anthropic API |
| `xai` | `Authorization: Bearer` | the xAI API |
| `azure` | `api-key` | Azure OpenAI |
| `bedrock` | `Authorization: Bearer` | Amazon Bedrock, with a Bedrock API key |
| `openai` | `Authorization: Bearer` | OpenAI, and any service with an OpenAI-compatible API |
| `typesafe` | `Authorization: Bearer` | TypeSafe's decision model API |
| `tavily` | `Authorization: Bearer` | the Tavily search API |

Credentials are read from a file per instance, one line, key only.

The same kind can appear more than once under different names, which is how
you configure two Anthropic orgs or one Azure resource per region.

## Run

```sh
clavem --config ~/.config/clavem/clavem.toml
```

The first path segment picks the provider and the rest of the path is
forwarded verbatim, so `POST /anthropic/v1/messages` becomes
`POST https://api.anthropic.com/v1/messages`.

```python
from anthropic import Anthropic

# The gateway substitutes the real key, so any non-empty value works here.
client = Anthropic(api_key="proxied", base_url="http://127.0.0.1:4567/anthropic")
```

Usage is logged per request and totalled per provider and model, printed on
graceful shutdown. Totals are in memory only and are lost on restart.

Metered: Anthropic Messages on `anthropic`; Chat Completions and the
Responses API on `xai`, `azure` and `openai`; Converse, InvokeModel, their
streaming forms and Chat Completions on `bedrock`; decisions
(`v1/systemone`) on `typesafe`; search, extract, crawl and map on `tavily`,
in credits. Other paths are forwarded and logged without usage. Cached prompt tokens are counted as cache reads, not
as input, for every provider.

Bedrock responses do not name the model the request asked for, so its
usage is recorded under the model id in the request path.

A streamed Chat Completions response only reports usage when the request
sets `stream_options.include_usage`. If a client leaves it out, clavem adds
it on the way up and removes the extra usage chunk on the way back, so the
client sees the stream it asked for. Set `stream_usage = false` on a
provider whose upstream rejects the field (Azure API versions before
`2024-09-01-preview`); its streamed requests are then recorded as partial,
with output tokens as a lower bound.

Tavily likewise reports credits only when the request sets
`include_usage`, so clavem adds that too; the response then has a `usage`
object the client may not have asked for. `stream_usage = false` turns
this off as well, and Tavily requests are then not metered. These are the
only two cases where a request body is changed.

A stream that ends early, for example because the client hung up, is also
recorded as partial.

clavem does not authenticate its clients. Bind it to localhost, or put it
behind a reverse proxy that does.

## Embedding

The proxy is also a library, the `clavem-core` crate. A program that wants
to decide who may call, which upstream credential a request uses, or what
happens to the usage figures implements `clavem_core::hooks::Hooks` and
passes it to `AppState::with_hooks`. The hooks run before the request body
is read, after it is buffered, on the response headers, and once per
metered response. `crates/clavem-core/tests/hooks.rs` in the
repository is a small worked example. The interface is not stable yet.

A provider can hold several credentials, as `[[provider.credential]]`
blocks; `clavem.example.toml` shows the shape. The `clavem` binary always
uses the one named `default`.

## Tests

From a checkout of the [repository](https://github.com/cienvita/clavem):

```sh
cargo test
```

`tests/live_check.py` exercises the gateway against real provider APIs and
makes billable calls, so it is a manual check rather than part of
`cargo test`. It needs credentials in `tests/live-keys.yml`; copy
`tests/live-keys.example.yml` and fill it in.

```sh
uv run tests/live_check.py                       # start a gateway and check it
uv run tests/live_check.py --url http://...      # check one already running
```

## How it was written

Much of clavem was written by AI models, using Anthropic's Claude Code,
under human direction. A person sets the goals, makes the decisions and is
responsible for the result. It is tested with unit and integration tests,
and with manual checks against real provider APIs.

## License

MIT or Apache-2.0, at your option.
