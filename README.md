# OpenBindings AsyncAPI Client

A document-driven AsyncAPI 2.x/3.x client for invoking brownfield event APIs directly from their AsyncAPI documents.

The client does not generate source code and does not require an OpenBindings Interface (OBI). Load a document, select an authored operation, then publish or subscribe. This client's contract deliberately follows the artifact and incorporated AsyncAPI/protocol-binding rules for server and address resolution, protocol bindings, message selection, content type, security placement, replies, and lifecycle behavior.

Its public API is intentionally AsyncAPI-native; protocol abstraction belongs in an adapter above it.

> Status: Rust is the main line of development, with one engine exposing Rust
> and TypeScript APIs. See [`rust/client`](rust/client/README.md), the
> [`packages/client`](packages/client/README.md) facade, and the
> [paused development checkpoint](docs/rust-development.md).
> The current implementation includes native 2.6/3.0/3.1 JSON/YAML inspection,
> binary/JSON/text MQTT 3.1.1 QoS 0/1/2 and WebSocket sessions, explicit native
> TLS, selected authentication, and exact correlation-expression inspection.
> Browser/Worker paths and direct Rust/Wasm composition are in development;
> an intermittent Worker transport failure remains unresolved.
>
> This is an unpublished development implementation. Source landing does not
> establish complete version/protocol support, product maturity, or release
> readiness.

## Scope boundary

The client is an invocation runtime, not an AsyncAPI code generator, broker,
server framework, documentation renderer, or workflow engine. Protocols not
covered by a built-in or installed driver remain explicit execution gaps
rather than guessed implementations.

See the [Rust development checkpoint](docs/rust-development.md), the
[preparation contract](docs/preparation.md) and the
[fidelity contract](docs/fidelity-contract.md).

## Development

Use Rust 1.99.0. The commands, the TypeScript preview build and the host
qualification steps are in the [development checkpoint](docs/rust-development.md).
CI (`.github/workflows/rust.yml`) runs formatting, tests and Clippy on Linux and
macOS, plus the Wasm build and host fixtures; its `ci` job is the required result.

## License

Apache-2.0.
