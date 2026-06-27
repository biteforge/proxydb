# ProxyDB

ProxyDB is a small Rust service for managing SQLite-backed tenant databases through a network API. It is intended for local development and lightweight internal deployments where each tenant maps to its own SQLite file under `./data`.

## What It Is

The server exposes a tarpc-based RPC interface over TCP on port `8000`. The current implementation accepts a tenant ID and SQL string, opens or reuses the matching SQLite database file, and executes the query against that tenant's database.

The repository includes:

- `src/main.rs` for the server binary
- `sample/client/client.rs` for a simple client example
- `Dockerfile` for container builds
- `podman-compose.yml` for local containerized development

## How To Use It

### Build and run locally

```bash
cargo build --release --bin proxydb-server
./target/release/proxydb-server
```

The server listens on `127.0.0.1:8000` and uses `./data` for tenant database files.

### Run with Podman

Build the image:

```bash
podman build -t proxydb-server -f Dockerfile .
```

Run the container:

```bash
podman run --rm -p 8000:8000 -v "$PWD/data:/app/data" proxydb-server
```

### Run with podman-compose

```bash
podman-compose -f podman-compose.yml up --build
```

This uses the local Dockerfile, publishes port `8000`, and mounts `./data` into the container so database files persist across restarts.

### Client example

The sample client in `sample/client/client.rs` connects to `127.0.0.1:8000` and demonstrates query execution over tarpc.

## Contributing

1. Keep changes small and focused.
2. Update the README when the runtime, ports, or storage layout changes.
3. Prefer Podman-friendly container instructions, since Podman is the supported local container workflow here.
4. Run `cargo build --release --bin proxydb-server` or `podman build -f Dockerfile .` before opening a change that affects runtime behavior.

If you add new commands or data flow, include a short example in `sample/client/client.rs` or add a note here so the usage stays discoverable.

## License

Private. All rights reserved unless the repository owner states otherwise.

