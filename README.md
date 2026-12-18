# Pimote-Go

A Go implementation of the [Pimote](https://github.com/alennartz/pimote) server for accessing Pi coding agent sessions over HTTP/WebSocket.

## Build

```sh
go build -o pimote ./cmd/pimote
```

Requires Go 1.24+ and the `pi` coding-agent binary on `PATH` (or configured via `PIMOTE_PI_BINARY` / config).

## Usage

```sh
./pimote init --root ~/projects --port 3001   # write config file
./pimote start --config ~/.config/pimote/config.json
./pimote --root ~/projects --port 3001        # run directly
```

The WebSocket endpoint is `/ws?user=<name>&clientId=<id>`. HTTP endpoints:

- `GET /health` → `{"status":"ok"}`
- `POST /api/images` → upload content-addressed image, `GET /i/<sha256>` / `GET /api/images/file?url=/i/<sha256>`
- `GET /api/vapid-key` → push public key (empty when push is unconfigured)

Set `PIMOTE_STATIC_DIR` to serve a built Pimote web client (including SPA fallback).

## Configuration

`config.json` supports `roots`, `port`, `appName`, `defaultTheme`, `idleTimeout`, `bufferSize`, `managerRoot`, and `vapidPublicKey`. Environment variables include `PORT`, `PIMOTE_CONFIG`, `PIMOTE_ROOTS`, `PIMOTE_STATIC_DIR`, `PIMOTE_PI_BINARY`.

Sessions are written in Pi's native JSONL format under `~/.pi/agent/sessions/`, so sessions can be shared with the Pi CLI. Each live session runs a `pi --mode rpc` child process; Pimote-specific commands not exposed by Pi RPC (`navigate_tree`, `set_tree_label`) are handled through a bundled Pi extension bridge.

## Implemented protocol surface

Workspace discovery/listing/creation, session listing/open/close/detach/archive/delete/rename/view, live prompt/steer/follow-up/abort, bash, model/thinking/compaction controls, session state/messages/stats/meta/commands, tree inspection/navigation/fork, transcript windows/content, windowed transcript sync, reconnect cursor replay and full resync, file read/write and instruction variants, persona workspaces, launcher search, users/invitees, image registry/HTTP.

Unsupported optional integrations return explicit errors (hubs, apps gateway, login providers, voice calls, subagents, theme preferences).

## Test

```sh
go test ./...
go vet ./...
```
