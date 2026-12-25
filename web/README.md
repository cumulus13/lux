# lux web

A multi-user control panel for [lux](https://github.com/iawia002/lux): queue, live progress, stream inspection, cancel/retry, history, file downloads, dark/light theme. original source code can be found at: [cumulus13](https://github.com/cumulus13/lux-panel)

## Requirements
- Go 1.22 or newer
- The `lux` binary, plus `ffmpeg` for sources that need merging

## Quick start
```sh
go build -o lux .
go build -o lux-web ./web
./lux-web -lux ./lux
```
Open http://127.0.0.1:8080.

## Features
Speed graph, batch add, scheduled start, pause/resume, queue priority, automatic retries, time rules, per-user isolation, internal address guard, dark/light theme.

## Configuration
Flags: `-addr`, `-lux`, `-dir`, `-state` (`lux-panel.json`), `-cookie`, `-name`, `-threads`, `-users`.

`LUX_WEB_TOKEN` sets the admin token. Extra users go in a `-users` file: `{"long-random-token":"alice"}`. Users see only their own jobs and files. Concurrency, retries, time rules and the address guard are on the Settings page.

Without any token the panel serves `localhost` only. For production, use an HTTPS reverse proxy.

## API
Send `Authorization: Bearer <token>`; POST also needs `X-Lux: 1`. `GET /healthz`, `GET /api/state`, `POST /api/jobs`, `POST /api/info`, `POST /api/settings`, `POST /api/jobs/{id}/{pause,resume,cancel,top,remove}`, `GET /files/{id}/{name}`.

## Releases
Push a `v*` tag to build and publish `lux` and `lux-web` with checksums.

## Limits
- Time rules limit concurrency, not bandwidth.
- Resume depends on lux and the source server.
- The address guard does not cover redirects; add an egress firewall for untrusted users.
- State is a JSON file, so run one panel process per state file.
