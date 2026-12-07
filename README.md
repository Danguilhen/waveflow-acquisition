# waveflow-acquisition

WaveFlow acquisition sidecar: an opt-in worker that searches indexers and
torrents, downloads through a WireGuard kill switch, converts the result, and
files it into a WaveFlow library.

## What it is

A Rust service that runs beside WaveFlow Server. WaveFlow owns the acquisition
API and the request queue; this worker claims an approved job, finds the
release, hands it to rqbit (or Soulseek through slskd), imports the finished
files, and reports what it filed. It is designed to run over a WireGuard tunnel
with a per-UID kill switch so nothing leaks outside the tunnel.

## Features

- **Worker for WaveFlow's queue** — claims approved requests with a worker
  token, heartbeats, and reports `acquiring`, `importing`, `completed`,
  `not_found` or `failed`.
- **Search and release metadata** — the WaveFlow server calls the worker's
  `/search`, `/release` and `/cover` routes with the same token; the browser
  never talks to the sidecar.
- **rqbit integration** — torrent downloading handled by
  [rqbit](https://github.com/rqbit/rqbit), exposed through its HTTP API.
- **Soulseek** — optional, through a local slskd.
- **WireGuard + kill switch** — all acquisition traffic is forced through a
  WireGuard interface; the kill switch drops anything that tries to leave via
  another interface.
- **Opt-in** — disabled by default; enable via the NixOS module option.

## Repository layout

```
sidecar/          Rust HTTP service: worker, search, rqbit and slskd clients
nix/module.nix    NixOS module: systemd units, WireGuard, kill switch
```

## Running

The sidecar is a NixOS module. Add it to your configuration:

```nix
interlock.waveflow-acquisition = {
  enable = true;
  dataDir = "/data/waveflow-acquisition";
  # The token WaveFlow uses for search and for the worker handshake:
  waveflowTokenFile = config.interlock.sops.secret."waveflow/acquisition-worker-token".result.path;
  # WireGuard settings (required when using the tunnel):
  wireguardPrivateKeyFile = config.interlock.sops.secret."waveflow-acquisition/wireguard-private-key".result.path;
  wireguardPublicKey = "...";
  wireguardEndpoint = "vpn.example.org:51820";
};
```

The WaveFlow server needs the same token and the worker's loopback origin:

```bash
WAVEFLOW_ACQUISITION_ENABLED=true
WAVEFLOW_ACQUISITION_WORKER_URL=http://127.0.0.1:7779
WAVEFLOW_ACQUISITION_WORKER_TOKEN_FILE=/run/secrets/waveflow-acquisition-worker-token
```

There is no ask UI: clients search and request through WaveFlow's
`/api/v2/acquisition/*` routes, and the sidecar only serves its worker
protocol on loopback.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).

## Upstream integration

The `wanted`/`acquisition` API this repository's README used to describe as a
long-term goal is now on WaveFlow Server's side: the server owns the queue and
the client API, and this repository is the worker that claims and executes it.
