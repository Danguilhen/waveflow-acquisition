# waveflow-acquisition

WaveFlow acquisition sidecar: a self-contained, opt-in torrent acquisition service
with a local ask UI, WireGuard VPN kill switch, and rqbit integration.

## What it is

A Rust service that runs alongside WaveFlow Server and lets you search indexers
and acquire torrents through a local web UI. Designed to run over a WireGuard
tunnel with a per-UID kill switch so nothing leaks outside the tunnel.

## Features

- **Local ask UI** — search indexers and acquire torrents from a single-page
  web interface served by the sidecar itself.
- **rqbit integration** — torrent downloading handled by [rqbit](https://github.com/rqbit/rqbit),
  exposed through its HTTP API.
- **WireGuard + kill switch** — all acquisition traffic is forced through a
  WireGuard interface; the kill switch drops anything that tries to leave via
  another interface.
- **Opt-in** — disabled by default; enable via the NixOS module option.

## Repository layout

```
sidecar/          Rust HTTP service: ask UI + rqbit client
nix/module.nix    NixOS module: systemd units, WireGuard, kill switch
```

## Running

The sidecar is a NixOS module. Add it to your configuration:

```nix
interlock.waveflow-acquisition = {
  enable = true;
  dataDir = "/data/waveflow-acquisition";
  # WireGuard settings (required when using the tunnel):
  wireguardPrivateKeyFile = config.interlock.sops.secret."waveflow-acquisition/wireguard-private-key".result.path;
  wireguardPublicKey = "...";
  wireguardEndpoint = "vpn.example.org:51820";
};
```

Then open `http://localhost:7779/` for the ask UI.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).

## Upstream integration

The long-term goal is to propose a `wanted`/`acquisition` API to
[WaveFlow Server](https://github.com/InstaZDLL/waveflow-server) so the sidecar
can be driven from WaveFlow itself.
