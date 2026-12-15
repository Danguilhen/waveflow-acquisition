# waveflow-acquisition

WaveFlow acquisition worker: an opt-in RFC-033 external worker that searches
indexers, downloads through a WireGuard kill switch, converts the result, and
delivers it to a WaveFlow library through the server's upload sessions.

## What it is

A Rust worker that runs beside [WaveFlow Server](https://github.com/InstaZDLL/waveflow-server).
WaveFlow owns the acquisition queue, the client API, the catalogue and the
library. This worker claims an `acquire.release` job, finds the frozen edition,
hands it to rqbit (or Soulseek through slskd), converts the finished files to
the quality the approver chose, and uploads them through the server's
attempt-bound upload sessions. It never serves HTTP and never writes into a
library path. It is designed to run over a WireGuard tunnel with a per-UID kill
switch so nothing leaks outside the tunnel.

## Features

- **RFC-033 worker client** — registers with a `wfw_` token, says `hello`,
  claims `acquire.release` jobs, heartbeats with phase and bytes, delivers
  manifests, and reports `succeeded`, `not_found` or `failed`.
- **Search and metadata stay on the server** — the worker has no inbound API.
  MusicBrainz search, editions, request screens and covers are the server's.
- **Quality from the job** — the server freezes `quality` (`source`, `flac`,
  `mp3-320` or `opus-160`) into each approved job; the approver chooses it.
- **rqbit integration** — torrent downloading handled by
  [rqbit](https://github.com/rqbit/rqbit), exposed through its HTTP API.
- **Soulseek** — optional, through a local slskd.
- **WireGuard + kill switch** — all acquisition traffic is forced through a
  WireGuard interface; the kill switch drops anything that tries to leave via
  another interface.
- **BLAKE3 delivery** — imported files are hashed, offered, uploaded in chunks,
  and named by their track's MusicBrainz identifier in the job manifest.

## Running

The worker needs a registered worker token and a server URL:

```bash
waveflow-acquisition \
  --server-url http://127.0.0.1:4533 \
  --worker-token-file /run/secrets/waveflow/acquisition-worker-token \
  --rqbit-url http://127.0.0.1:3030 \
  --data-dir /data/waveflow-acquisition \
  --soulseek-url http://127.0.0.1:5030
```

On WaveFlow Server, enable workers and register the worker once:

```bash
WAVEFLOW_WORKERS=true
WAVEFLOW_ACQUISITION_QUALITY=opus-160   # default; approvers may override per job
```

1. As an administrator, register a worker in Settings › Administration ›
   Workers or with `POST /api/v2/admin/workers`, and store the returned `wfw_`
   secret in the worker token file.
2. As a library owner or manager, in Maintenance › Requests grant the worker
   "Fetch albums and other releases" and "Deliver files to this library", set
   the release policy to `manual` (or `auto` when the request names its
   edition), and make the library accept uploads.
3. Start the worker. It retries `hello` until the server is ready.

The worker needs `ffmpeg`, `ffprobe`, `clamdscan` (or ClamAV's scanner) and
`flac`/`lame`/`opus` encoders as configured on the host, plus rqbit and
optionally slskd. It keeps its downloads and per-attempt staging under
`--data-dir/jobs/`; nothing is delivered if the server ends the attempt.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
