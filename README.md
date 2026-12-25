# Indra

Indra sends live video over a peer-to-peer network. One **host** sends the
stream to **watchers**. Each watcher can forward the stream to other watchers.
This reduces the number of connections that the host needs.

Indra uses iroh to send H.264 video and optional AAC-LC audio over QUIC.
Each viewer runs `indra watch` on the same computer as the player.
The watcher supplies the video and audio to the player through HTTP Live
Streaming (HLS).

## Build Indra

Use Rust 1.98 or later with Cargo. The examples use a POSIX shell.
Run the commands from the root directory of this repository.

```sh
cargo build --locked -p indra
```

The examples use `target/debug/indra`. To build `target/release/indra`,
add `--release` to the build command.

## Play a test pattern

This test uses two terminals on one computer. The host repeats a short
H.264 video without audio. Use FFmpeg with an H.264 encoder to create the file.

```sh
ffmpeg -f lavfi -i testsrc2=size=640x360:rate=30 \
  -t 4 -c:v h264 -pix_fmt yuv420p -g 30 -bf 0 -f h264 target/clip.h264
```

**Keep the host key private.** Indra creates the key on the first run.
Keep it outside the repository. Anyone with a copy can use the same host identity.

1. In the first terminal, start the host.

   ```sh
   ./target/debug/indra host --key-file "$HOME/.indra/host.key" \
     --source target/clip.h264 --fps 30 --relay-mode disabled --dashboard-port 0
   ```

2. Copy the value after `host ticket:`. Keep the first terminal open.
3. Replace `HOST_TICKET` in the next command with the value from step 2.
4. In the second terminal, start the watcher.

   ```sh
   ./target/debug/indra watch --ticket 'HOST_TICKET' --relay-mode disabled
   ```

5. Wait a few seconds for the video to start in the browser.
   If the browser does not open, open the URL after `playback:`.
6. Open the `dashboard:` URL that the host shows in the first terminal.
   The dashboard shows the bit rate and the connections to the host.
7. To stop the test, press **Ctrl+C** in each terminal.

## Broadcast from OBS Studio

The host accepts one encoder at a time. The SRT and TCP listeners do not
authenticate the encoder. This example uses `127.0.0.1` so that only a
local encoder can connect.

1. On the computer with OBS Studio, start the host.

   ```sh
   ./target/debug/indra host --key-file "$HOME/.indra/host.key" \
     --listen srt://127.0.0.1:9000 --fps 30 --capacity 2
   ```

2. In OBS Studio, use the settings in the table. See the [OBS guide](OBS.md)
   for the full procedure.

   | Setting | Value |
   | --- | --- |
   | Stream service | Custom |
   | Server | The URL after `publisher:` |
   | Stream key | Leave this field blank. |
   | Video encoder | H.264 |
   | Frame rate | 30 frames per second |
   | B-frames | 0 |
   | Keyframe interval | 1 second |
   | Audio (optional) | One AAC-LC track |

3. Select **Start Streaming**.
4. Give each viewer the value after `host ticket:`.
5. On each viewer computer, replace `HOST_TICKET` in the next command with this value.
6. Start the watcher.

   ```sh
   ./target/debug/indra watch --ticket 'HOST_TICKET'
   ```

If the host stays active when you restart OBS Studio, the host ticket stays valid.

## Host inputs

Do not use `--source` and `--listen` together. Set `--fps` to the frame rate
of the source. The range is 1 to 240 frames per second. The default is 30.

| Input option | Function |
| --- | --- |
| `--source target/clip.h264` | The host reads a raw H.264 Annex B file repeatedly. |
| `--source -` | The host reads H.264 Annex B or MPEG-TS from standard input. The source controls the data rate. |
| `--listen srt://127.0.0.1:9000` | The host receives MPEG-TS from an SRT caller. |
| `--listen tcp://127.0.0.1:9000` | The host receives MPEG-TS over TCP. |
| No input option | The host sends test data. The player cannot show video from this data. |

For MPEG-TS, use H.264 video with a maximum of one AAC-LC audio track.
Indra does not support B-frames.

## Peer connections

The host and the watchers form a tree. Each watcher receives the stream from
one parent. By default, the watcher tries the host first. If the host is at
capacity or the connection fails, the watcher looks for another parent.

Each parent sends a full copy of the stream to each direct child.
For a 4 Mbit/s stream and two children, the parent needs 8 Mbit/s of upload
capacity plus network overhead.

| Option | Function |
| --- | --- |
| `--capacity N` | Set the maximum number of direct children. The default is 8 for a host and 4 for a watcher. To receive only, use `--capacity 0` on a watcher. |
| `--upload-kbps N` | Give the host or watcher an upload budget in kbit/s. Indra uses the measured stream rate to limit new connections. |
| `--relay-mode disabled` | To disable iroh relays, use this option on the host and all watchers. |
| `--parent-ticket TICKET` | To select a fixed parent, use its `watch ticket:` value. Keep the host ticket in `--ticket`. The watcher cannot select a different parent. |
| `--forward-only` | Forward the stream without a local player or HTTP server. Use this option on a watcher. |

With an upload budget, Indra initially permits one child if capacity is available.
Every two seconds, Indra calculates how many copies fit in 85% of the budget.
Existing connections stay active if the stream rate increases.
The budget does not set a hard limit on network traffic.

## Reduce playback delay

For the local example, use this command in the second terminal.
Replace `HOST_TICKET` with the ticket from the host.

```sh
./target/debug/indra watch --ticket 'HOST_TICKET' --relay-mode disabled --low-latency
```

The watcher sends short video fragments to the browser. At 30 frames per
second, each fragment usually contains three frames. The player uses Media
Source Extensions if the browser supports the stream. Otherwise, it uses HLS.

For a Low-Latency HLS player, add `live.m3u8` to the playback URL.
The standard playlist at `stream.m3u8` stays available.
The `--forward-only` option excludes `--low-latency` and `--port`.

## Local playback and dashboard

The player and the dashboard listen only on `127.0.0.1`.

- The watcher uses port `8800` by default. If the port is in use, the watcher
  selects a free port. Use `--port` to specify a different port.
- For standard HLS, the browser player loads hls.js from jsDelivr. If the browser has native
  HLS support, it can play the stream without hls.js.
- For VLC or mpv, start the watcher with `--no-open`.
  Add `stream.m3u8` to the playback URL.
  The default URL is `http://127.0.0.1:8800/stream.m3u8`.
- The watcher returns HTTP 503 until the first video segment is complete.
  If playback does not start, reload the page after a few seconds.
- The host dashboard is off by default. Use `--dashboard-port 0` to select
  a free port. The dashboard also supplies JSON data at `/api/status`.

## Crates and tests

The [indra crate](crates/indra) contains the host and watcher.
The [indra-core crate](crates/indra-core) defines the protocol and the rules
for parent selection. The [indra-dashboard crate](crates/indra-dashboard)
provides the optional host dashboard. See [Architecture](ARCHITECTURE.md)
for the code map and the data flow.

Run the workspace tests with Cargo.

```sh
cargo test --workspace --all-features --locked
```

The [tree test](scripts/test-tree.sh) starts a host and four watchers.
It checks parent selection when the host reaches its capacity.
The test uses two forwarding peers and two low-latency players. It disables relays.
By default, FFmpeg creates a temporary H.264 file. To use an existing file
without FFmpeg, pass its path as the first argument to the script.

```sh
bash scripts/test-tree.sh
```

The [broadcast test](scripts/test-broadcast.py) checks TCP and SRT playback
before and after an encoder restart. It requires Python 3.9 or later,
ffprobe, and FFmpeg with AAC, SRT, and either libx264 or libopenh264.

```sh
cargo build --locked -p indra
python3 scripts/test-broadcast.py target/debug/indra
python3 scripts/test-broadcast.py target/debug/indra --low-latency
```

## License

You can use Indra under either the [MIT License](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE), at your option.
