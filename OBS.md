# Broadcast from OBS Studio

OBS mixes and encodes the program. Indra accepts one MPEG-TS publisher,
forwards the encoded H.264 and AAC through the peer tree, and serves HLS
on each viewer's computer. Both listeners are built into Indra.

## Start a host

Build with `cargo build --release --locked -p indra` and put
`target/release/indra` on your PATH. Run the host on the OBS computer.

```sh
indra host --key-file "$HOME/.indra/host.key" --listen srt://127.0.0.1:9000 --fps 30 --capacity 2
```

Wait for the `publisher` address and `host ticket`. Keep the terminal open
and the key file private. Use the same file on subsequent runs to keep
your host identity. The ticket is for viewers. OBS uses the publisher URL.

## Configure OBS

1. In **Settings → Stream**, choose **Custom** and set **Server** to
   `srt://127.0.0.1:9000`. Leave the stream key blank. OBS acts as the
   [SRT caller](https://obsproject.com/kb/srt-protocol-streaming-guide).
2. In **Settings → Video**, set the output size and integer frame rate.
   Use the same frame rate as the host's `--fps`.
3. In **Settings → Output**, choose **Advanced** and set the streaming
   encoder, keyframe interval and audio track. Start with either preset below.
4. Click **Start Streaming**. Leave the host running when you stop OBS.
   Clicking **Start Streaming** again starts a new media epoch on the same ticket.

| Setting | Lower upload | Full HD |
| --- | --- | --- |
| Output size | 1280 × 720 | 1920 × 1080 |
| Frame rate | 30 fps | 30 fps |
| Encoder | x264 or hardware H.264 | x264 or hardware H.264 |
| Rate control | CBR, 2,500 kbps | CBR, 4,500 kbps |
| Keyframe interval | 1 second | 1 second |
| B-frames | 0 | 0 |
| Color format | NV12, 8-bit 4:2:0 | NV12, 8-bit 4:2:0 |
| Audio | AAC-LC, 48 kHz stereo, 128 kbps | AAC-LC, 48 kHz stereo, 160 kbps |

**Set B-frames to zero.** For x264 use `bframes=0` in the x264 options.
For hardware encoders use the B-frames control if available. Indra assumes
presentation and decode order match. Use one audio track or video alone.
HEVC, AV1 and Opus are outside the supported ingest formats.

Each direct child receives the full stream. Two children at the Full HD
preset need roughly 9.32 Mbps upstream plus transport overhead. Reduce
`--capacity` or the encoding bitrate if upload bandwidth is limited.
Use `--upload-kbps 12000` to set a budget of 12 Mbit/s for new connections.
Indra reserves 15% for overhead. A higher bit rate does not disconnect existing viewers.

## Watch and verify

On a second terminal or another computer, substitute the printed host ticket.

```sh
indra watch --ticket '<host ticket>'
```

For shorter playback delay, use `indra watch --ticket '<host ticket>' --low-latency`.
Keep the keyframe interval at one second for OBS. A new watcher must wait
for a keyframe. Indra cannot change the keyframe interval of encoded video.
At 30 fps, the watcher can send the first fragment after three frame intervals.
For an external Low-Latency HLS player, add `live.m3u8` to the playback URL.

The watcher opens its local player. For VLC or mpv, append `stream.m3u8`
to the printed playback URL, usually `http://127.0.0.1:8800/stream.m3u8`.
Allow time for keyframes and playlist buffering. The playlist returns HTTP
503 until the first segment is complete. Adding audio after video can cause
a brief resubscription as the codec configuration changes.

For a LAN-only session, add `--relay-mode disabled` to **both** commands.
This controls the peer network independently of the OBS publisher URL.

## TCP alternative

For a local TCP encoder use the following host command and set the encoder's
destination to `tcp://127.0.0.1:9000`. Select MPEG-TS if asked for a container.
Use SRT if your OBS build does not offer TCP in the custom streaming output.

```sh
indra host --key-file "$HOME/.indra/host.key" --listen tcp://127.0.0.1:9000 --fps 30 --capacity 2
```

The listener accepts a numeric IP and port. Use a loopback address for
same-machine publishing. These listeners have no publisher authentication
or passphrase configured. Only bind to a LAN address on a trusted network.
Use UDP for SRT and TCP for the TCP listener. Use a single transport per host.
The `--listen` and `--source` options are mutually exclusive.

## Troubleshooting

- **Connection refused or rejected** — Check the host is running, the scheme
  and port match, and another encoder isn't occupying the slot.
- **Publisher disconnects after ten seconds** — Indra requires configured
  H.264 video. Check the encoder, container and video track. A stalled
  publisher loses its slot even if audio or other bytes keep arriving.
- **No picture after a restart** — Wait for the watcher to reconnect and
  receive a keyframe. Reload the local player if the browser stopped retrying.
- **No sound** — Check the chosen OBS audio track and unmute the player.

## Monitor the broadcast

Add `--dashboard-port 8801` to the host command, then open
`http://127.0.0.1:8801/` on the host. Use port `0` to pick an available
port and read the printed `dashboard` URL. The dashboard is off by default
and binds only to IPv4 loopback. Its read-only JSON endpoint is `/api/status`.

The monitor samples encoded media payloads once per second. Bitrate excludes
transport overhead and counts each frame once, regardless of fan-out. A
direct registration can still be waiting for stream metadata. Other routes
are estimates from recent gossip, limited to 2,048 reported peers. These
figures describe the observed tree and cannot provide an exact viewer count.

## Automated broadcast check

Run from the repository root with Python 3.9+, FFmpeg, and ffprobe on your PATH.
FFmpeg needs AAC, SRT, and either libx264 or libopenh264.

```sh
cargo build --locked -p indra
python3 scripts/test-broadcast.py target/debug/indra
python3 scripts/test-broadcast.py target/debug/indra --low-latency
```

The test starts relay-disabled hosts and watchers with temporary identities
and automatically assigned ports. It generates a test pattern and stereo
audio, verifies the dashboard and decodes the watcher's HLS output, then
restarts the encoder and checks for a fresh epoch on the same host and
watcher. It runs once per transport. No camera or OBS installation is needed.
The second command also checks the partial segments and playlist updates.
