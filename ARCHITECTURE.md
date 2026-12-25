# Indra architecture

Indra distributes one live stream through a dynamically maintained tree. All
nodes participate in a many-to-many gossip control plane, while media moves
only along parent-to-child QUIC connections. A watcher is both a client of its
parent and a server for its children.

See [Broadcast from OBS Studio](OBS.md) for the TCP and SRT listener
commands, encoder presets and playback checks.

## Runtime topology and node communication

```mermaid
flowchart LR
    input["Media input<br/>synthetic / H.264 / MPEG-TS via stdin, TCP or SRT"]
    browser["Local browser<br/>Media Source Extensions or HLS"]

    subgraph control["Control plane — iroh-gossip topic"]
        topic(("SHA-256(seed + root identity)"))
    end

    subgraph host["Host node — indra host"]
        host_ingest["Ingest<br/>publisher + ingest + source + annexb + ts"]
        host_dist["Distributor<br/>frame fan-out"]
        host_router["Iroh router<br/>gossip + stream + ping"]
        host_ingest -->|"Frame"| host_dist
        host_dist --> host_router
    end

    subgraph watcher_a["Watcher A — indra watch"]
        a_router["Iroh router<br/>gossip + stream + ping"]
        a_tree["TreeNode<br/>candidate selection + healing"]
        a_up["run_upstream<br/>decode + verify + stats"]
        a_dist["Distributor<br/>forwarding fan-out"]
        a_hls["LiveState + segmenter<br/>Annex B → fMP4/HLS"]
        a_http["Axum HTTP server<br/>player + playlist + segments"]
        a_router --> a_up
        a_up -->|"encoded frames"| a_dist
        a_dist -->|"broadcast tap"| a_hls
        a_hls --> a_http
        a_tree -->|"select / reconnect parent"| a_router
    end

    subgraph watcher_b["Watcher B — forwarding peer"]
        b_router["Iroh router"]
        b_tree["TreeNode"]
        b_up["run_upstream"]
        b_dist["Distributor"]
        b_router --> b_up --> b_dist
        b_tree -->|"select / reconnect parent"| b_router
    end

    subgraph watcher_c["Watcher C — leaf peer"]
        c_router["Iroh router"]
        c_up["run_upstream"]
        c_playback["Local HLS playback"]
        c_router --> c_up --> c_playback
    end

    input --> host_ingest

    host_router <-->|"QUIC connection<br/>child → parent: Subscribe<br/>parent → child: Frame stream"| a_router
    a_dist --> a_router
    a_router <-->|"QUIC connection<br/>Subscribe / Frames"| b_router
    b_dist --> b_router
    b_router <-->|"QUIC connection<br/>Subscribe / Frames"| c_router

    host_router <-->|"Announce"| topic
    a_router <-->|"Announce + ParentDown"| topic
    b_router <-->|"Announce + ParentDown"| topic
    c_router <-->|"Announce + ParentDown"| topic

    a_http -->|"HTTP on 127.0.0.1<br/>M3U8 + init.mp4 + M4S"| browser

    ticket["Endpoint ticket<br/>root identity + addresses"] -.->|"bootstraps gossip and initial parent"| a_router
    discovery["Address discovery<br/>ticket memory lookup + mDNS + optional relay"] -.->|"dial path"| host_router
    discovery -.->|"dial path"| a_router
    discovery -.->|"dial path"| b_router
```

The three watcher boxes illustrate roles, not a fixed three-node limit. Any
watcher with free capacity can become a parent, so the `Watcher B` pattern can
repeat to form a larger tree.

## Source modules and their interfaces

```mermaid
flowchart TB
    subgraph core["indra-core crate — shared protocol and topology rules"]
        core_control["control.rs<br/>topic derivation<br/>ControlMessage encode/decode"]
        core_stream["stream.rs<br/>STREAM_ALPN, Subscribe,<br/>Frame and StreamHeader wire formats"]
        core_tree["tree.rs<br/>CandidateTable and PathMeasurements<br/>parent selection"]
    end

    subgraph binary["indra crate — executable runtime"]
        main["main.rs<br/>CLI and host/watch orchestration<br/>Iroh endpoint + router"]
        telemetry["telemetry.rs<br/>host status, routes and frame sizes"]
        source["source.rs<br/>FrameSource + synthetic source"]
        annexb["annexb.rs<br/>H.264 parsing, AU splitting,<br/>SPS/PPS and file source"]
        ts["ts.rs<br/>MPEG-TS/PES demux<br/>ADTS/AAC splitting"]
        data["data_plane.rs<br/>Distributor + run_upstream<br/>QUIC subscribe/frame flow"]
        runtime_tree["tree.rs<br/>TreeNode announcements,<br/>selection and re-parenting"]
        paths["network.rs<br/>iroh connection statistics"]
        web["web.rs<br/>segmenter, LiveState,<br/>local HLS HTTP server"]
        fmp4["fmp4.rs<br/>Annex B → AVCC<br/>init and media segments"]
        player["player.html<br/>MSE and HLS client"]
        parts["web/llhls.rs<br/>partial segments and playlist updates"]
    end

    dashboard["indra-dashboard crate<br/>monitor page, /api/status and rate sampling"]
    main -->|"host announcements"| telemetry
    telemetry -->|"reads registrations and frames"| data
    telemetry -->|"supplies telemetry"| dashboard
    main -->|"chooses / drives"| source
    main -->|"raw H.264 ingest"| annexb
    main -->|"MPEG-TS ingest"| ts
    ts -->|"video PES"| annexb
    source -->|"Frame"| data
    annexb -->|"Frame + StreamHeader"| data
    ts -->|"AAC Frame + AudioConfig"| data

    main -->|"constructs"| data
    main -->|"constructs"| runtime_tree
    main -->|"starts"| web
    runtime_tree -->|"starts upstream / reads capacity"| data
    web -->|"subscribes to Distributor"| data
    web -->|"remuxes with"| fmp4
    web -->|"serves"| player
    web --> parts

    main --> core_control
    main --> core_stream
    runtime_tree --> core_control
    runtime_tree --> core_tree
    runtime_tree --> paths
    runtime_tree --> core_stream
    data --> core_stream
    source --> core_stream
    annexb --> core_stream
    ts --> core_stream
    web --> core_stream

    iroh["Iroh stack<br/>QUIC endpoints, gossip, tickets,<br/>mDNS, relay and ping"]
    axum["Axum<br/>loopback HTTP"]
    main --> iroh
    data --> iroh
    runtime_tree --> iroh
    web --> axum
```

## Communication sequence

```mermaid
sequenceDiagram
    participant H as Host
    participant G as Gossip topic
    participant W as Watcher
    participant C as Child watcher
    participant B as Local browser

    H->>G: Announce(depth=0, capacity, heartbeat nonce)
    W->>G: Join using host endpoint ticket
    G-->>W: Announce
    W->>H: Open QUIC connection and send Subscribe(root, epoch)
    H-->>W: Open uni stream, send StreamSession, then encoded Frames
    W->>W: Verify, collect stats, publish to Distributor
    W->>G: Announce(parent=Host, depth=1, available capacity)
    C->>W: Subscribe over QUIC
    W-->>C: Forward the same encoded Frames
    W->>W: Remux Distributor tap into fMP4 HLS segments
    B->>W: GET player, playlist, init, and media segments

    H--xW: Parent connection ends or idles
    W->>G: ParentDown(Host)
    W->>W: Rank eligible parents by path quality, depth and capacity
    W->>C: Continues serving after new upstream supplies frames
```

### Protocol summary

| Path | Transport | Direction | Payload |
| --- | --- | --- | --- |
| Control plane | `iroh-gossip` | Every node ↔ topic | `Announce` with heartbeat nonce, `ParentDown` |
| Subscription | QUIC uni stream, ALPN `/indra/stream/1` | Child → parent | 40-byte `Subscribe { root, epoch }` |
| Subscription response | QUIC uni stream, same connection | Parent → child | Bounded u32-length-prefixed postcard `StreamSession { root, epoch, header }`; header is typed codec configuration or absent for synthetic streams |
| Media data | QUIC uni stream, same connection | Parent → child | Repeated 24-byte frame headers + H.264/AAC payloads |
| Local playback | HTTP on `127.0.0.1` | Browser ↔ watcher | Player HTML, M3U8, fMP4 init segment, M4S segments |

The `/indra/stream/1` handshake is incompatible with `/indra/stream/0`; all
nodes in a tree must be upgraded together. Codec metadata is delivered directly
on every subscription, including late joins. Epoch zero in a request means
“current session”; a nonzero epoch must match. Root mismatches are rejected.
The host changes its epoch on restart or codec changes. Forwarders end old
subscriptions on an epoch change and propagate the new session after reconnecting.

## Typestate and ownership

Rust types control which operations are available during a session. Network
events and media bytes determine when a transition can happen.

| Component | Transition | Guarantee |
| --- | --- | --- |
| Publisher | `Publisher<AwaitingConfig<R>>` to `Publisher<Streaming<R>>` | Only configured video starts the streaming loop. Dropping the publisher ends its session, including on cancellation. |
| Watcher | `Subscription<Dialing>` to a completed subscription | The result stays paired with its peer and subscription kind. Canceling a wait leaves the dial in progress. |
| Forwarding | `Upstream` to `PreparedUpstream`, then `Parent<Forwarding>` | Preparation binds the distributor. The watcher stops the old task before starting its replacement. |
| Annex B | `Prefix` to `Picture` | Only a picture can emit an access unit. |
| Playback | `VideoConfig` to `ActivePlayback` at the first IDR | Resetting the timeline drops the clocks, sequence numbers and pending samples together. |

The splitter and playback use enums to hold the current typed state
between calls. The host translates its publisher state to the dashboard's
`PublisherPhase` for display.

## Host dashboard

`indra-dashboard` owns the embedded page, the Axum routes for `/` and
`/api/status`, the peer cache and the one-second rate sampler. Its inputs
are peer reports, a stream of payload sizes and a callback that returns
`HostStatus`. It builds independently of the binary, `indra-core` and iroh.

When `--dashboard-port` is set, the host adapter in `telemetry.rs` binds
a loopback listener and runs the monitor in the host task set. It reads
frame headers from a broadcast subscription, so a slow dashboard can skip
samples without delaying media. Direct child IDs, capacity and the session
epoch come from the distributor on each request. Gossip supplies the
remaining routes, which expire after the same interval as tree candidates.

## Parent selection and recovery

A watcher without a parent evaluates new announcements immediately. A rejected
subscription triggers a search for another parent. Ticket retries use a delay
of 150 ms to 2 seconds. The regular announcement interval remains five seconds.
A fixed parent disables automatic selection.

Each watcher samples existing QUIC connections. The score includes round-trip
time, relay use, loss of transmitted bytes and tree depth. With no path data,
the watcher prefers lower depth, then more free slots. An eligible grandparent
has priority after a disconnect. The optional upload budget limits new children
according to the measured bit rate. A stalled watcher advertises no free slots.

During an opportunistic switch, the watcher continues forwarding from its
current parent while it subscribes to the candidate. It rechecks the route
and validates the session before retiring the old upstream. A rejected
candidate leaves the current parent and playback intact. An accepted
subscription in the same epoch preserves the playback timeline.

The watcher also monitors the time since the last video frame. The stall
threshold depends on frame rate, round-trip time and relay use. A watcher
with a stalled parent can try a backup at the same depth. It waits for video
from the backup before the switch. If the first parent resumes delivery, the
watcher cancels the attempt.

## Local playback

The default player uses complete segments at `/stream.m3u8`. With
`--low-latency`, the watcher creates fMP4 fragments of approximately 100 ms.
The browser reads `/live.mp4` through Media Source Extensions. A new response
starts with the initialization data and replays available fragments from the
most recent keyframe in the current segment.

The Low-Latency HLS endpoint at `/live.m3u8` supports partial segments, preload
hints and blocking reloads with `_HLS_msn` and `_HLS_part`. All three endpoints
use the same fragment bytes. The watcher builds each fragment outside the
playback lock. A watcher with `--forward-only` skips the segmenter and the HTTP
server.

Playback uses source timestamps for video and the AAC sample rate as the audio
track timescale. Both tracks share the first IDR timestamp as their origin.
Missing frames or clock resets discard incomplete segments and wait for an IDR,
with an HLS discontinuity sequence change. Epochs version initialization URLs;
segment numbers remain increasing across resets. Pending media is bounded by
bytes and sample count. The supported input remains H.264 without B-frames and
AAC-LC with one 1024-sample block per ADTS frame and explicit channel configuration;
audio sample rates above 65535 Hz are rejected by the current MP4 sample entry.
