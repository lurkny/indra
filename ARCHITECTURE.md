# Indra architecture

## Overview

Indra distributes live video and optional audio through a tree of nodes.
The **host** supplies the stream at the root of the tree.
Each **watcher** receives the stream from one parent and can forward it to its children.
Thus, more watchers can join after the host reaches its limit for direct children.

Each watcher selects its own parent.
Nodes use gossip to report their position in the tree and the number of children they can accept.
A child opens a QUIC connection to its parent to receive media.
Gossip carries no media.

The solid arrows show the direction of media transfer.
The dashed arrow shows an alternative path.

```mermaid
flowchart TD
    H["Host"] --> A["Watcher A"]
    H --> B["Watcher B"]
    A --> C["Watcher C"]
    B -.-> C
    C --> D["Watcher D"]
```

If A stops, C can request the stream from B.
If B supplies the same session, D can keep its subscription to C.
Only C needs a new parent.

## Code map

The Cargo workspace contains one executable and two libraries.
The executable `indra` depends on `indra-core` and `indra-dashboard`.
The libraries have no dependency on each other.
File names in each section refer to the `src` directory of that crate.

### `crates/indra-core` — Protocol and parent selection

`control.rs` defines the gossip topic and the messages `Announce` and `ParentDown`.
The host identity determines the topic.
`stream.rs` defines the format of subscription requests, session descriptions, and media frames.

In `tree.rs`, `CandidateTable` stores the reports from possible parents.
It rejects a route if the reports show a cycle.
It uses tree depth, available capacity, and local path measurements to select a parent.

**Invariant.** This crate opens no connections and starts no tasks.
The caller supplies the reports, times, and path measurements.
Tests can therefore check parent selection without a network.

### `crates/indra` — Node operation

In `main.rs`, `run_host` and `run_watcher` start the Tokio tasks for each type of node.
Both use `start_protocols` to register the gossip, media, and ping protocols on one iroh endpoint.
The host prints a ticket that contains its identity and addresses.
The watcher uses this ticket to join the gossip topic and identify the root.

#### Host input

The host uses `FrameSource` in `source.rs` for test data and H.264 files.
For standard input and network input, `Ingest` in `ingest.rs` assembles frames from successive blocks of data.
`ts.rs` separates video and audio from an MPEG transport stream.
`annexb.rs` identifies the boundaries of H.264 pictures.

`publisher.rs` accepts one network encoder at a time over TCP or SRT.
The `configure` method consumes a `Publisher<AwaitingConfig<R>>`.
It can return a `Publisher<Streaming<R>>` only after it receives video with valid codec settings.
Only this type has a `run` method.

#### Watcher connections

The `TreeNode` task in `tree.rs` owns the current parent and any pending subscription.
By default, the watcher first tries the host.
If the host has no capacity, `TreeNode` uses the rules in `indra-core` to select another parent.
`NetworkPaths` in `network.rs` supplies measurements from existing connections.
If the operator specifies a fixed parent, the watcher retries only that parent.

#### Media distribution

Each node has a `Distributor` in `data_plane.rs`.
It keeps the current session and the list of direct children.
On the host, the distributor converts each frame to the wire format once for all children.
On a watcher, `run_upstream` sends the original frame bytes to the distributor.

The child sends a `Subscribe` request on one QUIC stream.
If the parent accepts the request, it opens a second stream.
The parent sends the `StreamSession` description and then a sequence of `Frame` values.
For H.264 video, the session description gives the child the codec settings before the first frame.

**Invariant.** A gossip announcement does not reserve a child slot.
An announcement can be out of date when a request arrives.
The distributor checks capacity when it registers the child.
When the subscription ends, `ChildRegistration` releases the slot.

#### Local playback

In `web.rs`, `run_segmenter` receives frames from the distributor.
`fmp4.rs` puts the encoded video and audio into MP4 fragments.
`LiveState` keeps recent media for the local HTTP server.
The browser player in `player.html` can use HTTP Live Streaming (HLS) or Media Source Extensions.
`web/llhls.rs` supplies the low-latency HLS playlist and partial segments.

**Invariant.** A child receives frames directly from the distributor.
A watcher can operate without the segmenter, the HTTP server, or a browser.

### `crates/indra-dashboard` — Host monitor

`Dashboard` in `lib.rs` calculates media rates and stores peer reports.
It serves `dashboard.html` at `/` and status data at `/api/status`.

The adapter in `crates/indra/src/telemetry.rs` converts announcements and frame sizes into dashboard inputs.
For each status request, the adapter supplies a new `HostStatus`.
The distributor supplies the list of direct children.
Peer reports describe the rest of the tree.

**Invariant.** The dashboard has no dependency on iroh or the Indra protocol.
It cannot change the tree.

## Cross-cutting concerns

### Session identity and playback

The root and the epoch identify a session.
The root is the endpoint identifier of the host.
The host assigns a number called an **epoch** to each new session.
The host starts a new epoch when the encoder reconnects or the codec settings change.
The distributor ends subscriptions for the previous epoch.

A change of parent within the same epoch preserves the playback timeline.
A gap in the frame sequence or a clock reset can interrupt playback.
In that case, `LiveState` discards incomplete media and waits for the next video keyframe.

### Parent changes

A watcher can test another parent while the current parent still supplies frames.
If the connection stays open but video stops, the watcher can try a backup.
The watcher must receive a video frame from the backup before it changes to that parent.

`Upstream::prepare` checks that the new parent supplies the same codec settings for the same epoch.
If the check fails, the current parent stays active.
If the check succeeds, the method returns a `PreparedUpstream` for the local distributor.

**Invariant.** Only one upstream task can supply frames to a watcher at a time.
`Parent::activate` stops the previous task and waits for it to finish before it starts the new task.

### Slow receivers

The distributor uses a broadcast channel with a fixed capacity.
Each child has a separate receiver.
If the channel discards a frame before a receiver reads it, the distributor ends the subscription for that child.
A slow dashboard skips samples.
Other receivers continue to receive frames.

### Tests

The tests in `indra-core` check the protocol and the selection rules.
`crates/indra-dashboard/tests/dashboard.rs` checks the HTTP interface without a network listener.
`scripts/test-tree.sh` starts several nodes to check automatic parent selection.
`scripts/test-broadcast.py` checks encoder reconnection, dashboard status, and playback with the same watcher.
