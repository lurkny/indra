#!/usr/bin/env python3
"""Exercise both OBS transports with FFmpeg, the real CLI and a persistent watcher."""

import argparse
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def process(log, *args):
    with log.open("wb") as output:
        child = subprocess.Popen(
            args, stdout=output, stderr=subprocess.STDOUT,
            env={**os.environ, "RUST_LOG": "indra=info"},
        )
    try:
        yield child
    except Exception:
        lines = log.read_text(errors="replace").splitlines()
        print(log.name, *[line for line in lines[-16:] if "ticket:" not in line], sep="\n")
        raise
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def wait_for(description, probe, *children):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        for child in children:
            if child.poll() is not None:
                raise RuntimeError(f"{child.args[1]} exited with {child.returncode}")
        result = probe()
        if result:
            return result
        time.sleep(0.15)
    raise TimeoutError(description)


def printed(log, label, child):
    def extract():
        match = re.search(rf"^{label}: (\S+)\n", log.read_text(errors="replace"), re.MULTILINE)
        return match and match[1]

    return wait_for(label, extract, child)


def get(url):
    with urllib.request.urlopen(url, timeout=3) as response:
        return response.read()


def playlist(player, epoch):
    try:
        body = get(player + "stream.m3u8").decode()
    except urllib.error.HTTPError as error:
        if error.code == 503:
            return None  # Still waiting for a complete segment.
        raise
    if f'URI="/init/{epoch}.mp4"' not in body:
        return None  # Never count the previous broadcast's playlist.
    segments = re.findall(r"^/seg/[0-9]+\.m4s$", body, re.MULTILINE)
    return segments[-2:] if len(segments) >= 2 else None


def check_media(player, epoch, segments, target):
    parts = [f"/init/{epoch}.mp4", *segments]
    target.write_bytes(b"".join(get(player.rstrip("/") + part) for part in parts))
    streams = json.loads(subprocess.check_output([
        "ffprobe", "-v", "error", "-count_frames", "-show_entries",
        "stream=codec_name,nb_read_frames,sample_rate,channels", "-of", "json", target,
    ], timeout=10))["streams"]
    tracks = {s["codec_name"]: s for s in streams}
    assert set(tracks) == {"h264", "aac"}, tracks
    assert int(tracks["h264"]["nb_read_frames"]) >= 50, tracks
    assert int(tracks["aac"]["nb_read_frames"]) >= 60, tracks
    assert tracks["aac"]["sample_rate"] == "48000" and tracks["aac"]["channels"] == 2, tracks
    subprocess.run([
        "ffmpeg", "-v", "error", "-xerror", "-i", target, "-map", "0:v", "-map", "0:a",
        "-f", "null", "-",
    ], check=True, timeout=10)


def check_parts(player, epoch, segments):
    """Low-latency parts and full segments must contain identical media."""
    body = get(player + "live.m3u8").decode()
    assert f'URI="/init/{epoch}.mp4"' in body and "CAN-BLOCK-RELOAD=YES" in body
    parts = re.findall(r'^#EXT-X-PART:.*URI="(/part/\d+/\d+\.m4s)"', body, re.MULTILINE)
    base = player.rstrip("/")
    for segment in segments:
        number = Path(segment).stem
        urls = [p for p in parts if p.startswith(f"/part/{number}/")]
        assert len(urls) > 1, body
        assert b"".join(get(base + p) for p in urls) == get(base + segment)
    next_part = re.search(r'#EXT-X-PRELOAD-HINT:.*URI="/part/(\d+)/(\d+)\.m4s"', body)
    msn, index = next_part.groups()
    reload = get(f"{player}live.m3u8?_HLS_msn={msn}&_HLS_part={index}")
    assert reload != body.encode() and b"#EXT-X-PART:" in reload


def broadcast(binary, scheme, folder, video_options, low_latency):
    host_log = folder / "host.log"
    watch_log = folder / "watch.log"
    with process(host_log, binary, "host", "--key-file", folder / "host.key",
                 "--listen", f"{scheme}://127.0.0.1:0", "--dashboard-port", "0",
                 "--relay-mode", "disabled", "--capacity", "2") as host:
        url = printed(host_log, "publisher", host)
        ticket = printed(host_log, "host ticket", host)
        dashboard = printed(host_log, "dashboard", host)
        assert dashboard.startswith("http://127.0.0.1:")
        assert b"Broadcast monitor" in get(dashboard)

        def status():
            return json.loads(get(dashboard + "api/status"))

        initial = status()
        assert initial["phase"] == "waiting" and initial["epoch"] is None
        with process(watch_log, binary, "watch", "--ticket", ticket,
                     "--port", "0", "--relay-mode", "disabled", "--no-open",
                     *(["--low-latency"] if low_latency else [])) as watcher:
            player = printed(watch_log, "playback", watcher)
            last_epoch = 0
            for attempt in (1, 2):
                # The listener and watcher stay up across a complete publisher restart.
                with process(folder / "encoder.log", "ffmpeg", "-nostdin", "-v", "error",
                             "-re", "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30",
                             "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000",
                             *video_options, "-pix_fmt", "yuv420p", "-g", "30", "-c:a", "aac",
                             "-ac", "2", "-ar", "48000", "-f", "mpegts", url) as encoder:
                    def ready():
                        data = status()
                        if (data["phase"] == "streaming" and data["epoch"]
                                and data["rates"]["audio_fps"] and data["rates"]["video_fps"]
                                and data["rates"]["kbps"] and data["children"]):
                            segments = playlist(player, data["epoch"])
                            if segments:
                                return data, segments

                    data, segments = wait_for(f"{scheme} broadcast {attempt}", ready,
                                              host, watcher, encoder)
                    assert data["source"] == scheme.upper()
                    assert data["root"] == initial["root"]
                    assert int(data["epoch"]) > last_epoch
                    assert len(data["children"]) == 1 and data["capacity"] == 2
                    last_epoch = int(data["epoch"])
                    if low_latency:
                        check_parts(player, data["epoch"], segments)
                    check_media(player, data["epoch"], segments, folder / "sample.mp4")
                    print(f"{scheme} broadcast {attempt} decoded both tracks, epoch {last_epoch}",
                          flush=True)

                def disconnected():
                    data = status()
                    return data["phase"] == "interrupted" and data["epoch"] is None

                wait_for("publisher slot release", disconnected, host, watcher)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="compiled indra executable")
    parser.add_argument("--low-latency", action="store_true", help="also verify partial segments and blocking playlist reloads")
    args = parser.parse_args()
    encoders = subprocess.check_output(["ffmpeg", "-hide_banner", "-encoders"], text=True)
    if re.search(r"\blibx264\b", encoders):
        options = ["-c:v", "libx264", "-preset", "veryfast", "-bf", "0", "-sc_threshold", "0"]
    elif "libopenh264" in encoders:
        options = ["-c:v", "libopenh264", "-b:v", "500k"]
    else:
        parser.error("FFmpeg must have libx264 or libopenh264")
    for transport in ("tcp", "srt"):
        with tempfile.TemporaryDirectory(prefix="indra-broadcast-") as directory:
            broadcast(args.binary.resolve(), transport, Path(directory), options, args.low_latency)
