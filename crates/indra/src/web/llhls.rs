//! The low-latency playlist and the browser share the same fMP4 fragments.
//! A waiter subscribes before inspecting the window so it cannot miss a cut.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing;
use bytes::Bytes;
use serde::Deserialize;
use tokio::time;

use super::{LiveInner, LiveState, PART_MS, Part};

pub(super) fn routes() -> Router<Arc<LiveState>> {
    Router::new()
        .route("/live.m3u8", routing::get(playlist))
        .route("/part/{msn}/{name}", routing::get(part))
}

#[derive(Default, Deserialize)]
struct Reload {
    #[serde(rename = "_HLS_msn")]
    msn: Option<u32>,
    #[serde(rename = "_HLS_part")]
    part: Option<usize>,
}

impl Reload {
    fn ready(&self, inner: &LiveInner) -> Result<bool, StatusCode> {
        let next = inner.next_segment;
        let Some(msn) = self.msn else {
            return if self.part.is_some() {
                Err(StatusCode::BAD_REQUEST)
            } else {
                Ok(!inner.segments.is_empty() || !inner.parts.is_empty())
            };
        };
        // Bound requests for future segments and parts to a short lookahead.
        if msn > next.saturating_add(1) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let Some(part) = self.part else {
            return Ok(msn < next);
        };
        if msn < next {
            // An index past the last part means part zero of the next segment.
            if let Some(last) = inner.segments.back()
                && last.id == msn
                && part >= last.parts.len()
            {
                return Ok(!inner.parts.is_empty());
            }
            return Ok(true);
        }
        let count = if msn == next { inner.parts.len() } else { 0 };
        if part.saturating_sub(count) > (3000 / PART_MS) as usize {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(part < count)
    }
}

async fn wait_for<T>(
    state: &LiveState,
    read: impl Fn(&LiveInner) -> Result<Option<T>, StatusCode>,
) -> Result<T, StatusCode> {
    let mut updates = state.updated.subscribe();
    let timeout = Duration::from_secs(3 * state.lock().target_duration_secs());
    time::timeout(timeout, async {
        loop {
            if let Some(value) = read(&state.lock())? {
                return Ok(value);
            }
            updates
                .changed()
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        }
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

async fn playlist(
    State(state): State<Arc<LiveState>>,
    Query(reload): Query<Reload>,
) -> Result<impl IntoResponse, StatusCode> {
    let body = wait_for(&state, |inner| {
        if !reload.ready(inner)? {
            return Ok(None);
        }
        Ok(render(inner))
    })
    .await?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    ))
}

fn render(inner: &LiveInner) -> Option<String> {
    let config = inner.playback.config()?;
    let fps = u64::from(config.header.fps);
    if inner.segments.is_empty() && inner.parts.is_empty() {
        return None;
    }
    let first = inner.segments.front().map_or(inner.next_segment, |s| s.id);
    let duration = inner.target_duration_secs();
    let frames = config.frames_per_part();
    let nominal = (frames * 1000).div_ceil(fps) as f32 / 1000.0;
    let part_target = inner
        .segments
        .iter()
        .flat_map(|s| &s.parts)
        .chain(&inner.parts)
        .fold(nominal, |max, p| max.max(p.duration));
    let mut out = format!(
        "#EXTM3U\n#EXT-X-VERSION:9\n#EXT-X-TARGETDURATION:{duration}\n\
         #EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK={:.3}\n\
         #EXT-X-PART-INF:PART-TARGET={part_target:.3}\n\
         #EXT-X-MEDIA-SEQUENCE:{first}\n#EXT-X-DISCONTINUITY-SEQUENCE:{}\n\
         #EXT-X-MAP:URI=\"/init/{}.mp4\"\n",
        part_target * 3.0,
        inner.discontinuities,
        inner.epoch,
    );
    // Older complete segments stay available through ordinary HLS URLs.
    let mut age = inner.parts.iter().map(|p| p.duration).sum::<f32>();
    let recent = inner
        .segments
        .iter()
        .rev()
        .take_while(|s| {
            let include = age < 3.0 * duration as f32;
            age += s.duration;
            include
        })
        .count();
    for (index, segment) in inner.segments.iter().enumerate() {
        if index >= inner.segments.len() - recent {
            append_parts(&mut out, segment.id, &segment.parts);
        }
        segment.append_to_playlist(&mut out);
    }
    append_parts(&mut out, inner.next_segment, &inner.parts);
    writeln!(
        out,
        "#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"/part/{}/{}.m4s\"",
        inner.next_segment,
        inner.parts.len()
    )
    .expect("writing to a String cannot fail");
    Some(out)
}

fn append_parts(out: &mut String, msn: u32, parts: &[Part]) {
    for (i, part) in parts.iter().enumerate() {
        let flag = if part.independent {
            ",INDEPENDENT=YES"
        } else {
            ""
        };
        writeln!(
            out,
            "#EXT-X-PART:DURATION={:.3},URI=\"/part/{msn}/{i}.m4s\"{flag}",
            part.duration
        )
        .expect("writing to a String cannot fail");
    }
}

fn lookup(inner: &LiveInner, msn: u32, index: usize) -> Result<Option<Bytes>, StatusCode> {
    let parts = if msn == inner.next_segment {
        if index == inner.parts.len() {
            return Ok(None); // A preload hint for the next fragment.
        }
        &inner.parts
    } else {
        &inner.segment(msn).ok_or(StatusCode::NOT_FOUND)?.parts
    };
    let part = parts.get(index).ok_or(StatusCode::NOT_FOUND)?;
    Ok(Some(part.bytes.clone()))
}

async fn part(
    State(state): State<Arc<LiveState>>,
    Path((msn, name)): Path<(u32, String)>,
) -> Result<impl IntoResponse, StatusCode> {
    let index: usize = name
        .strip_suffix(".m4s")
        .and_then(|s| s.parse().ok())
        .ok_or(StatusCode::NOT_FOUND)?;
    let bytes = wait_for(&state, |inner| lookup(inner, msn, index)).await?;
    Ok(([(header::CONTENT_TYPE, "video/mp4")], bytes))
}

#[cfg(test)]
mod tests {
    use super::super::tests as web_tests;
    use super::*;

    fn push(state: &LiveState, seq: u64) {
        state.push_video(
            Bytes::from_static(b"frame"),
            seq,
            seq.is_multiple_of(30),
            seq * 1000 / 30,
            0,
        );
    }

    #[test]
    fn both_playlists_round_up_the_target_but_keep_the_segment_duration() {
        let state = LiveState::with_low_latency(true);
        state
            .set_session(0, Some(&web_tests::video_header(1)))
            .unwrap();
        state.push_video(Bytes::from_static(b"frame"), 0, true, 0, 0);
        state.push_video(Bytes::from_static(b"frame"), 1, true, 1250, 0);

        let hls = state.playlist().unwrap();
        let low_latency = render(&state.lock()).unwrap();
        for playlist in [hls, low_latency] {
            assert!(playlist.contains("#EXT-X-TARGETDURATION:2\n"), "{playlist}");
            assert!(
                playlist.contains("#EXTINF:1.250,\n/seg/0.m4s\n"),
                "{playlist}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reload_and_preload_wake_on_the_same_fragment() {
        let state = LiveState::with_low_latency(true);
        let header = web_tests::video_header(30);
        state.set_session(0, Some(&header)).unwrap();
        for seq in 0..=3 {
            push(&state, seq);
        }
        assert!(state.playlist().is_none());
        let first = render(&state.lock()).unwrap();
        assert!(first.contains("CAN-BLOCK-RELOAD=YES"));
        assert!(first.contains("/part/0/0.m4s\",INDEPENDENT=YES"));
        assert!(first.contains("TYPE=PART,URI=\"/part/0/1.m4s\""));
        let next = Reload {
            msn: Some(0),
            part: Some(1),
        };
        let wait = wait_for(&state, |inner| {
            assert_eq!(next.ready(inner)?, lookup(inner, 0, 1)?.is_some());
            lookup(inner, 0, 1)
        });
        tokio::pin!(wait);
        tokio::select! {
            result = &mut wait => panic!("premature response {result:?}"),
            _ = time::sleep(Duration::from_millis(50)) => {}
        }
        for seq in 4..=6 {
            push(&state, seq);
        }
        let bytes = wait.await.unwrap();
        for seq in 7..=30 {
            push(&state, seq);
        }
        assert_eq!(lookup(&state.lock(), 0, 1).unwrap(), Some(bytes));
        assert!(state.playlist().unwrap().contains("/seg/0.m4s"));
        let boundary = Reload {
            msn: Some(0),
            part: Some(10),
        };
        assert!(!boundary.ready(&state.lock()).unwrap());
        for seq in 31..=33 {
            push(&state, seq);
        }
        assert!(boundary.ready(&state.lock()).unwrap());
        state.set_session(1, Some(&header)).unwrap();
        let inner = state.lock();
        assert_eq!(lookup(&inner, 0, 1), Err(StatusCode::NOT_FOUND));
        assert_eq!(lookup(&inner, 1, 0), Err(StatusCode::NOT_FOUND));
        assert!(render(&inner).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_requests_fail_immediately_and_stalled_preloads_time_out() {
        let state = LiveState::with_low_latency(true);
        for (msn, part) in [
            (None, Some(1)),
            (Some(50), None),
            (Some(0), Some(usize::MAX)),
        ] {
            assert_eq!(
                Reload { msn, part }.ready(&state.lock()),
                Err(StatusCode::BAD_REQUEST)
            );
        }
        assert_eq!(
            wait_for(&state, |inner| lookup(inner, 0, 0)).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
    }
}
