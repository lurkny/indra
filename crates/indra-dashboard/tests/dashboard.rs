//! Exercise the public routes and telemetry contract without a socket or media stack.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Request, StatusCode, header};
use indra_dashboard::{Dashboard, FrameSample, HostStatus, PublisherPhase};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time;
use tokio_stream::StreamExt;
use tower::ServiceExt;

fn monitor() -> Arc<Dashboard> {
    Arc::new(Dashboard::new(
        "root".into(),
        "TCP",
        Duration::from_secs(15),
    ))
}

async fn get(router: &Router, path: &str, content_type: &str) -> Bytes {
    let request = Request::get(path).body(Body::empty()).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
    to_bytes(response.into_body(), 1024 * 1024).await.unwrap()
}

async fn status(router: &Router) -> Value {
    serde_json::from_slice(&get(router, "/api/status", "application/json").await).unwrap()
}

#[tokio::test]
async fn routes_serve_the_page_and_read_authoritative_host_data_on_each_request() {
    let (tx, rx) = watch::channel(PublisherPhase::AwaitingConfig);
    let router = monitor().router(move || HostStatus {
        phase: Some(*rx.borrow()),
        epoch: Some(u64::MAX),
        capacity: 4,
        children: vec!["second".into(), "first".into()],
    });
    let html = get(&router, "/", "text/html; charset=utf-8").await;
    let page = std::str::from_utf8(&html).unwrap();
    assert!(page.contains("Broadcast monitor"));
    assert!(page.contains("last 15 seconds"));
    assert!(page.contains("/api/status"));
    assert_eq!(
        status(&router).await,
        json!({
            "root": "root", "source": "TCP", "phase": "awaiting_config",
            "epoch": u64::MAX.to_string(), "capacity": 4,
            "children": ["first", "second"], "peers": [],
            "rates": {"video_fps": 0, "audio_fps": 0, "kbps": 0},
            "last_video_ms": null
        })
    );
    tx.send_replace(PublisherPhase::Interrupted);
    assert_eq!(status(&router).await["phase"], "interrupted");
}

#[tokio::test(start_paused = true)]
async fn topology_replaces_routes_and_expires_stale_announcements() {
    let dashboard = monitor();
    let router = Arc::clone(&dashboard).router(HostStatus::default);
    dashboard.observe("root".into(), None, Some(0), 1);
    dashboard.observe("a".into(), Some("root".into()), Some(1), 1);
    dashboard.observe("b".into(), Some("a".into()), Some(2), 2);
    let data = status(&router).await;
    assert_eq!(
        data["peers"],
        json!([
            {"id":"a","parent":"root","depth":1,"free":1},
            {"id":"b","parent":"a","depth":2,"free":2}
        ])
    );
    assert_eq!(data["children"], json!([]));

    time::advance(Duration::from_secs(5)).await;
    dashboard.observe("a".into(), None, None, 0);
    assert_eq!(status(&router).await["peers"][0]["id"], "b");
    time::advance(Duration::from_secs(10)).await;
    assert_eq!(
        status(&router).await["peers"],
        json!([
            {"id":"a","parent":null,"depth":null,"free":0}
        ])
    );
    time::advance(Duration::from_secs(5)).await;
    assert_eq!(status(&router).await["peers"], json!([]));
}

#[tokio::test(start_paused = true)]
async fn rates_count_payload_bytes_and_local_sources_follow_video_progress() {
    let dashboard = monitor();
    let router = Arc::clone(&dashboard).router(HostStatus::default);
    assert_eq!(status(&router).await["phase"], "waiting");
    let frames = tokio_stream::iter([
        FrameSample::Video(4000),
        FrameSample::Audio(500),
        FrameSample::Audio(500),
    ])
    .chain(tokio_stream::pending());
    tokio::select! {
        biased;
        () = dashboard.sample(frames) => panic!("sampler ended early"),
        () = async {
            time::sleep(Duration::from_millis(1100)).await;
            let data = status(&router).await;
            assert_eq!(data["phase"], "streaming");
            assert_eq!(data["rates"], json!({"video_fps":1,"audio_fps":2,"kbps":40}));
            time::sleep(Duration::from_secs(2)).await;
            let data = status(&router).await;
            assert_eq!(data["phase"], "interrupted");
            assert_eq!(data["rates"]["video_fps"], 0);
            assert!(data["last_video_ms"].as_u64().unwrap() > 2000);
        } => {}
    }
}
