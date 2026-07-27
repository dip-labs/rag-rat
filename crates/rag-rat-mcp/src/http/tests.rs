use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::header::{ACCESS_CONTROL_ALLOW_ORIGIN, AUTHORIZATION, ORIGIN};
use axum::http::{HeaderValue, Request, StatusCode};
use axum::response::IntoResponse;
use futures_util::StreamExt;
use rag_rat_base::config::{Config, ResolvedTarget, TargetKind};
use rag_rat_base::language::Language;
use rag_rat_core::IndexDatabase;
use rag_rat_query::memory::{RepoMemoryBindTarget, RepoMemoryCreate};
use serde_json::Value;
use tower::ServiceExt;

use super::{HttpState, ServeControl, ServeOptions, hop_limit, router, run_db, serve};

#[tokio::test]
async fn serve_control_observes_a_stop_that_precedes_the_waiter() {
    let control = ServeControl::default();
    control.stop();
    tokio::time::timeout(Duration::from_millis(100), control.stopped())
        .await
        .expect("a pre-triggered stop must not lose its notification");
}

#[tokio::test]
async fn non_loopback_serving_requires_authentication() {
    let (_root, config) = test_config();
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
    let error = serve(
        listener,
        config,
        ServeOptions::default(),
        std::future::pending::<std::io::Result<()>>(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
}

#[tokio::test]
async fn health_is_available_without_opening_the_database() {
    let (_root, config) = test_config();
    let response = router(config, ServeOptions::default())
        .oneshot(Request::get("/api/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers().get("access-control-allow-origin").is_none(),
        "unauthenticated loopback serving must not opt arbitrary browser origins into reading"
    );
    assert_eq!(json_body(response).await, serde_json::json!({"status": "ok"}));
}

#[tokio::test]
async fn bearer_auth_and_exact_origin_are_enforced() {
    let (_root, config) = test_config();
    let app = router(config, ServeOptions {
        auth_token: Some("test-token".into()),
        allowed_origins: vec!["https://lens.example".into()],
        ..ServeOptions::default()
    });

    let unauthorized = app
        .clone()
        .oneshot(Request::get("/api/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let forbidden = app
        .clone()
        .oneshot(
            Request::get("/api/health")
                .header(AUTHORIZATION, "Bearer test-token")
                .header(ORIGIN, "https://attacker.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let allowed = app
        .oneshot(
            Request::get("/api/health")
                .header(AUTHORIZATION, "Bearer test-token")
                .header(ORIGIN, "https://lens.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(
        allowed.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://lens.example"))
    );
}

#[tokio::test]
async fn an_allowed_origin_sees_cors_headers_on_auth_failure() {
    let (_root, config) = test_config();
    let app = router(config, ServeOptions {
        auth_token: Some("test-token".into()),
        allowed_origins: vec!["https://lens.example".into()],
        ..ServeOptions::default()
    });
    let response = app
        .oneshot(
            Request::get("/api/health")
                .header(ORIGIN, "https://lens.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://lens.example")),
        "an allowed origin must read its own 401 instead of an opaque browser CORS error"
    );
}

#[tokio::test]
async fn events_emits_the_current_version_as_sse() {
    let (root, config) = test_config();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/lib.rs"), "pub fn current() {}\n").unwrap();
    drop(IndexDatabase::rebuild(&config).unwrap());
    let update_config = config.clone();

    let control = ServeControl::default();
    let response =
        router(config, ServeOptions { control: control.clone(), ..ServeOptions::default() })
            .oneshot(Request::get("/api/events").body(Body::empty()).unwrap())
            .await
            .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"))
    );
    let mut body = response.into_body().into_data_stream();
    let chunk = tokio::time::timeout(Duration::from_secs(5), body.next())
        .await
        .expect("initial version event timeout")
        .expect("SSE body ended")
        .expect("SSE body error");
    let event = String::from_utf8(chunk.to_vec()).unwrap();
    assert!(event.contains("event: version"), "{event}");
    assert!(event.contains("\"generation\":"), "{event}");

    assert!(
        tokio::time::timeout(Duration::from_millis(2_500), body.next()).await.is_err(),
        "an unchanged version must not emit a duplicate event"
    );
    let db = IndexDatabase::open_config(&update_config).unwrap();
    db.memory_create(RepoMemoryCreate {
        kind: "Invariant".into(),
        title: "Refresh the lens".into(),
        body: "A memory-only write must notify connected clients".into(),
        confidence: "high".into(),
        created_by: Some("test".into()),
        source: None,
        payload_json: None,
        tags: Vec::new(),
        bind: RepoMemoryBindTarget {
            path: Some("src/lib.rs".into()),
            ..RepoMemoryBindTarget::default()
        },
    })
    .unwrap();
    drop(db);
    let memory_change = tokio::time::timeout(Duration::from_secs(5), body.next())
        .await
        .expect("memory change event timeout")
        .expect("SSE body ended")
        .expect("SSE body error");
    let memory_change = String::from_utf8(memory_change.to_vec()).unwrap();
    assert!(memory_change.contains("event: version"), "{memory_change}");

    fs::write(root.join("src/lib.rs"), "pub fn changed() {}\n").unwrap();
    drop(IndexDatabase::rebuild(&update_config).unwrap());
    let changed = tokio::time::timeout(Duration::from_secs(5), body.next())
        .await
        .expect("changed version event timeout")
        .expect("SSE body ended")
        .expect("SSE body error");
    let changed = String::from_utf8(changed.to_vec()).unwrap();
    assert!(changed.contains("event: version"), "{changed}");
    assert_ne!(changed, event, "a changed index emits a new version token");
    control.stop();
    let end = tokio::time::timeout(Duration::from_millis(100), body.next())
        .await
        .expect("SSE shutdown must not wait for the polling interval");
    assert!(end.is_none(), "SSE body must end when serving stops");
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn clones_rejects_invalid_theta_and_paths() {
    let (_root, config) = test_config();
    let app = router(config, ServeOptions::default());
    for uri in [
        "/api/file/clones?path=src/a.rs&theta=nan",
        "/api/file/clones?path=src/a.rs&theta=0.2",
        "/api/file/clones?path=../secret.rs",
        "/api/file/clones?path=",
    ] {
        let response =
            app.clone().oneshot(Request::get(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
    }
}

#[tokio::test]
async fn new_routes_reject_missing_or_invalid_parameters() {
    let (_root, config) = test_config();
    let app = router(config, ServeOptions::default());
    for uri in [
        "/api/file/symbols",
        "/api/file/graph?path=../secret.rs",
        "/api/file/coupling",
        "/api/file/memories?path=../secret.rs",
        "/api/file/papertrail",
        "/api/symbol/callers",
        "/api/symbol/callees?qname=",
        "/api/chunk/text",
        "/api/chunk/text?chunk_id=nope",
        "/api/chunk/text?chunk_id=0",
    ] {
        let response =
            app.clone().oneshot(Request::get(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert!(json_body(response).await["error"].is_string(), "{uri}");
    }
    assert_eq!(hop_limit(None), 50);
    assert_eq!(hop_limit(Some("invalid")), 50);
    assert_eq!(hop_limit(Some("0")), 1);
    assert_eq!(hop_limit(Some("-9")), 1);
    assert_eq!(hop_limit(Some("9999")), 500);
}

#[tokio::test]
async fn symbol_graph_hops_and_chunk_routes_preserve_endpoint_wrappers() {
    let (root, config) = test_config();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/lib.rs"),
        r#"
pub enum Req { Upsert { id: i64 } }
pub fn target(_id: i64) {}
pub fn caller() { target(1); }
#[test]
fn target_test() { target(2); }
pub fn enqueue() { send(Req::Upsert { id: 3 }); }
fn send(_req: Req) {}
pub fn handle(req: Req) {
    match req { Req::Upsert { id } => target(id) }
}
"#,
    )
    .unwrap();
    let db = IndexDatabase::rebuild(&config).unwrap();
    let target_qname = db
        .symbols("target", None, 10)
        .unwrap()
        .into_iter()
        .find(|hit| hit.name == "target")
        .unwrap()
        .qualified_name;
    let caller_qname = db
        .symbols("caller", None, 10)
        .unwrap()
        .into_iter()
        .find(|hit| hit.name == "caller")
        .unwrap()
        .qualified_name;
    let chunk_id = db
        .search("caller", 10, false)
        .unwrap()
        .into_iter()
        .find(|hit| hit.symbol_path.as_deref() == Some(caller_qname.as_str()))
        .unwrap()
        .chunk_id;
    drop(db);

    let app = router(config, ServeOptions::default());
    let symbols = get_json(&app, "/api/file/symbols?path=src/lib.rs").await;
    let symbol_rows = symbols["symbols"].as_array().unwrap();
    assert!(symbol_rows.windows(2).all(|pair| {
        pair[0]["start_line"].as_i64().unwrap() <= pair[1]["start_line"].as_i64().unwrap()
    }));
    let target = symbol_rows.iter().find(|row| row["name"] == "target").unwrap();
    for field in [
        "name",
        "qname",
        "kind",
        "start_line",
        "end_line",
        "is_test",
        "signature",
        "fan_in",
        "fan_out",
    ] {
        assert!(target.get(field).is_some(), "missing symbol field {field}: {target}");
    }

    let graph = get_json(&app, "/api/file/graph?path=src/lib.rs").await;
    let target =
        graph["symbols"].as_array().unwrap().iter().find(|row| row["name"] == "target").unwrap();
    assert!(
        target["callers"]["exact"].as_u64().unwrap()
            + target["callers"]["syntactic"].as_u64().unwrap()
            >= 3
    );
    assert!(target["callers"]["tests"].as_u64().unwrap() >= 1);
    assert!(target["callers"]["dispatch"].as_u64().unwrap() >= 1);
    assert!(target["fan_in_score"].as_f64().unwrap() >= 2.0);
    assert!(target["dispatch"].as_array().unwrap().iter().any(|row| row["direction"] == "handled"));

    let coupling = get_json(&app, "/api/file/coupling?path=src/lib.rs").await;
    assert_eq!(coupling, serde_json::json!({"coupling": []}));
    let memories = get_json(&app, "/api/file/memories?path=src/lib.rs").await;
    assert_eq!(memories, serde_json::json!({"memories": []}));
    let papertrail = get_json(&app, "/api/file/papertrail?path=src/lib.rs").await;
    assert_eq!(papertrail, serde_json::json!({"refs": [], "decisions": []}));

    let callers =
        get_json(&app, &format!("/api/symbol/callers?qname={target_qname}&limit=9999")).await;
    assert!(callers["callers"].as_array().unwrap().iter().any(|row| row["name"] == "caller"));
    assert!(callers["callers"][0].get("id").is_none());
    assert!(callers["callers"][0].get("source_file_id").is_none());

    let callees =
        get_json(&app, &format!("/api/symbol/callees?qname={caller_qname}&limit=invalid")).await;
    assert!(callees["callees"].as_array().unwrap().iter().any(|row| row["name"] == "target"));

    let chunk = get_json(&app, &format!("/api/chunk/text?chunk_id={chunk_id}")).await;
    assert_eq!(chunk["chunk_id"], chunk_id);
    assert!(chunk["text"].as_str().unwrap().contains("target(1)"));
    let missing = app
        .clone()
        .oneshot(
            Request::get("/api/chunk/text?chunk_id=9223372036854775807")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(json_body(missing).await, serde_json::json!({"error": "unknown chunk_id"}));

    // A chunk cached before an on-disk edit is expected editor-facing staleness, not a server
    // failure — it must surface as 404 without an error log, never 500.
    fs::write(root.join("src/lib.rs"), "pub fn replaced_entirely() {}\n").unwrap();
    let stale = app
        .oneshot(
            Request::get(format!("/api/chunk/text?chunk_id={chunk_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::NOT_FOUND);
    assert!(
        json_body(stale).await["error"].as_str().unwrap().contains("stale"),
        "stale chunk must report as a 404"
    );
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn clones_uses_the_native_lens_composition() {
    let (root, config) = test_config();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/a.rs"),
        "pub fn load_user(db: Db) -> i32 { let u = db.get(10); validate(u); u + 1 }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/b.rs"),
        "pub fn load_order(db: Db) -> i32 { let u = db.get(20); validate(u); u + 1 }\n",
    )
    .unwrap();
    let db = IndexDatabase::rebuild(&config).unwrap();
    db.precompute_clone_graph(None).unwrap();
    drop(db);

    let app = router(config, ServeOptions::default());
    let status = app
        .clone()
        .oneshot(Request::get("/api/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status_code = status.status();
    let status = json_body(status).await;
    assert_eq!(status_code, StatusCode::OK, "{status}");
    assert_eq!(status["repo_root"], root.display().to_string());
    assert_eq!(status["live_file_count"], 2);

    let version = app
        .clone()
        .oneshot(Request::get("/api/version").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(version.status(), StatusCode::OK);
    assert!(json_body(version).await["max_indexed_at_ms"].as_i64().unwrap() > 0);

    let treemap = get_json(&app, "/api/treemap").await;
    assert_eq!(treemap["files"].as_array().unwrap().len(), 2);
    let first = &treemap["files"][0];
    for field in [
        "path",
        "language",
        "kind",
        "loc",
        "churn_commits",
        "churn_lines",
        "fan_in",
        "fan_out",
        "dup_partners",
        "dup_max_similarity",
        "memories",
    ] {
        assert!(first.get(field).is_some(), "missing treemap field {field}: {first}");
    }

    let response = app
        .oneshot(
            Request::get("/api/file/clones?path=src/a.rs&theta=0.7&min_tokens=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["clone_regions"][0]["symbol"], "load_user");
    assert_eq!(body["clone_regions"][0]["partners"][0]["path"], "src/b.rs");
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn blocking_database_work_obeys_the_timeout() {
    let (root, config) = test_config();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/a.rs"), "pub fn a() {}\n").unwrap();
    drop(IndexDatabase::rebuild(&config).unwrap());
    let options = ServeOptions {
        timeout: Duration::from_millis(10),
        blocking_workers: 1,
        ..ServeOptions::default()
    };
    let state = HttpState {
        config,
        options,
        blocking_workers: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        clone_graph_cache: std::sync::Arc::default(),
        version_cache: std::sync::Arc::default(),
        treemap_cache: std::sync::Arc::default(),
    };
    let error = run_db(state, |_, _| {
        std::thread::sleep(Duration::from_millis(100));
        Ok(())
    })
    .await
    .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::GATEWAY_TIMEOUT);
    let _ = fs::remove_dir_all(root);
}

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn get_json(app: &axum::Router, uri: &str) -> Value {
    let response =
        app.clone().oneshot(Request::get(uri).body(Body::empty()).unwrap()).await.unwrap();
    let status = response.status();
    let body = json_body(response).await;
    assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    body
}

fn test_config() -> (PathBuf, Config) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = std::env::temp_dir().join(format!(
        "rag-rat-http-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut config = Config::minimal_for_database(root.join("index.sqlite"), root.clone());
    config.database_key_pinned = true;
    config.targets = vec![ResolvedTarget {
        name: "rust".into(),
        language: Language::Rust,
        directories: vec![PathBuf::from("src")],
        include: vec!["**/*.rs".into()],
        exclude: Vec::new(),
        kind: TargetKind::Source,
    }];
    (root, config)
}
