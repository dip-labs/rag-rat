use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use axum::response::IntoResponse;
use rag_rat_base::config::{Config, ResolvedTarget, TargetKind};
use rag_rat_base::language::Language;
use rag_rat_core::IndexDatabase;
use serde_json::Value;
use tower::ServiceExt;

use super::{HttpState, ServeOptions, router, run_db};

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
    let options = ServeOptions { timeout: Duration::from_millis(10), blocking_workers: 1 };
    let state = HttpState {
        config,
        options,
        blocking_workers: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        clone_graph_cache: std::sync::Arc::default(),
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
