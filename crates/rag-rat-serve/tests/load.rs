//! The real load test: FIFTEEN concurrent clients driving 300 mixed reads across two repositories
//! and their two linked worktrees, while an index pass, malformed/oversized frames, and an abrupt
//! disconnect all happen against the same daemon — then a graceful shutdown that must leave zero
//! live tasks.
//!
//! This is the test that would catch response corruption: every client verifies that each response
//! decodes, carries its OWN id, and was served from the scope it asked for.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rag_rat_serve::client::Client;
use rag_rat_serve::protocol::RequestId;
use rag_rat_serve::{ServeOptions, ServeStats};
use serde_json::{Value, json};

use crate::common::fixture;

/// Clients doing the read load.
const CLIENTS: usize = 15;
/// Requests per read client — 15 × 20 = 300 mixed reads.
const REQUESTS_PER_CLIENT: usize = 20;
/// The floor the task's contract sets. Checked at COMPILE time so shrinking either constant above
/// breaks the build instead of quietly shrinking the load.
const _: () = assert!(CLIENTS * REQUESTS_PER_CLIENT >= 300);

/// One read a client can issue, as `(method, params, needs_alpha_symbols)`.
fn read_plan(index: usize, alpha: bool) -> (&'static str, Value) {
    let alpha_reads: [(&str, Value); 10] = [
        ("symbol", json!({ "name": "flush_buffer" })),
        ("symbol", json!({ "name": "warm_cache" })),
        ("outline", json!({ "path": "src/store.rs" })),
        ("outline", json!({ "path": "src/cache.rs" })),
        ("source", json!({ "path": "src/lib.rs" })),
        ("source", json!({ "path": "src/store.rs", "start_line": 9, "end_line": 18 })),
        ("callers", json!({ "name": "compute_key" })),
        ("callees", json!({ "name": "drive_all" })),
        ("references", json!({ "name": "compute_key" })),
        ("context", json!({ "name": "warm_cache" })),
    ];
    let beta_reads: [(&str, Value); 10] = [
        ("symbol", json!({ "name": "stage_one" })),
        ("symbol", json!({ "name": "run_pipeline" })),
        ("outline", json!({ "path": "src/pipeline.rs" })),
        ("outline", json!({ "path": "src/lib.rs" })),
        ("source", json!({ "path": "src/pipeline.rs" })),
        ("source", json!({ "path": "src/lib.rs", "start_line": 1, "end_line": 3 })),
        ("callers", json!({ "name": "stage_one" })),
        ("callees", json!({ "name": "run_pipeline" })),
        ("references", json!({ "name": "stage_one" })),
        ("context", json!({ "name": "stage_two" })),
    ];
    let table = if alpha { alpha_reads } else { beta_reads };
    let (method, params) = &table[index % table.len()];
    (method, params.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fifteen_clients_drive_three_hundred_mixed_reads_over_two_repos_and_two_worktrees() {
    let fixture = fixture();
    assert!(fixture.store.exists(), "all four checkouts share ONE consolidated store");

    let server = rag_rat_serve::serve(ServeOptions {
        database: fixture.store.clone(),
        allow_unauthenticated_for_testing: true,
        // Deliberately generous: the point of the test is concurrency correctness, not timing.
        request_deadline: Duration::from_secs(120),
        max_connections: 32,
        max_inflight_per_connection: 8,
        ..Default::default()
    })
    .await
    .expect("bind the loopback daemon");
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback(), "the daemon must never leave loopback");

    let scopes = fixture.scopes();
    assert_eq!(scopes.len(), 4, "two repositories and two linked worktrees");
    assert!(
        scopes.iter().any(|(repository_root, _)| *repository_root == fixture.beta_root()),
        "the load must span BOTH repositories"
    );
    let reads_done = Arc::new(AtomicUsize::new(0));

    // ---- the 15 read clients -------------------------------------------------------------
    let mut readers = Vec::new();
    for client_index in 0..CLIENTS {
        let scopes = scopes.clone();
        let reads_done = Arc::clone(&reads_done);
        readers.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await.expect("connect");
            let mut scope_counts: BTreeMap<String, usize> = BTreeMap::new();
            for request_index in 0..REQUESTS_PER_CLIENT {
                // Rotate scopes per request so every client touches BOTH repositories and BOTH
                // linked worktrees.
                let (repository_root, worktree_root) =
                    &scopes[(client_index + request_index) % scopes.len()];
                let alpha = *repository_root == scopes[0].0;
                let (method, params) = read_plan(client_index * 7 + request_index, alpha);
                let id = (client_index * 1000 + request_index + 1) as i64;
                let envelope = Client::request(
                    id,
                    method,
                    Some(repository_root.as_str()),
                    worktree_root.as_deref(),
                    params,
                );
                let response = client.call(&envelope).await.expect("a framed response");
                assert_eq!(
                    response.id,
                    Some(RequestId::Number(id)),
                    "client {client_index} got another request's id back"
                );
                let result = response.result.unwrap_or_else(|| {
                    panic!(
                        "client {client_index} {method} failed: {:?}",
                        response.error.map(|error| (error.code, error.message))
                    )
                });
                // The anti-corruption check that matters: the payload is not merely valid JSON, it
                // is the answer to THIS request's scope.
                assert_eq!(
                    result["scope"]["repository_root"],
                    json!(repository_root),
                    "client {client_index} {method} was served the wrong repository"
                );
                if let Some(worktree) = worktree_root {
                    assert_eq!(
                        result["scope"]["worktree_id"],
                        json!(worktree),
                        "client {client_index} {method} was served the wrong worktree"
                    );
                }
                *scope_counts
                    .entry(result["scope"]["worktree_id"].as_str().unwrap().to_string())
                    .or_default() += 1;
                reads_done.fetch_add(1, Ordering::SeqCst);
            }
            scope_counts
        }));
    }

    // ---- one concurrent index.paths update, racing every read above ----------------------
    let alpha_root = fixture.alpha_root();
    let indexer = tokio::spawn(async move {
        let mut client = Client::connect(addr).await.expect("connect");
        client
            .call(&Client::request(
                90_001,
                "index.paths",
                Some(alpha_root.as_str()),
                None,
                json!({ "paths": ["src/cache.rs", "src/store.rs"] }),
            ))
            .await
            .expect("a framed response")
    });

    // ---- a client that speaks garbage --------------------------------------------------
    let malformed = tokio::spawn(async move {
        let mut client = Client::connect(addr).await.expect("connect");
        // Well-framed but not JSON: answered, connection survives. The declared length must match
        // the payload EXACTLY — a short frame would leave the server blocked mid-`read_exact`.
        let garbage = b"}}not json{{";
        client.send_declared(garbage.len() as u32, garbage).await.expect("write");
        let response = client.recv().await.expect("read").expect("an answer");
        let code = response.error.expect("an error").code;
        assert_eq!(code, "invalid_frame");
        assert!(response.id.is_none());
        let response = client
            .call(&Client::request(90_002, "health", None, None, json!({})))
            .await
            .expect("the connection must survive a malformed frame");
        assert_eq!(response.result.unwrap()["status"], json!("ok"));

        // OVERSIZED: terminal, on its own connection.
        let mut client = Client::connect(addr).await.expect("connect");
        client.send_declared(80 * 1024 * 1024, b"").await.expect("write");
        let response = client.recv().await.expect("read").expect("an answer");
        assert_eq!(response.error.expect("an error").code, "frame_too_large");
        assert!(client.recv().await.expect("read").is_none(), "must be closed");
    });

    // ---- a client that vanishes mid-request (disconnect cancellation) --------------------
    let disconnector = {
        let scopes = scopes.clone();
        tokio::spawn(async move {
            let mut client = Client::connect(addr).await.expect("connect");
            for id in 0..6i64 {
                let (repository_root, worktree_root) = &scopes[id as usize % scopes.len()];
                client
                    .send(&Client::request(
                        90_100 + id,
                        "status",
                        Some(repository_root.as_str()),
                        worktree_root.as_deref(),
                        json!({}),
                    ))
                    .await
                    .expect("write");
            }
            // Drop without reading ANY response: the server must cancel this connection's work
            // rather than hold blocking workers for results nobody will read.
            drop(client);
        })
    };

    for reader in readers {
        let scope_counts = reader.await.expect("a read client must not panic");
        assert!(scope_counts.len() >= 2, "each client must span several scopes: {scope_counts:?}");
    }
    let index_response = indexer.await.expect("the indexer must not panic");
    let index_result = index_response.result.unwrap_or_else(|| {
        panic!("index.paths failed: {:?}", index_response.error.map(|error| error.message))
    });
    assert_eq!(index_result["method"], json!("index.paths"));
    assert!(index_result["indexed_files"].as_i64().unwrap() > 0);
    malformed.await.expect("the malformed-frame client must not panic");
    disconnector.await.expect("the disconnecting client must not panic");

    assert_eq!(
        reads_done.load(Ordering::SeqCst),
        CLIENTS * REQUESTS_PER_CLIENT,
        "the load must actually run"
    );

    // Reads keep working AFTER the concurrent index pass — the pass flipped the pool, it did not
    // corrupt it.
    let mut after = Client::connect(addr).await.expect("connect");
    let response = after
        .call(&Client::request(
            90_200,
            "symbol",
            Some(fixture.alpha_root().as_str()),
            None,
            json!({ "name": "flush_buffer" }),
        ))
        .await
        .expect("a framed response");
    assert_eq!(
        response.result.expect("a result")["candidates"].as_array().unwrap().len(),
        2,
        "the index survived the concurrent write intact"
    );
    drop(after);

    let stats: ServeStats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0, "graceful shutdown must leave zero live tasks: {stats:?}");
    assert!(
        stats.accepted_connections >= (CLIENTS + 4) as u64,
        "expected every client to connect: {stats:?}"
    );
    assert!(
        stats.served_requests >= (CLIENTS * REQUESTS_PER_CLIENT) as u64,
        "expected at least the read load to be served: {stats:?}"
    );
    // One daemon, four scopes, ~320 requests: handles are POOLED, not opened per request.
    assert!(
        stats.opened_index_handles < (CLIENTS * REQUESTS_PER_CLIENT) as u64 / 4,
        "expected pooled handles, opened {}: {stats:?}",
        stats.opened_index_handles
    );
    assert!(stats.peak_live_tasks > 1, "the load must actually have been concurrent: {stats:?}");
}
