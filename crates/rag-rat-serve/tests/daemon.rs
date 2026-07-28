//! Integration tests for the `rag-rat serve` daemon against REAL indexed repositories: two
//! repositories plus their linked worktrees, all in one consolidated store, served by one process.

mod common;

use std::time::Duration;

use rag_rat_serve::client::Client;
use rag_rat_serve::protocol::{PROTOCOL_VERSION, Response};
use rag_rat_serve::{ServeOptions, ServerHandle};
use serde_json::{Value, json};

use crate::common::fixture;

async fn start() -> ServerHandle {
    let fix = fixture();
    rag_rat_serve::serve(ServeOptions {
        database: fix.store.clone(),
        allow_unauthenticated_for_testing: true,
        request_deadline: Duration::from_secs(60),
        ..Default::default()
    })
    .await
    .expect("bind the loopback daemon")
}

fn request(
    id: i64,
    method: &str,
    repository_root: Option<&str>,
    worktree_root: Option<&str>,
    params: Value,
) -> Value {
    Client::request(id, method, repository_root, worktree_root, params)
}

fn ok(response: &Response) -> &Value {
    assert!(
        response.error.is_none(),
        "expected a result, got error {:?}",
        response.error.as_ref().map(|error| (&error.code, &error.message))
    );
    response.result.as_ref().expect("a successful response carries a result")
}

fn error_code(response: &Response) -> String {
    response
        .error
        .as_ref()
        .unwrap_or_else(|| panic!("expected an error, got result {:?}", response.result))
        .code
        .clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn health_answers_without_a_repository_scope_and_advertises_the_method_set() {
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let response = client.call(&request(1, "health", None, None, json!({}))).await.unwrap();
    let result = ok(&response);
    assert_eq!(result["status"], json!("ok"));
    assert_eq!(result["protocol_version"], json!(PROTOCOL_VERSION));
    let methods: Vec<String> = serde_json::from_value(result["methods"].clone()).unwrap();
    for expected in [
        "health",
        "status",
        "index.changed",
        "index.paths",
        "symbol",
        "definition",
        "references",
        "callers",
        "callees",
        "source",
        "outline",
        "context",
    ] {
        assert!(methods.contains(&expected.to_string()), "{expected} must be advertised");
    }
    assert_eq!(result["max_request_frame_bytes"], json!(1_048_576));

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_read_method_answers_in_every_scope_with_strict_scope_stamps() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let mut repo_ids = Vec::new();
    let mut worktree_ids = Vec::new();
    for (index, (repository_root, worktree_root)) in fixture.scopes().into_iter().enumerate() {
        let root = repository_root.as_str();
        let worktree = worktree_root.as_deref();
        let is_alpha = root == fixture.alpha_root();
        let (file, symbol) = if is_alpha {
            ("src/cache.rs", "warm_cache")
        } else {
            ("src/pipeline.rs", "stage_two")
        };
        let base = index as i64 * 100;

        let status = client
            .call(&request(base + 1, "status", Some(root), worktree, json!({})))
            .await
            .unwrap();
        let status = ok(&status);
        repo_ids.push(status["scope"]["repo_id"].as_str().unwrap().to_string());
        worktree_ids.push(status["scope"]["worktree_id"].as_str().unwrap().to_string());
        assert!(status["index"]["schema"].is_object(), "status must carry the index report");
        // Every scope — both repositories, both linked worktrees — is served out of the ONE
        // consolidated global store.
        assert_eq!(
            status["index"]["database"],
            json!(fixture.store.display().to_string()),
            "{root} must be served from the consolidated store"
        );

        for (offset, (method, params)) in [
            (2, ("symbol", json!({ "name": symbol }))),
            (3, ("definition", json!({ "name": symbol }))),
            (4, ("references", json!({ "name": symbol }))),
            (5, ("callers", json!({ "name": symbol }))),
            (6, ("callees", json!({ "name": symbol }))),
            (7, ("source", json!({ "path": file }))),
            (8, ("outline", json!({ "path": file }))),
            (9, ("context", json!({ "name": symbol }))),
        ] {
            let response = client
                .call(&request(base + offset, method, Some(root), worktree, params))
                .await
                .unwrap();
            let result = ok(&response);
            // Every result names the scope it was served from — that is the client's proof it got
            // the checkout it asked for.
            assert_eq!(
                result["scope"]["repository_root"],
                json!(root),
                "{method} in {root} must stamp its repository_root"
            );
            if let Some(worktree) = worktree {
                assert_eq!(
                    result["scope"]["worktree_id"],
                    json!(worktree),
                    "{method} must be served from the requested worktree"
                );
            }
        }
    }

    // The two repositories are distinct rows of the consolidated store, and each linked worktree
    // carries its OWN worktree id while sharing its repository's id.
    assert_ne!(repo_ids[0], repo_ids[2], "alpha and beta must be different repos");
    assert_eq!(repo_ids[0], repo_ids[1], "a linked worktree keeps its repository id");
    assert_eq!(repo_ids[2], repo_ids[3]);
    assert_ne!(worktree_ids[0], worktree_ids[1], "the linked worktree is its own scope");
    assert_ne!(worktree_ids[2], worktree_ids[3]);

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn colliding_rust_method_names_stay_apart_by_receiver() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    let root = fixture.alpha_root();

    // Both receivers' methods are indexed under the SAME bare name.
    let response = client
        .call(&request(1, "symbol", Some(&root), None, json!({ "name": "flush_buffer" })))
        .await
        .unwrap();
    let candidates = ok(&response)["candidates"].as_array().unwrap().clone();
    assert_eq!(candidates.len(), 2, "both receivers' flush_buffer must be indexed: {candidates:?}");
    // A Rust inherent method's `ref` / `qualified_name` are BOTH `path::name` — the receiver is not
    // part of either, so the two collide by name and the only distinguishing token is the opaque
    // `id` handle. That is exactly why a client drills down by `id`.
    for candidate in &candidates {
        assert_eq!(candidate["ref"], json!("src/store.rs::flush_buffer"));
    }
    let mut handles: Vec<(i64, String)> = candidates
        .iter()
        .map(|candidate| {
            (
                candidate["start_line"].as_i64().expect("a line for the checked-out file"),
                candidate["id"]
                    .as_str()
                    .expect("every candidate carries a sym_ handle")
                    .to_string(),
            )
        })
        .collect();
    handles.sort();
    assert_ne!(handles[0].1, handles[1].1, "the two receivers must have distinct handles");

    // `outline` gives the enclosing impl blocks, which is how a client tells the two apart: the
    // method inside `impl DiskStore` vs the one inside `impl MemStore`.
    let response = client
        .call(&request(2, "outline", Some(&root), None, json!({ "path": "src/store.rs" })))
        .await
        .unwrap();
    let symbols = ok(&response)["symbols"].as_array().unwrap().clone();
    let impl_span = |receiver: &str| -> (i64, i64) {
        let block = symbols
            .iter()
            .find(|symbol| symbol["kind"] == json!("impl") && symbol["name"] == json!(receiver))
            .unwrap_or_else(|| panic!("no impl block for {receiver} in {symbols:?}"));
        (block["start_line"].as_i64().unwrap(), block["end_line"].as_i64().unwrap())
    };
    let disk_span = impl_span("DiskStore");
    let mem_span = impl_span("MemStore");
    let handle_in = |span: (i64, i64)| -> String {
        handles
            .iter()
            .find(|(line, _)| *line >= span.0 && *line <= span.1)
            .unwrap_or_else(|| panic!("no flush_buffer inside {span:?}"))
            .1
            .clone()
    };

    // Each receiver's method resolves on its own handle, and its callers are the free function
    // holding THAT receiver — never the sibling's. This is the receiver-bound edge resolution the
    // graph must not smear across two identically named methods.
    for (id, receiver, handle, expected_caller, forbidden_caller) in [
        (10, "DiskStore", handle_in(disk_span), "run_disk", "run_mem"),
        (20, "MemStore", handle_in(mem_span), "run_mem", "run_disk"),
    ] {
        let response = client
            .call(&request(id, "definition", Some(&root), None, json!({ "id": handle })))
            .await
            .unwrap();
        let definition = ok(&response);
        assert_eq!(definition["symbol"]["name"], json!("flush_buffer"));
        assert_eq!(definition["symbol"]["id"], json!(handle), "{receiver} must resolve its handle");

        let response = client
            .call(&request(id + 1, "callers", Some(&root), None, json!({ "id": handle })))
            .await
            .unwrap();
        let callers = ok(&response);
        let names: Vec<String> = callers["results"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hop| hop["from"].as_str().map(str::to_string))
            .collect();
        assert!(
            names.iter().any(|name| name.contains(expected_caller)),
            "{receiver}::flush_buffer must be called from {expected_caller}, got {names:?}"
        );
        assert!(
            !names.iter().any(|name| name.contains(forbidden_caller)),
            "{receiver}::flush_buffer must NOT report {forbidden_caller} as a caller, got \
             {names:?}"
        );
    }

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn scope_failures_carry_their_own_codes_and_never_silently_fall_back() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    // An unknown repository root.
    let response = client
        .call(&request(1, "status", Some("/definitely/not/a/repo"), None, json!({})))
        .await
        .unwrap();
    assert_eq!(error_code(&response), "repository_not_found");

    // A relative repository root.
    let response =
        client.call(&request(2, "status", Some("relative/path"), None, json!({}))).await.unwrap();
    assert_eq!(error_code(&response), "invalid_request");

    // A FOREIGN worktree: beta's linked worktree is a real checkout, but not one of alpha's. The
    // core resolver would silently fall back to alpha's base scope; the daemon refuses instead.
    let response = client
        .call(&request(
            3,
            "status",
            Some(&fixture.alpha_root()),
            Some(&fixture.beta_worktree.display().to_string()),
            json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(error_code(&response), "worktree_invalid");

    // A missing repository_root on a scoped method.
    let response = client
        .call(&json!({
            "protocol_version": PROTOCOL_VERSION,
            "id": 4,
            "method": "symbol",
            "params": { "name": "warm_cache" },
        }))
        .await
        .unwrap();
    assert_eq!(error_code(&response), "invalid_request");

    // A path escaping the checkout.
    let response = client
        .call(&request(
            5,
            "source",
            Some(&fixture.alpha_root()),
            None,
            json!({ "path": "../beta/src/lib.rs" }),
        ))
        .await
        .unwrap();
    assert_eq!(error_code(&response), "invalid_params");

    // An unindexed path inside the checkout.
    let response = client
        .call(&request(
            6,
            "outline",
            Some(&fixture.alpha_root()),
            None,
            json!({ "path": "src/nope.rs" }),
        ))
        .await
        .unwrap();
    assert_eq!(error_code(&response), "not_found");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn envelope_failures_answer_on_their_own_id_and_keep_the_connection() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    for (id, envelope, expected) in [
        (
            1,
            json!({ "protocol_version": "2.0", "id": 1, "method": "health" }),
            "unsupported_protocol_version",
        ),
        (
            2,
            json!({ "protocol_version": PROTOCOL_VERSION, "id": 2, "method": "semantic_search" }),
            "unknown_method",
        ),
        (3, json!({ "protocol_version": PROTOCOL_VERSION, "id": 3 }), "invalid_request"),
        (
            4,
            json!({
                "protocol_version": PROTOCOL_VERSION,
                "id": 4,
                "method": "symbol",
                "repository_root": fixture.alpha_root(),
                "params": { "nope": 1 },
            }),
            "invalid_params",
        ),
        (
            5,
            json!({
                "protocol_version": PROTOCOL_VERSION,
                "id": 5,
                "method": "symbol",
                "repository_root": fixture.alpha_root(),
                "params": {},
            }),
            "invalid_params",
        ),
    ] {
        let response = client.call(&envelope).await.unwrap();
        assert_eq!(error_code(&response), expected, "envelope {id}");
        assert_eq!(
            response.id,
            serde_json::from_value(json!(id)).unwrap(),
            "the failure must be attributable to its own id"
        );
    }

    // The connection survived every one of them.
    let response = client.call(&request(9, "health", None, None, json!({}))).await.unwrap();
    assert_eq!(ok(&response)["status"], json!("ok"));

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_frames_are_answered_and_only_an_oversized_frame_closes_the_connection() {
    let server = start().await;

    // A well-framed but non-JSON payload: the stream is still aligned, so the connection lives.
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    client.send_declared(11, b"not json at").await.unwrap();
    let response = client.recv().await.unwrap().expect("an answer");
    assert_eq!(error_code(&response), "invalid_frame");
    assert!(response.id.is_none(), "an unparseable frame answers on a null id");
    let response = client.call(&request(2, "health", None, None, json!({}))).await.unwrap();
    assert_eq!(ok(&response)["status"], json!("ok"));

    // A JSON ARRAY is well-formed JSON but not a request object.
    client.send_declared(7, b"[1,2,3]").await.unwrap();
    let response = client.recv().await.unwrap().expect("an answer");
    assert_eq!(error_code(&response), "invalid_frame");

    // An OVERSIZED declared length is terminal: nothing was consumed, so the stream can no longer
    // be resynchronized — the server answers once and closes. Only the PREFIX is sent: trailing
    // bytes the server will never read would make its close an RST instead of a FIN, and the
    // client could lose the answer to a reset rather than reading it.
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    client.send_declared(64 * 1024 * 1024, b"").await.unwrap();
    let response = client.recv().await.unwrap().expect("an answer");
    assert_eq!(error_code(&response), "frame_too_large");
    assert!(client.recv().await.unwrap().is_none(), "the connection must be closed after that");

    // A zero-length frame is on the same terminal path.
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    client.send_declared(0, b"").await.unwrap();
    assert_eq!(error_code(&client.recv().await.unwrap().unwrap()), "frame_too_large");

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncated_frame_times_out_instead_of_parking_the_connection_forever() {
    // A client that declares more bytes than it sends would otherwise park the reader forever — one
    // short write per connection is all it takes to leak them.
    let server = rag_rat_serve::serve(ServeOptions {
        allow_unauthenticated_for_testing: true,
        frame_completion_timeout: Duration::from_millis(150),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut client = Client::connect(server.local_addr()).await.unwrap();
    client.send_declared(64, br#"{"id":1}"#).await.unwrap();
    let response = client.recv().await.unwrap().expect("an answer");
    assert_eq!(error_code(&response), "frame_truncated");
    assert!(client.recv().await.unwrap().is_none(), "a truncated frame is terminal");

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_in_flight_ids_on_one_connection_come_back_intact() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    let root = fixture.alpha_root();
    let worktree = fixture.alpha_worktree.display().to_string();

    // Pipeline every id BEFORE reading any response, so results interleave on the wire.
    let mut expected = Vec::new();
    for id in 1..=24i64 {
        let (method, params) = match id % 4 {
            0 => ("symbol", json!({ "name": "warm_cache" })),
            1 => ("outline", json!({ "path": "src/store.rs" })),
            2 => ("source", json!({ "path": "src/cache.rs" })),
            _ => ("callees", json!({ "name": "drive_all" })),
        };
        let scope = if id % 2 == 0 { None } else { Some(worktree.as_str()) };
        client.send(&request(id, method, Some(&root), scope, params)).await.unwrap();
        expected.push(id);
    }
    let mut seen = Vec::new();
    for _ in 0..expected.len() {
        let response = client.recv().await.unwrap().expect("a response per request");
        // Every frame decoded cleanly, which is the corruption check: an interleaved write would
        // have produced a JSON parse failure here, not a wrong field.
        ok(&response);
        seen.push(match response.id.unwrap() {
            rag_rat_serve::RequestId::Number(value) => value,
            other => panic!("unexpected id {other:?}"),
        });
    }
    seen.sort_unstable();
    assert_eq!(seen, expected, "every id must come back exactly once");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_reads_are_byte_identical() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    let root = fixture.alpha_root();

    for (method, params) in [
        ("symbol", json!({ "name": "flush_buffer" })),
        ("outline", json!({ "path": "src/store.rs" })),
        ("callers", json!({ "name": "compute_key" })),
        ("references", json!({ "name": "compute_key" })),
    ] {
        let first =
            client.call(&request(1, method, Some(&root), None, params.clone())).await.unwrap();
        let second =
            client.call(&request(2, method, Some(&root), None, params.clone())).await.unwrap();
        assert_eq!(
            serde_json::to_string(ok(&first)).unwrap(),
            serde_json::to_string(ok(&second)).unwrap(),
            "{method} must be deterministic"
        );
    }

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_is_connection_local_and_validated() {
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    // Cancelling an id that is not (or no longer) in flight is not an error: the target's own
    // response is what tells the client the outcome.
    let response = client
        .call(&request(1, "cancel", None, None, json!({ "target_id": 9_999 })))
        .await
        .unwrap();
    assert_eq!(ok(&response)["cancelled"], json!(false));

    // A request cannot cancel itself.
    let response =
        client.call(&request(2, "cancel", None, None, json!({ "target_id": 2 }))).await.unwrap();
    assert_eq!(error_code(&response), "invalid_params");

    // `target_id` is required.
    let response = client.call(&request(3, "cancel", None, None, json!({}))).await.unwrap();
    assert_eq!(error_code(&response), "invalid_params");

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_millisecond_deadline_surfaces_as_deadline_exceeded() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let mut envelope = request(1, "index.changed", Some(&fixture.alpha_root()), None, json!({}));
    envelope.as_object_mut().unwrap().insert("deadline_ms".to_string(), json!(1));
    let response = client.call(&envelope).await.unwrap();
    assert_eq!(error_code(&response), "deadline_exceeded");
    assert!(response.error.unwrap().retryable, "a deadline is retryable");

    // The daemon is still healthy afterwards, and the abandoned flight left no stranded key.
    let response = client.call(&request(2, "health", None, None, json!({}))).await.unwrap();
    assert_eq!(ok(&response)["status"], json!("ok"));

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_per_connection_inflight_cap_sheds_load_instead_of_queueing() {
    let fixture = fixture();
    let server = rag_rat_serve::serve(ServeOptions {
        database: fixture.store.clone(),
        allow_unauthenticated_for_testing: true,
        max_inflight_per_connection: 1,
        request_deadline: Duration::from_secs(60),
        ..Default::default()
    })
    .await
    .unwrap();
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    let root = fixture.alpha_root();

    for id in 1..=6i64 {
        client.send(&request(id, "status", Some(&root), None, json!({}))).await.unwrap();
    }
    let mut overloaded = 0;
    for _ in 0..6 {
        let response = client.recv().await.unwrap().unwrap();
        if response.error.as_ref().is_some_and(|error| error.code == "overloaded") {
            assert!(response.error.unwrap().retryable);
            overloaded += 1;
        }
    }
    assert!(overloaded > 0, "a cap of one must shed at least one of six pipelined requests");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_index_changed_requests_coalesce_onto_one_pass() {
    let fixture = fixture();
    let server = start().await;
    let root = fixture.beta_root();

    let mut clients = Vec::new();
    for _ in 0..6 {
        clients.push(Client::connect(server.local_addr()).await.unwrap());
    }
    let mut joins = Vec::new();
    for (index, mut client) in clients.into_iter().enumerate() {
        let root = root.clone();
        joins.push(tokio::spawn(async move {
            client
                .call(&request(index as i64 + 1, "index.changed", Some(&root), None, json!({})))
                .await
                .unwrap()
        }));
    }
    let mut coalesced = 0;
    for join in joins {
        let response = join.await.unwrap();
        let result = ok(&response);
        assert_eq!(result["method"], json!("index.changed"));
        if result["coalesced"] == json!(true) {
            coalesced += 1;
        }
    }

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
    assert_eq!(
        stats.coalesced_index_requests as usize, coalesced,
        "the server's coalesce counter must match what clients were told"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn index_paths_on_linked_worktree_updates_worktree_overlay() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let response = client
        .call(&request(
            1,
            "index.paths",
            Some(&fixture.alpha_root()),
            Some(&fixture.alpha_worktree.display().to_string()),
            json!({ "paths": ["src/cache.rs"] }),
        ))
        .await
        .unwrap();
    let res = ok(&response);
    assert!(res["indexed_files"].as_i64().unwrap() > 0);
    assert_eq!(res["scope"]["worktree_id"], json!(fixture.alpha_worktree.display().to_string()));

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_connection_cancels_its_in_flight_work() {
    let fixture = fixture();
    let server = start().await;
    let root = fixture.alpha_root();

    {
        let mut client = Client::connect(server.local_addr()).await.unwrap();
        for id in 1..=8i64 {
            client.send(&request(id, "status", Some(&root), None, json!({}))).await.unwrap();
        }
        // Drop WITHOUT reading a single response.
    }

    // The server stays healthy and its in-flight counter returns to zero.
    let mut probe = Client::connect(server.local_addr()).await.unwrap();
    let mut inflight = -1i64;
    for _ in 0..200 {
        let response = probe.call(&request(100, "health", None, None, json!({}))).await.unwrap();
        inflight = ok(&response)["inflight_requests"].as_i64().unwrap();
        if inflight == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(inflight, 0, "abandoned work must drain, not accumulate");

    drop(probe);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_refuses_new_work_and_leaves_no_live_tasks() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();
    let root = fixture.alpha_root();

    let response = client
        .call(&request(1, "symbol", Some(&root), None, json!({ "name": "warm_cache" })))
        .await
        .unwrap();
    ok(&response);

    server.trigger_shutdown();
    // The listener stops accepting; an already-connected client is either refused with
    // `shutting_down` or sees the connection close. Both are graceful.
    let late = client
        .call(&request(2, "symbol", Some(&root), None, json!({ "name": "warm_cache" })))
        .await;
    if let Ok(response) = late
        && let Some(error) = response.error
    {
        assert_eq!(error.code, "shutting_down");
    }

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0, "graceful shutdown must leave zero live tasks");
    assert!(stats.served_requests >= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_daemon_serves_both_repositories_without_a_process_or_open_per_request() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    for id in 1..=40i64 {
        let (root, symbol) = if id % 2 == 0 {
            (fixture.alpha_root(), "warm_cache")
        } else {
            (fixture.beta_root(), "stage_one")
        };
        let response = client
            .call(&request(id, "symbol", Some(&root), None, json!({ "name": symbol })))
            .await
            .unwrap();
        assert!(!ok(&response)["candidates"].as_array().unwrap().is_empty());
    }

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
    // Two repositories, forty requests: connection reuse means a handful of SQLite handles, not
    // one per request.
    assert!(
        stats.opened_index_handles <= 8,
        "expected pooled handles, opened {}",
        stats.opened_index_handles
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_token_required_and_validated_on_all_methods() {
    let fixture = fixture();
    let secret = "secret_token_12345";
    let server = rag_rat_serve::serve(ServeOptions {
        database: fixture.store.clone(),
        auth_token: Some(secret.to_string()),
        allow_unauthenticated_for_testing: false,
        ..Default::default()
    })
    .await
    .expect("bind daemon with auth");

    let mut client = Client::connect(server.local_addr()).await.unwrap();

    // 1. Missing auth_token
    let req = Client::request(1, "health", None, None, json!({}));
    let res = client.call(&req).await.unwrap();
    assert_eq!(error_code(&res), "unauthorized");

    // 2. Wrong auth_token
    let req = Client::request_with_auth(2, "health", Some("wrong_token"), None, None, json!({}));
    let res = client.call(&req).await.unwrap();
    assert_eq!(error_code(&res), "unauthorized");

    // 3. Correct auth_token on health
    let req = Client::request_with_auth(3, "health", Some(secret), None, None, json!({}));
    let res = client.call(&req).await.unwrap();
    assert_eq!(ok(&res)["status"], json!("ok"));

    // 4. Correct auth_token on status with repo
    let req = Client::request_with_auth(
        4,
        "status",
        Some(secret),
        Some(&fixture.alpha_root()),
        None,
        json!({}),
    );
    let res = client.call(&req).await.unwrap();
    assert_eq!(ok(&res)["scope"]["repository_root"], json!(fixture.alpha_root()));

    // 5. Correct auth_token on cancel
    let req =
        Client::request_with_auth(5, "cancel", Some(secret), None, None, json!({ "target_id": 4 }));
    let res = client.call(&req).await.unwrap();
    assert!(ok(&res).get("cancelled").is_some());

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn ready_file_lifecycle_and_security_validation() {
    let temp_dir = tempfile::tempdir().unwrap();
    let ready_path = temp_dir.path().join("daemon.ready");

    let server = rag_rat_serve::serve(ServeOptions {
        allow_unauthenticated_for_testing: true,
        ready_file: Some(ready_path.clone()),
        ..Default::default()
    })
    .await
    .expect("bind daemon with ready_file");

    assert!(ready_path.exists(), "ready file must be created on bind");
    let content = std::fs::read_to_string(&ready_path).unwrap();
    let val: Value = serde_json::from_str(&content).unwrap();
    assert_eq!(val["address"], json!(server.local_addr().to_string()));
    assert_eq!(val["port"], json!(server.local_addr().port()));
    assert_eq!(val["pid"], json!(std::process::id()));
    assert_eq!(val["protocol_version"], json!(PROTOCOL_VERSION));

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
    assert!(!ready_path.exists(), "ready file must be removed on graceful exit");
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_request_id_validation_rejects_non_positive() {
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    for bad_id in [0i64, -1i64, -100i64] {
        let req = Client::request(bad_id, "health", None, None, json!({}));
        let res = client.call(&req).await.unwrap();
        assert_eq!(error_code(&res), "invalid_request");
    }

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn unlinked_worktree_rejected_with_typed_error() {
    let fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let temp_dir = tempfile::tempdir().unwrap();
    let unlinked = temp_dir.path().to_str().unwrap();

    let req = Client::request(1, "status", Some(&fixture.alpha_root()), Some(unlinked), json!({}));
    let res = client.call(&req).await.unwrap();
    assert_eq!(error_code(&res), "worktree_invalid");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn unindexed_second_repo_in_shared_db_returns_index_missing() {
    let _fixture = fixture();
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let second_dir = tempfile::tempdir().unwrap();
    let unindexed_root = second_dir.path().to_str().unwrap();
    std::process::Command::new("git")
        .args(["init", unindexed_root])
        .output()
        .expect("git init second_dir");
    std::process::Command::new("git")
        .args(["-C", unindexed_root, "config", "user.name", "Test"])
        .output()
        .expect("git config name");
    std::process::Command::new("git")
        .args(["-C", unindexed_root, "config", "user.email", "test@example.com"])
        .output()
        .expect("git config email");
    std::process::Command::new("git")
        .args(["-C", unindexed_root, "commit", "--allow-empty", "-m", "initial commit"])
        .output()
        .expect("git commit second_dir");

    let req = Client::request(1, "status", Some(unindexed_root), None, json!({}));
    let res = client.call(&req).await.unwrap();
    assert_eq!(error_code(&res), "index_missing");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_across_repos_and_worktrees_succeed_without_sqlite_busy() {
    let fixture = fixture();
    let server = start().await;

    let mut handles = Vec::new();
    for i in 0..10 {
        let alpha = fixture.alpha_root();
        let beta = fixture.beta_root();
        let alpha_wt = fixture.alpha_worktree.to_string_lossy().to_string();
        let addr = server.local_addr();
        handles.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await.unwrap();
            let (repo, wt) = match i % 3 {
                0 => (alpha.as_str(), Some(alpha_wt.as_str())),
                1 => (alpha.as_str(), None),
                _ => (beta.as_str(), None),
            };
            let req = Client::request(i as i64 + 1, "index.changed", Some(repo), wt, json!({}));
            let res = client.call(&req).await.unwrap();
            assert!(res.error.is_none(), "write failed: {:?}", res.error);
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn dirty_overlay_only_target_file_preserves_valid_index_scope() {
    let server = start().await;
    let mut client = Client::connect(server.local_addr()).await.unwrap();

    let temp_dir = tempfile::tempdir().unwrap();
    let repo_root = temp_dir.path().to_str().unwrap();

    std::process::Command::new("git").args(["init", repo_root]).output().expect("git init");
    std::process::Command::new("git")
        .args(["-C", repo_root, "config", "user.name", "Test"])
        .output()
        .expect("git config user.name");
    std::process::Command::new("git")
        .args(["-C", repo_root, "config", "user.email", "test@example.com"])
        .output()
        .expect("git config user.email");

    let src_dir = temp_dir.path().join("src");
    std::fs::create_dir_all(&src_dir).unwrap();
    let file_path = src_dir.join("lib.rs");
    std::fs::write(&file_path, "pub fn original_symbol() {}\n").unwrap();

    std::process::Command::new("git")
        .args(["-C", repo_root, "add", "."])
        .output()
        .expect("git add");
    std::process::Command::new("git")
        .args(["-C", repo_root, "commit", "-m", "initial commit"])
        .output()
        .expect("git commit");

    let req = Client::request(1, "index.changed", Some(repo_root), None, json!({}));
    let res = client.call(&req).await.unwrap();
    assert!(res.error.is_none(), "index.changed failed: {:?}", res.error);

    let req =
        Client::request(2, "symbol", Some(repo_root), None, json!({ "name": "original_symbol" }));
    let res = client.call(&req).await.unwrap();
    let candidates = ok(&res)["candidates"].as_array().unwrap().clone();
    assert_eq!(candidates.len(), 1, "must find original_symbol");

    std::fs::write(&file_path, "pub fn updated_symbol() {}\n").unwrap();

    let req = Client::request(
        3,
        "index.paths",
        Some(repo_root),
        None,
        json!({ "paths": ["src/lib.rs"] }),
    );
    let res = client.call(&req).await.unwrap();
    let index_res = ok(&res);
    assert!(
        index_res["indexed_files"].as_i64().unwrap_or(0) > 0
            || index_res["count"].as_i64().unwrap_or(0) > 0,
        "index.paths response must report an indexed file, got {index_res:?}"
    );

    let req =
        Client::request(4, "symbol", Some(repo_root), None, json!({ "name": "updated_symbol" }));
    let res = client.call(&req).await.unwrap();
    let updated_candidates = ok(&res)["candidates"].as_array().unwrap().clone();
    assert_eq!(updated_candidates.len(), 1, "updated_symbol must be readable");

    let req =
        Client::request(5, "symbol", Some(repo_root), None, json!({ "name": "original_symbol" }));
    let res = client.call(&req).await.unwrap();
    let old_candidates = ok(&res)["candidates"].as_array().unwrap().clone();
    assert_eq!(old_candidates.len(), 0, "original_symbol must be absent");

    drop(client);
    let stats = server.shutdown().await;
    assert_eq!(stats.leaked_tasks, 0);
}
