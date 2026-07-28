//! Unit tests for the pieces that do NOT need an index: framing, the closed method/error sets,
//! parameter validation, loopback bind refusal, the cancellation/task primitives, and the
//! index-flight coalescer.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;

use crate::frame::{self, FrameRead};
use crate::params::{self, IndexPathsParams, SymbolParams};
use crate::protocol::{
    ErrorCode, MAX_REQUEST_FRAME_BYTES, Method, PROTOCOL_VERSION, RequestId, Response, ServeError,
    major_component, protocol_version_supported,
};
use crate::server::parse_loopback_addr;
use crate::source::{LineIndex, checked_relative_path, line_slice};
use crate::store::Flights;
use crate::task::{Cancel, TaskTracker};

#[test]
fn every_method_round_trips_its_wire_spelling() {
    for method in Method::ALL {
        assert_eq!(
            Method::from_wire(method.as_wire_str()),
            Some(method),
            "{} must parse back to itself",
            method.as_wire_str()
        );
    }
    // The twelve DATA methods the protocol contract names, plus the `cancel` control method.
    let spelled: Vec<&str> = Method::ALL.iter().map(|m| m.as_wire_str()).collect();
    assert_eq!(spelled, vec![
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
        "cancel",
    ]);
    assert_eq!(Method::from_wire("semantic_search"), None);
}

#[test]
fn only_index_methods_write_and_only_control_methods_skip_scope() {
    let writes: Vec<&str> =
        Method::ALL.iter().filter(|m| m.is_index_write()).map(|m| m.as_wire_str()).collect();
    assert_eq!(writes, vec!["index.changed", "index.paths"]);
    let scopeless: Vec<&str> =
        Method::ALL.iter().filter(|m| !m.needs_repo_scope()).map(|m| m.as_wire_str()).collect();
    assert_eq!(scopeless, vec!["health", "cancel"]);
}

#[test]
fn retryable_and_terminal_error_classes_are_closed() {
    for code in [ErrorCode::Busy, ErrorCode::Overloaded, ErrorCode::DeadlineExceeded] {
        assert!(code.retryable(), "{code} must be retryable");
    }
    for code in [
        ErrorCode::InvalidFrame,
        ErrorCode::InvalidParams,
        ErrorCode::NotFound,
        ErrorCode::WorktreeInvalid,
        ErrorCode::IndexMissing,
        ErrorCode::Cancelled,
        ErrorCode::Unauthorized,
    ] {
        assert!(!code.retryable(), "{code} must not be retryable");
    }
    // Only a framing failure kills the connection: every other error leaves the stream aligned, so
    // the client keeps its other in-flight ids.
    assert!(ErrorCode::FrameTooLarge.is_terminal_for_connection());
    assert!(ErrorCode::FrameTruncated.is_terminal_for_connection());
    for code in [ErrorCode::InvalidFrame, ErrorCode::UnknownMethod, ErrorCode::Internal] {
        assert!(!code.is_terminal_for_connection(), "{code} must not close the connection");
    }
}

#[test]
fn protocol_version_matches_on_the_major_component_only() {
    assert_eq!(major_component("1.4.2"), "1");
    assert!(protocol_version_supported("1"));
    assert!(protocol_version_supported("1.0"));
    assert!(protocol_version_supported(" 1.7 "));
    assert!(!protocol_version_supported("2.0"));
    assert!(!protocol_version_supported(""));
    assert!(protocol_version_supported(PROTOCOL_VERSION));
}

#[tokio::test]
async fn frames_round_trip_and_refuse_oversized_or_empty_prefixes() {
    let payload = br#"{"hello":"world"}"#;
    let mut wire = Vec::new();
    frame::write_frame(&mut wire, payload, 4096).await.unwrap();
    assert_eq!(&wire[..4], &(payload.len() as u32).to_be_bytes());

    let mut cursor = std::io::Cursor::new(wire.clone());
    match frame::read_frame(&mut cursor, 4096, None).await.unwrap() {
        FrameRead::Payload(read) => assert_eq!(read, payload),
        other => panic!("expected a payload, got {other:?}"),
    }

    // A declared length past the cap is refused BEFORE any payload byte is consumed.
    let mut oversized = 5_000_000u32.to_be_bytes().to_vec();
    oversized.extend_from_slice(b"not actually that long");
    let mut cursor = std::io::Cursor::new(oversized);
    match frame::read_frame(&mut cursor, MAX_REQUEST_FRAME_BYTES, None).await.unwrap() {
        FrameRead::TooLarge { declared } => assert_eq!(declared, 5_000_000),
        other => panic!("expected TooLarge, got {other:?}"),
    }

    // A zero-length frame carries no JSON object and takes the same terminal path.
    let mut cursor = std::io::Cursor::new(0u32.to_be_bytes().to_vec());
    assert!(matches!(
        frame::read_frame(&mut cursor, 4096, None).await.unwrap(),
        FrameRead::TooLarge { declared: 0 }
    ));

    // A clean close on a frame boundary is EOF, not an error.
    let mut cursor = std::io::Cursor::new(Vec::new());
    assert!(matches!(frame::read_frame(&mut cursor, 4096, None).await.unwrap(), FrameRead::Eof));

    // A frame that declares more than it carries is TRUNCATED, not EOF: the stream is parked
    // mid-frame with no way to find the next boundary.
    let mut short = 64u32.to_be_bytes().to_vec();
    short.extend_from_slice(b"only eight");
    let mut cursor = std::io::Cursor::new(short);
    assert!(matches!(
        frame::read_frame(&mut cursor, 4096, Some(Duration::from_millis(50))).await.unwrap(),
        FrameRead::Truncated { declared: 64, .. }
    ));
}

#[test]
fn malformed_payloads_map_onto_the_framing_error_code() {
    for payload in [&b"not json"[..], &b"[1,2,3]"[..], &b"\"a string\""[..], &[0xff, 0xfe][..]] {
        let error = frame::decode_object(payload).expect_err("must reject");
        assert_eq!(error.code, ErrorCode::InvalidFrame, "payload {payload:?}");
    }
    assert!(frame::decode_object(br#"{"a":1}"#).is_ok());
}

#[test]
fn selectors_require_a_naming_field_and_reject_a_bad_handle() {
    let bare: SymbolParams = params::decode(Some(json!({}))).unwrap();
    let error = bare.selector(true).expect_err("a selector with no naming field must fail");
    assert_eq!(error.code, ErrorCode::InvalidParams);

    let bad: SymbolParams = params::decode(Some(json!({ "id": "not-a-handle" }))).unwrap();
    assert_eq!(bad.selector(true).expect_err("bad handle").code, ErrorCode::InvalidParams);

    let named: SymbolParams =
        params::decode(Some(json!({ "name": "flush", "lang": "rust" }))).unwrap();
    let selector = named.selector(false).unwrap();
    assert_eq!(selector.symbol.as_deref(), Some("flush"));
    assert!(!selector.allow_ambiguous);

    // Unknown params are refused rather than silently dropped.
    let unknown = params::decode::<SymbolParams>(Some(json!({ "name": "a", "nope": 1 })))
        .expect_err("unknown field");
    assert_eq!(unknown.code, ErrorCode::InvalidParams);

    // An absent params object decodes as `{}` so a no-argument method can be called bare.
    assert!(params::decode::<crate::params::NoParams>(None).is_ok());
    assert!(params::decode::<crate::params::NoParams>(Some(json!(null))).is_ok());
}

#[test]
fn limits_clamp_and_index_paths_canonicalize_for_coalescing() {
    let huge: SymbolParams =
        params::decode(Some(json!({ "name": "a", "limit": 100_000 }))).unwrap();
    assert_eq!(huge.limit(), crate::params::MAX_LIMIT);
    let zero: SymbolParams = params::decode(Some(json!({ "name": "a", "limit": 0 }))).unwrap();
    assert_eq!(zero.limit(), 1);

    // Two clients naming the same set in different orders must produce the SAME canonical form, so
    // they coalesce onto one pass.
    let a: IndexPathsParams =
        params::decode(Some(json!({ "paths": ["src/b.rs", "src/a.rs", "src/b.rs"] }))).unwrap();
    let b: IndexPathsParams =
        params::decode(Some(json!({ "paths": ["src/a.rs", "src/b.rs"] }))).unwrap();
    assert_eq!(a.canonical_paths().unwrap(), b.canonical_paths().unwrap());

    let empty: IndexPathsParams = params::decode(Some(json!({ "paths": [] }))).unwrap();
    assert_eq!(empty.canonical_paths().expect_err("empty").code, ErrorCode::InvalidParams);

    let escaping: IndexPathsParams =
        params::decode(Some(json!({ "paths": ["../etc/passwd"] }))).unwrap();
    assert_eq!(escaping.canonical_paths().expect_err("escape").code, ErrorCode::InvalidParams);
}

#[test]
fn relative_paths_refuse_escapes_and_normalize_separators() {
    assert_eq!(checked_relative_path("src/lib.rs").unwrap(), "src/lib.rs");
    for bad in ["", "   ", "/etc/passwd", "../up", "./here", "a/../../b"] {
        assert!(checked_relative_path(bad).is_err(), "{bad} must be refused");
    }
}

#[test]
fn line_index_maps_byte_offsets_and_slices_windows() {
    let text = "one\ntwo\nthree\n";
    let index = LineIndex::new(text);
    assert_eq!(index.line_of(0), 1);
    assert_eq!(index.line_of(4), 2);
    assert_eq!(index.line_of(8), 3);
    // Past the end clamps rather than erroring — a file edited since indexing must still answer.
    assert_eq!(index.line_of(9_999), index.line_of(text.len() as i64));
    assert_eq!(line_slice(text, 2, 3), "two\nthree");
    assert_eq!(line_slice(text, 2, 1), "");
}

#[test]
fn bind_refuses_hostnames_wildcards_and_routable_addresses() {
    assert!(parse_loopback_addr("127.0.0.1:0").is_ok());
    assert!(parse_loopback_addr("[::1]:0").is_ok());
    for bad in ["localhost:7717", "0.0.0.0:7717", "[::]:7717", "192.168.1.10:7717", "7717", ""] {
        assert!(parse_loopback_addr(bad).is_err(), "{bad} must be refused");
    }
}

#[tokio::test]
async fn cancel_is_edge_safe_and_latching() {
    let cancel = Cancel::new();
    assert!(!cancel.is_cancelled());
    let waiter = {
        let cancel = Arc::clone(&cancel);
        tokio::spawn(async move { cancel.cancelled().await })
    };
    tokio::task::yield_now().await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), waiter).await.unwrap().unwrap();
    // Latched: a waiter arriving after the fact returns immediately.
    tokio::time::timeout(Duration::from_secs(5), cancel.cancelled()).await.unwrap();
    cancel.cancel();
    assert!(cancel.is_cancelled());
}

#[tokio::test]
async fn tracker_only_reaches_idle_once_the_work_body_finishes() {
    let tracker = TaskTracker::new();
    let guard = tracker.enter();
    assert_eq!(tracker.live(), 1);
    let handle = {
        let guard = guard;
        tokio::task::spawn_blocking(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(guard);
        })
    };
    // Dropping the JoinHandle must NOT make the tracker look idle — that is exactly the leak the
    // drain check exists to catch.
    drop(handle);
    tokio::time::timeout(Duration::from_secs(5), tracker.wait_idle()).await.unwrap();
    assert_eq!(tracker.live(), 0);
    assert_eq!(tracker.peak(), 1);
}

#[tokio::test]
async fn duplicate_index_flights_coalesce_onto_one_pass() {
    let flights = Arc::new(Flights::default());
    let runs = Arc::new(AtomicUsize::new(0));
    let gate = Cancel::new();

    let mut joins = Vec::new();
    for _ in 0..8 {
        let flights = Arc::clone(&flights);
        let runs = Arc::clone(&runs);
        let gate = Arc::clone(&gate);
        joins.push(tokio::spawn(async move {
            flights
                .run("repo\u{1}changed".to_string(), move || {
                    tokio::spawn(async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        gate.cancelled().await;
                        Ok(json!({ "indexed_files": 3 }))
                    })
                })
                .await
        }));
    }
    // Let every caller register before the single pass is allowed to finish.
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.cancel();

    let mut leaders = 0;
    let mut followers = 0;
    for join in joins {
        let (outcome, coalesced) =
            tokio::time::timeout(Duration::from_secs(10), join).await.unwrap().unwrap();
        assert_eq!(outcome.as_ref().as_ref().unwrap()["indexed_files"], json!(3));
        if coalesced {
            followers += 1;
        } else {
            leaders += 1;
        }
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the pass must run exactly once");
    assert_eq!(leaders, 1);
    assert_eq!(followers, 7);
    assert_eq!(flights.coalesced_count(), 7);
    assert_eq!(flights.inflight_count(), 0, "the flight key must be deregistered");
}

#[tokio::test]
async fn a_cancelled_leader_does_not_strand_its_flight_key() {
    let flights = Arc::new(Flights::default());
    let gate = Cancel::new();
    let leader = {
        let flights = Arc::clone(&flights);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            flights
                .run("repo\u{1}changed".to_string(), move || {
                    tokio::spawn(async move {
                        gate.cancelled().await;
                        Ok(json!({}))
                    })
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(flights.inflight_count(), 1);
    // The leader's request is cancelled mid-pass: its guard must clear the key so the NEXT request
    // starts a fresh flight rather than joining one nobody will publish.
    leader.abort();
    let _ = leader.await;
    gate.cancel();
    for _ in 0..100 {
        if flights.inflight_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(flights.inflight_count(), 0);
}

#[test]
fn responses_carry_exactly_one_of_result_or_error() {
    let ok = Response::ok(RequestId::Number(7), json!({ "a": 1 }));
    let encoded = serde_json::to_value(&ok).unwrap();
    assert_eq!(encoded["id"], json!(7));
    assert_eq!(encoded["protocol_version"], json!(PROTOCOL_VERSION));
    assert!(encoded.get("error").is_none());

    let failure = ServeError::new(ErrorCode::Busy, "locked").with_details(json!({ "tries": 4 }));
    let bad = Response::failed(Some(RequestId::Text("x".into())), &failure);
    let encoded = serde_json::to_value(&bad).unwrap();
    assert!(encoded.get("result").is_none());
    assert_eq!(encoded["error"]["code"], json!("busy"));
    assert_eq!(encoded["error"]["retryable"], json!(true));
    assert_eq!(encoded["error"]["details"]["tries"], json!(4));

    // An unattributable frame answers on a null id.
    let anonymous = Response::failed(None, &ServeError::new(ErrorCode::InvalidFrame, "bad"));
    assert_eq!(serde_json::to_value(&anonymous).unwrap()["id"], json!(null));
}

#[test]
fn auth_constant_time_eq_handles_short_long_and_equal_tokens() {
    let token = "secret_token_12345";
    assert!(crate::server::constant_time_eq(token, "secret_token_12345"));
    assert!(!crate::server::constant_time_eq(token, "secret_token_12344"));
    assert!(!crate::server::constant_time_eq(token, "secret_token"));
    assert!(!crate::server::constant_time_eq(token, "secret_token_12345_extra_long"));
    assert!(!crate::server::constant_time_eq(token, ""));
}

#[test]
fn internal_errors_redact_absolute_paths() {
    let err =
        ServeError::new(ErrorCode::Internal, "failed to open DB at /Users/alex/test/db.sqlite");
    let wire = err.to_wire();
    assert!(!wire.message.contains("/Users/alex/test/db.sqlite"));
    assert!(wire.message.contains("[redacted_path]"));
}

#[test]
fn every_wire_error_redacts_paths_in_messages_and_details() {
    let err = ServeError::new(
        ErrorCode::RepositoryNotFound,
        "repository /Users/alex/source/repo was not found",
    )
    .with_details(serde_json::json!({
        "root": "/Users/alex/source/repo",
        "nested": ["/private/tmp/worktree", 7],
    }));

    let wire = err.to_wire();
    assert_eq!(wire.message, "repository [redacted_path] was not found");
    assert_eq!(
        wire.details,
        Some(serde_json::json!({
            "root": "[redacted_path]",
            "nested": ["[redacted_path]", 7],
        }))
    );
}

#[test]
fn ready_file_publication_security_and_symlink_checks() {
    let dir = tempfile::tempdir().unwrap();
    let ready_path = dir.path().join("ready.json");
    let addr: std::net::SocketAddr = "127.0.0.1:8080".parse().unwrap();

    // Normal publication works
    crate::server::write_ready_file(&ready_path, addr).unwrap();
    assert!(ready_path.exists());
    let content = std::fs::read_to_string(&ready_path).unwrap();
    assert!(content.contains("127.0.0.1:8080"));

    // Cleanup works
    crate::server::remove_ready_file(&ready_path);
    assert!(!ready_path.exists());

    // Pre-created symlink destination is refused and target is NOT written
    let target = dir.path().join("unrelated_target.txt");
    std::fs::write(&target, "do not touch").unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink(&target, &ready_path).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&target, &ready_path).unwrap();

    assert!(crate::server::write_ready_file(&ready_path, addr).is_err());
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "do not touch");

    // remove_ready_file on a symlink destination does NOT remove the target file
    crate::server::remove_ready_file(&ready_path);
    assert!(target.exists());
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "do not touch");

    let _ = std::fs::remove_file(&ready_path);

    // Broken symlink test
    let broken_target = dir.path().join("non_existent_file.txt");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&broken_target, &ready_path).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&broken_target, &ready_path).unwrap();

    assert!(crate::server::write_ready_file(&ready_path, addr).is_err());
    crate::server::remove_ready_file(&ready_path);
    let _ = std::fs::remove_file(&ready_path);
}

#[test]
fn minimal_for_serve_indexes_cargo_workspace_members_and_excludes_target_and_cache() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();

    std::fs::create_dir_all(root.join("crates/member_a/src")).unwrap();
    std::fs::write(root.join("crates/member_a/src/lib.rs"), "pub fn member_a() {}\n").unwrap();
    std::fs::create_dir_all(root.join("target/debug")).unwrap();
    std::fs::write(root.join("target/debug/dummy.rs"), "pub fn dummy() {}\n").unwrap();
    std::fs::create_dir_all(root.join("generated")).unwrap();
    std::fs::write(root.join("generated/gen.rs"), "pub fn gen() {}\n").unwrap();

    let db_path = root.join("test.sqlite");
    let config = rag_rat_base::config::Config::minimal_for_serve(db_path, root);
    assert_eq!(config.targets.len(), 1);
    assert_eq!(config.targets[0].directories, vec![std::path::PathBuf::from(".")]);
    assert!(config.targets[0].exclude.contains(&"**/target/**".to_string()));
    assert!(config.targets[0].exclude.contains(&"**/generated/**".to_string()));
}
