use super::*;

/// The lens clones composition mirrors `clones_for_symbol`'s class rules on
/// the persisted graph: coherent class, partners with similarities, dual
/// anchoring for same-file pairs, and the min_tokens actionability filter.
#[test]
fn lens_file_clones_serves_coherent_class_with_partners() {
    let root = unique_temp_root();
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/a.rs"),
        "pub fn load_user(db: Db) -> i32 { let u = db.get(10); validate(u); u + 1 }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/b.rs"),
        "pub fn load_order(store: Db) -> i32 { let o = store.get(20); validate(o); o + 1 }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/c.rs"),
        "pub fn parse_config(raw: String) -> Vec<u8> { let mut v = Vec::new(); for b in \
         raw.bytes() { v.push(b ^ 7); } v }\n",
    )
    .unwrap();
    let config = source_config(root.clone(), Language::Rust);
    let db = IndexDatabase::rebuild(&config).unwrap();
    let no_graph = db.lens_file_clones("src/a.rs", 0.7, 0).unwrap();
    assert!(
        serde_json::to_value(no_graph).unwrap()["clone_graph"].is_null(),
        "the shim contract represents an absent generation as clone_graph: null"
    );
    assert_eq!(
        db.precompute_clone_graph(None).unwrap().status,
        "Complete",
        "the lens reads the persisted graph — it must build Complete"
    );

    let ro = IndexDatabase::try_open_config_read_only(&config)
        .unwrap()
        .expect("a current index must open read-only");
    let cold_read = ro.lens_file_clones("src/a.rs", 0.7, 0).unwrap();
    assert_eq!(
        cold_read.clone_regions.len(),
        1,
        "a missing refinement cache row must not turn the lens read into a write"
    );

    let res = db.lens_file_clones("src/a.rs", 0.7, 0).unwrap();
    assert!(res.clone_graph.eligible, "Complete generation is eligible");
    assert_eq!(res.clone_regions.len(), 1, "one cloned symbol in a.rs: {res:?}");
    let region = &res.clone_regions[0];
    assert_eq!(region.symbol, "load_user");
    assert!(!region.class_key.is_empty());
    assert_eq!(region.partners.len(), 1, "only the renamed clone partners: {region:?}");
    let partner = &region.partners[0];
    assert_eq!(partner.symbol, "load_order");
    assert_eq!(partner.path, "src/b.rs");
    assert!(partner.similarity >= 0.7, "renamed clones clear theta: {partner:?}");

    // Dual anchoring: the same-file sibling is itself a region with the mirror partner.
    let res_b = db.lens_file_clones("src/b.rs", 0.7, 0).unwrap();
    assert_eq!(res_b.clone_regions.len(), 1);
    assert_eq!(res_b.clone_regions[0].partners[0].symbol, "load_user");
    assert_eq!(
        res_b.clone_regions[0].class_key, region.class_key,
        "both anchors of the pair share one class identity"
    );
    assert_eq!(
        res_b.clone_regions[0].class_id, region.class_id,
        "class ids are stable across per-file requests"
    );
    let cached_graph = db.lens_clone_graph_cache.0.lock().unwrap().as_ref().unwrap().data.clone();

    // The unrelated function has no coherent class.
    let res_c = db.lens_file_clones("src/c.rs", 0.7, 0).unwrap();
    assert!(res_c.clone_regions.is_empty(), "no clones for c.rs: {res_c:?}");

    // The actionability filter hides small classes honestly.
    let res_h = db.lens_file_clones("src/a.rs", 0.7, 10_000).unwrap();
    assert!(res_h.clone_regions.is_empty());
    assert_eq!(res_h.clone_graph.hidden_low_value_classes, 1);
    let filtered_graph = db.lens_clone_graph_cache.0.lock().unwrap().as_ref().unwrap().data.clone();
    assert!(
        std::sync::Arc::ptr_eq(&cached_graph, &filtered_graph),
        "min_tokens filters cached classes without rebuilding the repository graph"
    );

    db.lens_file_clones("src/a.rs", 0.71, 0).unwrap();
    let changed_theta_graph =
        db.lens_clone_graph_cache.0.lock().unwrap().as_ref().unwrap().data.clone();
    assert!(
        !std::sync::Arc::ptr_eq(&cached_graph, &changed_theta_graph),
        "theta changes invalidate the cached edge set"
    );

    let normalized = db.lens_file_clones("src/a.rs", 0.7, -10).unwrap();
    assert_eq!(normalized.clone_graph.min_tokens, 0);
    assert!(db.lens_file_clones("src/a.rs", f64::NAN, 0).is_err());

    db.lens_file_clones("src/a.rs", 0.71, 0).unwrap();
    let graph_before_mutation =
        db.lens_clone_graph_cache.0.lock().unwrap().as_ref().unwrap().data.clone();
    db.connection()
        .execute(
            "UPDATE clone_graph_generations SET delta_files_applied = delta_files_applied + 1 \
             WHERE generation = ?1",
            [normalized.clone_graph.generation.unwrap()],
        )
        .unwrap();
    db.lens_file_clones("src/a.rs", 0.71, 0).unwrap();
    let graph_after_mutation =
        db.lens_clone_graph_cache.0.lock().unwrap().as_ref().unwrap().data.clone();
    assert!(
        !std::sync::Arc::ptr_eq(&graph_before_mutation, &graph_after_mutation),
        "in-place graph mutation epochs invalidate cached components"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn lens_clone_graph_is_explicitly_unavailable_for_a_linked_overlay() {
    let main = unique_temp_root();
    let _ = fs::remove_dir_all(&main);
    fs::create_dir_all(main.join("src")).unwrap();
    fs::write(main.join("src/base.rs"), "pub fn tiny() -> i32 { 0 }\n").unwrap();
    init_git_repo(&main);
    run_git(&main, &["add", "."]);
    run_git(&main, &["commit", "-q", "-m", "base"]);
    let config = source_config(main.clone(), Language::Rust);
    let mut db = IndexDatabase::rebuild(&config).unwrap();
    db.precompute_clone_graph(None).unwrap();

    let linked = unique_temp_root();
    let _ = fs::remove_dir_all(&linked);
    run_git(&main, &["worktree", "add", "-q", "-b", "lens-overlay", linked.to_str().unwrap()]);
    fs::write(
        linked.join("src/overlay.rs"),
        "pub fn overlay(db: Db) -> i32 { let value = db.get(1); validate(value); value + 1 }\n",
    )
    .unwrap();
    db.index_worktree_overlay(&config, &linked, &mut |_| {}).unwrap();

    let overlay_chunk_id: i64 = db
        .connection()
        .query_row(
            "SELECT chunk.id FROM chunks chunk
             JOIN files file ON file.id = chunk.file_id
             WHERE file.path = 'src/overlay.rs' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let overlay_chunk = db.lens_chunk_text(overlay_chunk_id).unwrap().unwrap();
    assert!(overlay_chunk.text.contains("pub fn overlay"));

    let result = db.lens_file_clones("src/overlay.rs", 0.7, 0).unwrap();
    assert!(!result.clone_graph.eligible);
    assert_eq!(result.clone_graph.unavailable_reason, Some("linked_worktree_overlay"));
    let wire = serde_json::to_value(result).unwrap();
    assert_eq!(wire["clone_graph"]["unavailable_reason"], "linked_worktree_overlay");

    let _ = fs::remove_dir_all(&main);
    let _ = fs::remove_dir_all(&linked);
}
