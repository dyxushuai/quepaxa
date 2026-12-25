//! Executable architecture, boundary, and doc-link invariants.

#[path = "common/arch_guards.rs"]
mod arch_guards;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use arch_guards::{SAFETY_FILES, collect_files, is_test_only_file, repo_root, strip_non_prod_tokens};

fn collect_in_dirs(root: &Path, rels: &[&str], ext: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for rel in rels {
        let dir = root.join(rel);
        if dir.exists() {
            collect_files(&dir, ext, &mut out);
        }
    }
    out
}

fn rel_path(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).expect("path under repo root").to_string_lossy().replace('\\', "/")
}

fn contains_ident(code: &str, needle: &str) -> bool {
    code.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').any(|tok| tok == needle)
}

#[test]
fn safety_modules_never_read_clock_or_timing_params() {
    let root = repo_root();
    let forbidden = [
        "Timestamp",
        "Instant",
        "SystemTime",
        "Duration",
        "hedge_delay",
        "retransmit_interval",
        "probe_interval",
        "next_deadline",
    ];

    for rel in SAFETY_FILES {
        let src = fs::read_to_string(root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        let prod = strip_non_prod_tokens(&src);
        for tok in forbidden {
            assert!(!contains_ident(&prod, tok), "FR1-FR4 timing-free violation: {rel} references `{tok}`");
        }
    }
}

#[test]
fn production_source_files_respect_500_loc_budget() {
    let root = repo_root();
    let files = collect_in_dirs(
        &root,
        &[
            "crates/quepaxa/src",
            "crates/quepaxa-multi/src",
            "crates/quepaxa-ffi/src",
            "crates/quepaxa-sim/src",
            "examples/kv-tokio/src",
        ],
        "rs",
    );

    for path in files {
        if is_test_only_file(&path) {
            continue;
        }
        let rel = rel_path(&root, &path);
        let lines = fs::read_to_string(&path).unwrap().lines().count();
        assert!(
            lines <= 500,
            "{rel} has {lines} lines, exceeding cap 500 (split module rather than growing past 500 LOC)"
        );
    }
}

#[test]
fn test_files_respect_shrinking_loc_ratchet() {
    let root = repo_root();
    let ratchet: BTreeMap<&str, usize> = BTreeMap::from([
        ("crates/quepaxa/src/replica/content_tests.rs", 1410),
        ("crates/quepaxa/src/replica/proposing_tests.rs", 757),
        ("crates/quepaxa/src/replica/tests.rs", 1277),
        ("crates/quepaxa/tests/membership_api.rs", 732),
        ("crates/quepaxa-ffi/tests/abi_freeze.rs", 633),
        ("crates/quepaxa-ffi/tests/c_abi.rs", 1555),
        // Note: update or split if Wave 3A regression tests grow an existing kv-tokio test file past its cap.
        ("examples/kv-tokio/src/multi_node/audit_tests.rs", 705),
        ("examples/kv-tokio/src/peer_io/audit_tests.rs", 581),
        ("examples/kv-tokio/src/wal/audit_tests.rs", 950),
    ]);

    let files = collect_in_dirs(
        &root,
        &[
            "crates/quepaxa/src",
            "crates/quepaxa/tests",
            "crates/quepaxa-multi/src",
            "crates/quepaxa-multi/tests",
            "crates/quepaxa-ffi/tests",
            "crates/quepaxa-sim/tests",
            "examples/kv-tokio/src",
            "examples/kv-tokio/tests",
        ],
        "rs",
    );

    for path in files {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let in_tests_dir = path.components().any(|c| {
            let s = c.as_os_str().to_string_lossy();
            s == "tests" || s.ends_with("_tests")
        });
        if !(in_tests_dir || name.ends_with("tests.rs") || name.ends_with("_tests.rs")) {
            continue;
        }
        let rel = rel_path(&root, &path);
        let lines = fs::read_to_string(&path).unwrap().lines().count();
        let cap = ratchet.get(rel.as_str()).copied().unwrap_or(500);
        assert!(
            lines <= cap,
            "{rel} has {lines} lines, exceeding test-file cap {cap} (split into focused test module rather than appending)"
        );
    }
}

fn parse_deps_section(cargo_toml: &str) -> Vec<String> {
    let mut in_deps = false;
    let mut deps = Vec::new();
    for raw in cargo_toml.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            in_deps = line == "[dependencies]";
            continue;
        }
        if in_deps && let Some((k, _)) = line.split_once('=') {
            deps.push(k.trim().to_string());
        }
    }
    deps
}

#[test]
fn core_crate_stays_no_std_sans_io_single_dep() {
    let root = repo_root();
    for (crate_rel, expected_deps) in [
        ("crates/quepaxa", vec!["bytes".to_string()]),
        ("crates/quepaxa-multi", vec!["bytes".to_string(), "quepaxa".to_string()]),
    ] {
        let lib_rs = fs::read_to_string(root.join(crate_rel).join("src/lib.rs")).unwrap();
        assert!(lib_rs.contains("#![no_std]"), "{crate_rel}/src/lib.rs must retain #![no_std]");
        let mut deps =
            parse_deps_section(&fs::read_to_string(root.join(crate_rel).join("Cargo.toml")).unwrap());
        deps.sort();
        assert_eq!(deps, expected_deps, "{crate_rel} [dependencies] must contain only {expected_deps:?}");
    }

    let core_files = collect_in_dirs(&root, &["crates/quepaxa/src", "crates/quepaxa-multi/src"], "rs");
    for path in core_files {
        if is_test_only_file(&path) {
            continue;
        }
        let rel = rel_path(&root, &path);
        let prod = strip_non_prod_tokens(&fs::read_to_string(&path).unwrap());
        assert!(
            !prod.contains("std::") && !prod.contains("extern crate std"),
            "no_std violation in {rel}: production code references std"
        );
    }
}

#[test]
fn no_published_tokio_adapter_crate() {
    let root = repo_root();
    let kv_toml = fs::read_to_string(root.join("examples/kv-tokio/Cargo.toml")).unwrap();
    assert!(kv_toml.contains("publish = false"), "examples/kv-tokio must remain publish = false");
    assert!(
        !root.join("examples/kv-tokio/src/lib.rs").exists(),
        "examples/kv-tokio must stay an example binary, not a library crate"
    );

    let crates: BTreeSet<String> = fs::read_dir(root.join("crates"))
        .unwrap()
        .filter_map(|e| {
            let p = e.ok()?.path();
            p.is_dir().then(|| p.file_name()?.to_str().map(str::to_owned))?
        })
        .collect();
    let expected: BTreeSet<String> =
        ["quepaxa", "quepaxa-ffi", "quepaxa-multi", "quepaxa-sim"].into_iter().map(str::to_owned).collect();
    assert_eq!(crates, expected, "unexpected crate added under crates/");
}

#[test]
fn public_api_avoids_confusing_raft_glossary_terms() {
    let root = repo_root();
    let banned = ["lease_read", "read_index", "raft_term", "journal", "wal"];
    let mut api_files: Vec<PathBuf> = [
        "crates/quepaxa/src/lib.rs",
        "crates/quepaxa/src/api.rs",
        "crates/quepaxa/src/api/config.rs",
        "crates/quepaxa/src/inspect.rs",
        "crates/quepaxa/src/replica/api.rs",
    ]
    .into_iter()
    .map(|rel| root.join(rel))
    .collect();
    collect_files(&root.join("crates/quepaxa-multi/src"), "rs", &mut api_files);

    for path in api_files {
        if is_test_only_file(&path) {
            continue;
        }
        let rel = rel_path(&root, &path);
        let src = fs::read_to_string(&path).unwrap();
        for (idx, line) in src.lines().enumerate() {
            let trimmed = line.trim();
            if !["pub fn ", "pub struct ", "pub enum "].iter().any(|p| trimmed.starts_with(p)) {
                continue;
            }
            let decl = trimmed.to_ascii_lowercase();
            for term in banned {
                assert!(
                    !decl.contains(term),
                    "GLOSSARY.md violation at {rel}:{}: `{trimmed}` contains `{term}`",
                    idx + 1
                );
            }
        }
    }
}

#[test]
fn markdown_local_links_resolve() {
    let root = repo_root();
    let mut md_files = Vec::new();
    for entry in fs::read_dir(&root).unwrap() {
        let p = entry.unwrap().path();
        if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("md") {
            md_files.push(p);
        }
    }
    md_files.extend(collect_in_dirs(&root, &["docs", "crates", "examples", "scripts", "verification"], "md"));
    md_files.sort();

    for path in md_files {
        let base = path.parent().unwrap_or(&root);
        let text = fs::read_to_string(&path).unwrap();
        let mut in_fence = false;
        for (line_no, line) in text.lines().enumerate() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("```") {
                in_fence = !in_fence;
                continue;
            }
            if in_fence {
                continue;
            }
            let mut scan = line;
            while let Some(open) = scan.find("](") {
                let rest = &scan[open + 2..];
                let Some(close) = rest.find(')') else {
                    break;
                };
                let target = rest[..close].trim();
                scan = &rest[close + 1..];
                if target.is_empty()
                    || ["http://", "https://", "mailto:", "#"].iter().any(|p| target.starts_with(p))
                    || (target.contains("::") && !target.contains('/'))
                {
                    continue;
                }
                let target_path = target.split('#').next().unwrap_or("").trim();
                if target_path.is_empty() {
                    continue;
                }
                let resolved = base.join(target_path);
                assert!(
                    resolved.exists(),
                    "broken markdown link in {}:{}: `{target}` -> {}",
                    rel_path(&root, &path),
                    line_no + 1,
                    resolved.display()
                );
            }
        }
    }
}
