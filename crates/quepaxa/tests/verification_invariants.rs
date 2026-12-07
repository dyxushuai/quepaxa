//! Executable verification invariants for module acyclicity, canaries, and accepted mutants.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
        .map(|r| r.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == "target" || n == ".git") {
                continue;
            }
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn is_test_only_file(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    name.ends_with("tests.rs")
        || name.ends_with("_tests.rs")
        || name.ends_with("proofs.rs")
        || matches!(name, "bug_props.rs" | "slot_sim.rs")
        || path.components().any(|c| {
            let s = c.as_os_str().to_string_lossy();
            s == "tests" || s == "tla_traces" || s.ends_with("_tests")
        })
}

/// Strips comments, string literals, and `#[cfg(test)]` blocks so dependency
/// inspection examines production executable Rust tokens only.
fn strip_non_prod_tokens(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let mut line_comment = false;
    let mut block_depth = 0usize;
    let mut in_string = false;
    let mut raw_hashes: Option<usize> = None;

    while i < bytes.len() {
        if line_comment {
            if bytes[i] == b'\n' {
                line_comment = false;
                out.push(b'\n');
            }
            i += 1;
            continue;
        }
        if block_depth > 0 {
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                block_depth += 1;
                i += 2;
            } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                block_depth -= 1;
                i += 2;
            } else {
                if bytes[i] == b'\n' {
                    out.push(b'\n');
                }
                i += 1;
            }
            continue;
        }
        if let Some(hashes) = raw_hashes {
            if bytes[i] == b'"'
                && i + hashes < bytes.len()
                && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
            {
                raw_hashes = None;
                i += 1 + hashes;
            } else {
                if bytes[i] == b'\n' {
                    out.push(b'\n');
                }
                i += 1;
            }
            continue;
        }
        if in_string {
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                in_string = false;
            } else if bytes[i] == b'\n' {
                out.push(b'\n');
            }
            i += 1;
            continue;
        }

        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            line_comment = true;
            i += 2;
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            block_depth = 1;
            i += 2;
            continue;
        }
        if bytes[i] == b'r' && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric()) {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j] == b'#' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'"' && j > i + 1 {
                raw_hashes = Some(j - (i + 1));
                out.push(b' ');
                i = j + 1;
                continue;
            }
        }
        if bytes[i] == b'"' {
            in_string = true;
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }

    strip_cfg_test_blocks(&String::from_utf8_lossy(&out))
}

fn strip_cfg_test_blocks(src: &str) -> String {
    let mut result = String::with_capacity(src.len());
    let mut rest = src;
    while let Some(pos) = rest.find("#[cfg(test)]") {
        result.push_str(&rest[..pos]);
        let after_attr = &rest[pos + "#[cfg(test)]".len()..];
        let trimmed = after_attr.trim_start();
        if let Some(semi) = trimmed.find(';')
            && !trimmed[..semi].contains('{')
        {
            rest = &trimmed[semi + 1..];
            continue;
        }
        if let Some(open) = trimmed.find('{') {
            let mut depth = 0usize;
            let mut end = None;
            for (idx, ch) in trimmed[open..].char_indices() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            end = Some(open + idx + 1);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            if let Some(end_idx) = end {
                rest = &trimmed[end_idx..];
                continue;
            }
        }
        break;
    }
    result.push_str(rest);
    result
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn parse_declared_top_modules(lib_rs_prod: &str) -> BTreeSet<String> {
    let mut mods = BTreeSet::new();
    let bytes = lib_rs_prod.as_bytes();
    let mut i = 0;
    let mut depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            _ if depth == 0 && bytes[i..].starts_with(b"mod") => {
                let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
                let next_ok = i + 3 < bytes.len() && bytes[i + 3].is_ascii_whitespace();
                if prev_ok && next_ok {
                    let mut j = i + 3;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let start = j;
                    while j < bytes.len() && is_ident_byte(bytes[j]) {
                        j += 1;
                    }
                    if j > start {
                        let mut k = j;
                        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                            k += 1;
                        }
                        if k < bytes.len() && bytes[k] == b';' {
                            mods.insert(String::from_utf8_lossy(&bytes[start..j]).into_owned());
                            i = k + 1;
                            continue;
                        }
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    mods
}

fn collect_crate_module_refs(
    prod: &str,
    mods: &BTreeSet<String>,
    current: &str,
    deps: &mut BTreeSet<String>,
) {
    let bytes = prod.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"crate")
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && (i + 5 == bytes.len() || !is_ident_byte(bytes[i + 5]))
        {
            let mut j = i + 5;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if bytes[j..].starts_with(b"::") {
                j += 2;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                let start = j;
                while j < bytes.len() && is_ident_byte(bytes[j]) {
                    j += 1;
                }
                if j > start {
                    let name = String::from_utf8_lossy(&bytes[start..j]);
                    if name != current && mods.contains(name.as_ref()) {
                        deps.insert(name.into_owned());
                    }
                    i = j;
                    continue;
                }
            }
        }
        i += 1;
    }
}

struct TarjanState {
    next_index: usize,
    indices: BTreeMap<String, usize>,
    lowlink: BTreeMap<String, usize>,
    on_stack: BTreeSet<String>,
    stack: Vec<String>,
    sccs: Vec<Vec<String>>,
}

fn tarjan_scc(node: &str, graph: &BTreeMap<String, BTreeSet<String>>, state: &mut TarjanState) {
    let idx = state.next_index;
    state.next_index += 1;
    state.indices.insert(node.to_owned(), idx);
    state.lowlink.insert(node.to_owned(), idx);
    state.stack.push(node.to_owned());
    state.on_stack.insert(node.to_owned());

    if let Some(neighbors) = graph.get(node) {
        for next in neighbors {
            if !state.indices.contains_key(next) {
                tarjan_scc(next, graph, state);
                let low = state.lowlink[node].min(state.lowlink[next]);
                state.lowlink.insert(node.to_owned(), low);
            } else if state.on_stack.contains(next) {
                let low = state.lowlink[node].min(state.indices[next]);
                state.lowlink.insert(node.to_owned(), low);
            }
        }
    }

    if state.lowlink[node] == idx {
        let mut comp = Vec::new();
        while let Some(w) = state.stack.pop() {
            state.on_stack.remove(&w);
            comp.push(w.clone());
            if w == node {
                break;
            }
        }
        if comp.len() > 1 || graph.get(node).is_some_and(|n| n.contains(node)) {
            comp.sort();
            state.sccs.push(comp);
        }
    }
}

fn non_trivial_sccs(crate_src: &Path, label: &str) -> Vec<Vec<String>> {
    let lib_rs = fs::read_to_string(crate_src.join("lib.rs")).expect("read lib.rs");
    let mods = parse_declared_top_modules(&strip_non_prod_tokens(&lib_rs));
    assert!(!mods.is_empty(), "{label}: no top-level modules found in lib.rs");

    let mut graph: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in &mods {
        let mut files = Vec::new();
        let file_mod = crate_src.join(format!("{m}.rs"));
        if file_mod.is_file() {
            files.push(file_mod);
        }
        let dir_mod = crate_src.join(m);
        if dir_mod.is_dir() {
            collect_rs_files(&dir_mod, &mut files);
        }
        let mut deps = BTreeSet::new();
        for path in files {
            if is_test_only_file(&path) {
                continue;
            }
            let src = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let prod = strip_non_prod_tokens(&src);
            collect_crate_module_refs(&prod, &mods, m, &mut deps);
        }
        graph.insert(m.clone(), deps);
    }

    let mut state = TarjanState {
        next_index: 0,
        indices: BTreeMap::new(),
        lowlink: BTreeMap::new(),
        on_stack: BTreeSet::new(),
        stack: Vec::new(),
        sccs: Vec::new(),
    };
    for m in graph.keys() {
        if !state.indices.contains_key(m) {
            tarjan_scc(m, &graph, &mut state);
        }
    }
    state.sccs.sort();
    state.sccs
}

#[test]
fn top_level_module_dependencies_are_acyclic() {
    let root = repo_root();
    // Shrinking SCC ratchet: `quepaxa` has one pre-existing `{api, batch, codec, schedule}` SCC;
    // no new module cycles may be introduced, and shrinking/breaking this SCC continues to pass.
    let core_sccs = non_trivial_sccs(&root.join("crates/quepaxa/src"), "crates/quepaxa/src");
    let allowed_core: BTreeSet<Vec<String>> =
        [vec!["api".to_owned(), "batch".to_owned(), "codec".to_owned(), "schedule".to_owned()]]
            .into_iter()
            .collect();
    let unexpected_core: Vec<_> = core_sccs.into_iter().filter(|scc| !allowed_core.contains(scc)).collect();
    assert!(
        unexpected_core.is_empty(),
        "crates/quepaxa/src: new top-level module dependency cycles: {unexpected_core:?}"
    );

    let multi_sccs = non_trivial_sccs(&root.join("crates/quepaxa-multi/src"), "crates/quepaxa-multi/src");
    assert!(
        multi_sccs.is_empty(),
        "crates/quepaxa-multi/src: top-level module dependency cycles: {multi_sccs:?}"
    );
}

#[test]
fn canaries_tsv_and_patches_match_bidirectionally() {
    let root = repo_root();
    let tsv_text = fs::read_to_string(root.join("verification/canaries.tsv")).expect("read canaries.tsv");
    let mut tsv_names = BTreeSet::new();
    for (idx, raw) in tsv_text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name = line.split('\t').next().expect("canary name").trim();
        assert!(!name.is_empty(), "empty canary name in canaries.tsv:{}", idx + 1);
        assert!(tsv_names.insert(name.to_owned()), "duplicate canary `{name}` in canaries.tsv");
    }

    let mut patch_stems = BTreeSet::new();
    for entry in fs::read_dir(root.join("verification/canaries")).expect("read verification/canaries") {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|e| e.to_str()) == Some("patch") {
            let stem = path.file_stem().and_then(|s| s.to_str()).expect("utf8 patch stem");
            patch_stems.insert(stem.to_owned());
        }
    }

    let only_tsv: Vec<_> = tsv_names.difference(&patch_stems).cloned().collect();
    let only_patches: Vec<_> = patch_stems.difference(&tsv_names).cloned().collect();
    assert!(
        only_tsv.is_empty() && only_patches.is_empty(),
        "canary mismatch: only in canaries.tsv={only_tsv:?}, only in patches={only_patches:?}"
    );
}

fn contains_fn_def(src: &str, method: &str) -> bool {
    let bytes = src.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"fn")
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && i + 2 < bytes.len()
            && bytes[i + 2].is_ascii_whitespace()
        {
            let mut j = i + 2;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            let start = j;
            while j < bytes.len() && is_ident_byte(bytes[j]) {
                j += 1;
            }
            if &src[start..j] == method {
                return true;
            }
        }
        i += 1;
    }
    false
}

#[test]
fn mutants_accepted_entries_reference_existing_files_and_functions() {
    let root = repo_root();
    let text = fs::read_to_string(root.join("verification/mutants-accepted.txt"))
        .expect("read mutants-accepted.txt");

    for (idx, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line_no = idx + 1;
        let (rel, desc) = line.split_once(": ").unwrap_or_else(|| {
            panic!("mutants-accepted.txt:{line_no}: expected `file: description`, got `{line}`")
        });
        let path = root.join(rel.trim());
        assert!(path.is_file(), "mutants-accepted.txt:{line_no}: missing file `{}`", rel.trim());

        if let Some((_, fn_path)) = desc.rsplit_once(" in ") {
            let method = fn_path.trim().rsplit("::").next().unwrap_or("").trim();
            assert!(!method.is_empty(), "mutants-accepted.txt:{line_no}: empty function name in `{line}`");
            let src = fs::read_to_string(&path).expect("read mutant target file");
            assert!(
                contains_fn_def(&src, method),
                "mutants-accepted.txt:{line_no}: `fn {method}` not found in `{}`",
                rel.trim()
            );
        }
    }
}
