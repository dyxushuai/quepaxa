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
        || matches!(name, "bug_props.rs" | "test_hooks.rs")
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

fn balanced_end(s: &str, open: char, close: char) -> Option<usize> {
    let mut depth = 0usize;
    for (idx, ch) in s.char_indices() {
        if ch == open {
            depth += 1;
        } else if ch == close {
            depth -= 1;
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

fn is_test_only_cfg_pred(pred: &str) -> bool {
    let p = pred.trim();
    if p == "test" || p == "doctest" {
        return true;
    }
    let Some(inner) = p.strip_prefix("all(").and_then(|s| s.strip_suffix(')')) else {
        return false;
    };
    let (mut depth, mut start) = (0usize, 0usize);
    for (idx, ch) in inner.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                if inner[start..idx].trim() == "test" {
                    return true;
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    inner[start..].trim() == "test"
}

fn find_next_test_cfg(src: &str) -> Option<(usize, usize)> {
    let mut cursor = 0usize;
    while let Some(rel) = src[cursor..].find("#[cfg(") {
        let attr_start = cursor + rel;
        let pe = attr_start + 5 + balanced_end(&src[attr_start + 5..], '(', ')')?;
        let after_paren = src[pe + 1..].trim_start();
        let ws = src[pe + 1..].len() - after_paren.len();
        if after_paren.starts_with(']') && is_test_only_cfg_pred(&src[attr_start + 6..pe]) {
            return Some((attr_start, pe + 1 + ws + 1));
        }
        cursor = attr_start + 6;
    }
    None
}

fn skip_cfg_item(trimmed: &str) -> &str {
    let (mut paren_depth, mut bracket_depth) = (0usize, 0usize);
    for (idx, ch) in trimmed.char_indices() {
        match ch {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            ';' if paren_depth == 0 && bracket_depth == 0 => return &trimmed[idx + 1..],
            '{' if paren_depth == 0 && bracket_depth == 0 => {
                return balanced_end(&trimmed[idx..], '{', '}').map_or("", |end| &trimmed[idx + end + 1..]);
            }
            _ => {}
        }
    }
    ""
}

fn strip_cfg_test_blocks(src: &str) -> String {
    let mut result = String::with_capacity(src.len());
    let mut rest = src;
    while let Some((attr_start, attr_end)) = find_next_test_cfg(rest) {
        result.push_str(&rest[..attr_start]);
        rest = skip_cfg_item(rest[attr_end..].trim_start());
    }
    result.push_str(rest);
    result
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn read_ident(bytes: &[u8], start: usize) -> Option<(String, usize)> {
    let mut end = start;
    while end < bytes.len() && is_ident_byte(bytes[end]) {
        end += 1;
    }
    (end > start).then(|| (String::from_utf8_lossy(&bytes[start..end]).into_owned(), end))
}

fn parse_declared_top_modules(lib_rs_prod: &str) -> BTreeSet<String> {
    let mut mods = BTreeSet::new();
    let bytes = lib_rs_prod.as_bytes();
    let (mut i, mut depth) = (0, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            _ if depth == 0
                && bytes[i..].starts_with(b"mod")
                && (i == 0 || !is_ident_byte(bytes[i - 1]))
                && i + 3 < bytes.len()
                && bytes[i + 3].is_ascii_whitespace() =>
            {
                if let Some((name, end)) = read_ident(bytes, skip_ws(bytes, i + 3)) {
                    let k = skip_ws(bytes, end);
                    if k < bytes.len() && bytes[k] == b';' {
                        mods.insert(name);
                        i = k + 1;
                        continue;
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
            let j = skip_ws(bytes, i + 5);
            if bytes[j..].starts_with(b"::")
                && let Some((name, end)) = read_ident(bytes, skip_ws(bytes, j + 2))
            {
                if name != current && mods.contains(&name) {
                    deps.insert(name);
                }
                i = end;
                continue;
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

fn non_trivial_sccs(crate_src: &Path, entry_file: &str, label: &str) -> Vec<Vec<String>> {
    let entry_rs = fs::read_to_string(crate_src.join(entry_file))
        .unwrap_or_else(|e| panic!("read {label}/{entry_file}: {e}"));
    let mods = parse_declared_top_modules(&strip_non_prod_tokens(&entry_rs));
    assert!(!mods.is_empty(), "{label}: no top-level modules found in {entry_file}");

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
    for (rel_src, entry_file) in [
        ("crates/quepaxa/src", "lib.rs"),
        ("crates/quepaxa-multi/src", "lib.rs"),
        ("crates/quepaxa-ffi/src", "lib.rs"),
        ("crates/quepaxa-sim/src", "lib.rs"),
        ("examples/kv-tokio/src", "main.rs"),
    ] {
        let sccs = non_trivial_sccs(&root.join(rel_src), entry_file, rel_src);
        assert!(sccs.is_empty(), "{rel_src}: top-level module dependency cycles: {sccs:?}");
    }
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
    for i in 0..bytes.len() {
        if bytes[i..].starts_with(b"fn")
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && i + 2 < bytes.len()
            && bytes[i + 2].is_ascii_whitespace()
            && read_ident(bytes, skip_ws(bytes, i + 2)).is_some_and(|(name, _)| name == method)
        {
            return true;
        }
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
