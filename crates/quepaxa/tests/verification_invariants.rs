//! Executable verification invariants for module acyclicity, canaries, and accepted mutants.

#[path = "common/arch_guards.rs"]
mod arch_guards;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use arch_guards::{
    collect_crate_module_refs, collect_files, is_ident_byte, is_test_only_file, module_path_of, read_ident,
    repo_root, skip_ws, strip_non_prod_tokens,
};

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
            collect_files(&dir_mod, "rs", &mut files);
        }
        let mut deps = BTreeSet::new();
        for path in files {
            if is_test_only_file(&path) {
                continue;
            }
            let src = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let prod = strip_non_prod_tokens(&src);
            let depth = module_path_of(crate_src, &path).len();
            collect_crate_module_refs(&prod, &mods, m, depth, &mut deps);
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

fn collect_replica_sibling_refs(
    prod: &str,
    siblings: &BTreeSet<String>,
    current: &str,
    rel_depth: usize,
    deps: &mut BTreeSet<String>,
) {
    let bytes = prod.as_bytes();
    let record_braced = |mut k: usize, deps: &mut BTreeSet<String>| {
        if bytes.get(k) == Some(&b'{') {
            k += 1;
            while k < bytes.len() && bytes[k] != b'}' {
                k = skip_ws(bytes, k);
                if let Some((name, end)) = read_ident(bytes, k) {
                    if name != current && siblings.contains(&name) {
                        deps.insert(name);
                    }
                    k = end;
                } else {
                    k += 1;
                }
            }
        } else if let Some((name, _)) = read_ident(bytes, k)
            && name != current
            && siblings.contains(&name)
        {
            deps.insert(name);
        }
    };
    let mut i = 0;
    while i < bytes.len() {
        let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
        if prev_ok && bytes[i..].starts_with(b"crate") && !bytes.get(i + 5).is_some_and(|&b| is_ident_byte(b))
        {
            let j = skip_ws(bytes, i + 5);
            if bytes[j..].starts_with(b"::")
                && let Some((name, end)) = read_ident(bytes, skip_ws(bytes, j + 2))
                && name == "replica"
            {
                let k = skip_ws(bytes, end);
                if bytes[k..].starts_with(b"::") {
                    record_braced(skip_ws(bytes, k + 2), deps);
                }
            }
        } else if prev_ok
            && rel_depth > 0
            && bytes[i..].starts_with(b"super")
            && !bytes.get(i + 5).is_some_and(|&b| is_ident_byte(b))
        {
            let mut k = i;
            let mut rem = rel_depth;
            while rem > 0
                && bytes[k..].starts_with(b"super")
                && !bytes.get(k + 5).is_some_and(|&b| is_ident_byte(b))
            {
                let j = skip_ws(bytes, k + 5);
                if !bytes[j..].starts_with(b"::") {
                    break;
                }
                k = skip_ws(bytes, j + 2);
                rem -= 1;
            }
            if rem == 0 {
                record_braced(k, deps);
            }
        }
        i += 1;
    }
}

#[test]
fn replica_submodule_scc_respects_ratchet() {
    // Enforces acyclic direct imports (`super::` / `crate::replica::`) between
    // `crates/quepaxa/src/replica/` submodules. `impl Replica` method-call coupling
    // across files is tracked separately.

    let replica_dir = repo_root().join("crates/quepaxa/src/replica");
    let mod_rs = fs::read_to_string(replica_dir.join("mod.rs")).expect("read replica/mod.rs");
    let siblings = parse_declared_top_modules(&strip_non_prod_tokens(&mod_rs));
    assert!(!siblings.is_empty(), "no submodules declared in replica/mod.rs");

    let mut graph: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in &siblings {
        let mut files = Vec::new();
        let file_mod = replica_dir.join(format!("{m}.rs"));
        if file_mod.is_file() {
            files.push(file_mod);
        }
        let dir_mod = replica_dir.join(m);
        if dir_mod.is_dir() {
            collect_files(&dir_mod, "rs", &mut files);
        }
        let mut deps = BTreeSet::new();
        for path in files {
            if is_test_only_file(&path) {
                continue;
            }
            let src = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let prod = strip_non_prod_tokens(&src);
            let rel_depth = module_path_of(&replica_dir, &path).len();
            collect_replica_sibling_refs(&prod, &siblings, m, rel_depth, &mut deps);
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
    assert!(state.sccs.is_empty(), "replica submodule import cycles detected: {:?}", state.sccs);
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
