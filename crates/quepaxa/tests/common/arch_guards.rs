//! Shared lexical, module-graph, and path helpers for architecture and verification guards.

#![allow(dead_code, reason = "each test binary uses a subset of shared helpers")]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

pub const SAFETY_FILES: &[&str] = &[
    "crates/quepaxa/src/api/error.rs",
    "crates/quepaxa/src/batch.rs",
    "crates/quepaxa/src/batch/wire.rs",
    "crates/quepaxa/src/codec.rs",
    "crates/quepaxa/src/codec/io.rs",
    "crates/quepaxa/src/content.rs",
    "crates/quepaxa/src/core_state.rs",
    "crates/quepaxa/src/crc.rs",
    "crates/quepaxa/src/dedup.rs",
    "crates/quepaxa/src/durable.rs",
    "crates/quepaxa/src/frame.rs",
    "crates/quepaxa/src/guide.rs",
    "crates/quepaxa/src/inspect.rs",
    "crates/quepaxa/src/probe.rs",
    "crates/quepaxa/src/proposal.rs",
    "crates/quepaxa/src/proposer.rs",
    "crates/quepaxa/src/recorder.rs",
    "crates/quepaxa/src/replica/custody.rs",
    "crates/quepaxa/src/replica/entries/back.rs",
    "crates/quepaxa/src/replica/gate.rs",
    "crates/quepaxa/src/replica/log_state.rs",
    "crates/quepaxa/src/replica/log_state/inspect.rs",
    "crates/quepaxa/src/replica/log_state/replay.rs",
    "crates/quepaxa/src/replica/log_state/watermarks.rs",
    "crates/quepaxa/src/replica/reservation.rs",
    "crates/quepaxa/src/replica/rules.rs",
    "crates/quepaxa/src/rng.rs",
    "crates/quepaxa/src/schedule.rs",
    "crates/quepaxa/src/wire.rs",
    "crates/quepaxa-multi/src/budget.rs",
    "crates/quepaxa-multi/src/guide.rs",
    "crates/quepaxa-multi/src/lifecycle.rs",
    "crates/quepaxa-multi/src/metrics.rs",
    "crates/quepaxa-multi/src/outbound.rs",
    "crates/quepaxa-multi/src/persist.rs",
    "crates/quepaxa-multi/src/routing.rs",
    "crates/quepaxa-multi/src/shard/config.rs",
    "crates/quepaxa-multi/src/types.rs",
];

pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(2).expect("repo root").to_path_buf()
}

pub fn collect_files(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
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
            collect_files(&path, ext, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some(ext) {
            out.push(path);
        }
    }
}

pub fn is_test_only_file(path: &Path) -> bool {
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

pub fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

pub fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

pub fn read_ident(bytes: &[u8], start: usize) -> Option<(String, usize)> {
    let mut end = start;
    while end < bytes.len() && is_ident_byte(bytes[end]) {
        end += 1;
    }
    (end > start).then(|| (String::from_utf8_lossy(&bytes[start..end]).into_owned(), end))
}

fn skip_char_literal(src: &str, quote_idx: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    if quote_idx + 1 >= bytes.len() {
        return None;
    }
    if bytes[quote_idx + 1] == b'\\' {
        if quote_idx + 2 >= bytes.len() || matches!(bytes[quote_idx + 2], b'\n' | b'\r') {
            return None;
        }
        let limit = (quote_idx + 15).min(bytes.len());
        for (k, &b) in bytes.iter().enumerate().take(limit).skip(quote_idx + 3) {
            if matches!(b, b'\n' | b'\r') {
                return None;
            }
            if b == b'\'' {
                return Some(k + 1);
            }
        }
        return None;
    }
    let ch = src[quote_idx + 1..].chars().next()?;
    if matches!(ch, '\'' | '\n' | '\r') {
        return None;
    }
    let after = quote_idx + 1 + ch.len_utf8();
    (bytes.get(after) == Some(&b'\'')).then_some(after + 1)
}

fn raw_string_prefix(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    if i > 0 && is_ident_byte(bytes[i - 1]) {
        return None;
    }
    let prefix_len = if bytes[i] == b'r' {
        1
    } else if i + 1 < bytes.len() && matches!(bytes[i], b'b' | b'c') && bytes[i + 1] == b'r' {
        2
    } else {
        return None;
    };
    let mut j = i + prefix_len;
    while j < bytes.len() && bytes[j] == b'#' {
        j += 1;
    }
    (j < bytes.len() && bytes[j] == b'"').then_some((j - (i + prefix_len), j + 1))
}

/// Strips comments, string/char literals (preserving lifetimes), and test-only `#[cfg(...)]`
/// items so checks inspect production executable Rust tokens only.
pub fn strip_non_prod_tokens(src: &str) -> String {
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
            if bytes[i..].starts_with(b"/*") {
                block_depth += 1;
                i += 2;
            } else if bytes[i..].starts_with(b"*/") {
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
                if bytes[i + 1] == b'\n' {
                    out.push(b'\n');
                }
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

        if bytes[i..].starts_with(b"//") {
            line_comment = true;
            i += 2;
            continue;
        }
        if bytes[i..].starts_with(b"/*") {
            block_depth = 1;
            i += 2;
            continue;
        }
        if let Some((hashes, start)) = raw_string_prefix(bytes, i) {
            raw_hashes = Some(hashes);
            out.push(b' ');
            i = start;
            continue;
        }
        let not_ident_prev = i == 0 || !is_ident_byte(bytes[i - 1]);
        if not_ident_prev && matches!(bytes[i], b'b' | b'c') && bytes.get(i + 1) == Some(&b'"') {
            in_string = true;
            out.push(b' ');
            i += 2;
            continue;
        }
        if not_ident_prev
            && bytes[i] == b'b'
            && bytes.get(i + 1) == Some(&b'\'')
            && let Some(end) = skip_char_literal(src, i + 1)
        {
            out.push(b' ');
            i = end;
            continue;
        }
        if bytes[i] == b'\''
            && let Some(end) = skip_char_literal(src, i)
        {
            out.push(b' ');
            i = end;
            continue;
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

pub fn strip_cfg_test_blocks(src: &str) -> String {
    let mut result = String::with_capacity(src.len());
    let mut rest = src;
    while let Some((attr_start, attr_end)) = find_next_test_cfg(rest) {
        result.push_str(&rest[..attr_start]);
        rest = skip_cfg_item(rest[attr_end..].trim_start());
    }
    result.push_str(rest);
    result
}

pub fn module_path_of(crate_src: &Path, file_path: &Path) -> Vec<String> {
    let rel = file_path.strip_prefix(crate_src).expect("file under crate src");
    let mut parts: Vec<String> = Vec::new();
    let comps: Vec<_> = rel.components().collect();
    for (idx, comp) in comps.iter().enumerate() {
        let s = comp.as_os_str().to_string_lossy();
        if idx + 1 == comps.len() {
            if !matches!(s.as_ref(), "mod.rs" | "lib.rs" | "main.rs") {
                let stem = file_path.file_stem().and_then(|x| x.to_str()).unwrap_or(&s);
                parts.push(stem.to_owned());
            }
        } else {
            parts.push(s.into_owned());
        }
    }
    parts
}

fn prev_non_ws_is_colon_or_dot(bytes: &[u8], mut k: usize) -> bool {
    while k > 0 && bytes[k - 1].is_ascii_whitespace() {
        k -= 1;
    }
    k > 0 && matches!(bytes[k - 1], b':' | b'.')
}

fn skip_use_item_tail(bytes: &[u8], mut k: usize) -> usize {
    let mut depth = 0usize;
    while k < bytes.len() {
        match bytes[k] {
            b'{' => depth += 1,
            b'}' if depth == 0 => return k,
            b'}' => depth -= 1,
            b',' | b';' if depth == 0 => return k,
            _ => {}
        }
        k += 1;
    }
    k
}

fn parse_path_after_colons(
    bytes: &[u8],
    pos: usize,
    depth: usize,
    mods: &BTreeSet<String>,
    current: &str,
    deps: &mut BTreeSet<String>,
) -> usize {
    let mut k = skip_ws(bytes, pos);
    if k >= bytes.len() {
        return k;
    }
    if bytes[k] == b'{' {
        k += 1;
        while k < bytes.len() {
            k = skip_ws(bytes, k);
            if k >= bytes.len() {
                return k;
            }
            if bytes[k] == b'}' {
                return k + 1;
            }
            if bytes[k] == b',' {
                k += 1;
                continue;
            }
            if let Some((name, end)) = read_ident(bytes, k) {
                let after = skip_ws(bytes, end);
                if name == "super" && depth > 0 && bytes[after..].starts_with(b"::") {
                    k = parse_path_after_colons(bytes, after + 2, depth - 1, mods, current, deps);
                    k = skip_use_item_tail(bytes, k);
                    continue;
                }
                if depth == 0 && name != "self" && name != "super" && name != current && mods.contains(&name)
                {
                    deps.insert(name);
                }
                k = skip_use_item_tail(bytes, end);
            } else {
                k = skip_use_item_tail(bytes, k + 1);
            }
        }
        return k;
    }
    if let Some((name, end)) = read_ident(bytes, k) {
        let after = skip_ws(bytes, end);
        if name == "super" && depth > 0 && bytes[after..].starts_with(b"::") {
            return parse_path_after_colons(bytes, after + 2, depth - 1, mods, current, deps);
        }
        if depth == 0 && name != "self" && name != "super" && name != current && mods.contains(&name) {
            deps.insert(name);
        }
        return end;
    }
    k
}

pub fn collect_crate_module_refs(
    prod: &str,
    mods: &BTreeSet<String>,
    current: &str,
    mod_depth: usize,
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
            if bytes[j..].starts_with(b"::") {
                i = parse_path_after_colons(bytes, j + 2, 0, mods, current, deps);
                continue;
            }
        } else if mod_depth > 0
            && bytes[i..].starts_with(b"super")
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && (i + 5 == bytes.len() || !is_ident_byte(bytes[i + 5]))
            && !prev_non_ws_is_colon_or_dot(bytes, i)
        {
            let j = skip_ws(bytes, i + 5);
            if bytes[j..].starts_with(b"::") {
                i = parse_path_after_colons(bytes, j + 2, mod_depth - 1, mods, current, deps);
                continue;
            }
        }
        i += 1;
    }
}
