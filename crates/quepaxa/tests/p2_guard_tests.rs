//! Regression tests for P2 architecture and module-graph guard hardening.

#[path = "common/arch_guards.rs"]
mod arch_guards;

use std::collections::BTreeSet;
use std::path::Path;

use arch_guards::{SAFETY_FILES, collect_crate_module_refs, module_path_of, strip_non_prod_tokens};

#[test]
fn strip_non_prod_tokens_handles_quotes_raw_strings_and_lifetimes() {
    let src = r####"
        fn f<'a, 'b: 'a>(x: &'a str, y: &'static str) -> &'b str {
            let q = '"';
            let bq = b'"';
            let esc = '\'';
            let bs = '\\';
            let hx = '\x22';
            let u = '\u{22}';
            let raw0 = r"std::ignored \backslash";
            let raw1 = r#"std::also_ignored "quoted" \"#;
            let braw = br"std::ignored_bytes";
            let craw = cr#"std::ignored_c"#;
            let cstr = c"std::ignored_cstr";
            let real = std::mem::size_of::<u8>();
            x
        }
    "####;

    let stripped = strip_non_prod_tokens(src);
    assert!(stripped.contains("'a"), "lifetime 'a must survive stripping: {stripped}");
    assert!(stripped.contains("'b"), "lifetime 'b must survive stripping: {stripped}");
    assert!(stripped.contains("'static"), "lifetime 'static must survive stripping: {stripped}");
    assert!(
        stripped.contains("std::mem::size_of"),
        "char '\"' and raw strings must not swallow real code: {stripped}"
    );
    assert!(!stripped.contains("std::ignored"), "raw0 must be stripped: {stripped}");
    assert!(!stripped.contains("std::also_ignored"), "raw1 must be stripped: {stripped}");
    assert!(!stripped.contains("std::ignored_bytes"), "br\"...\" must be stripped: {stripped}");
    assert!(!stripped.contains("std::ignored_c"), "cr#\"...\"# must be stripped: {stripped}");
    assert!(!stripped.contains("std::ignored_cstr"), "c\"...\" must be stripped: {stripped}");
}

#[test]
fn collect_crate_module_refs_handles_braced_imports_and_super_paths() {
    let mods: BTreeSet<String> =
        ["alpha", "beta", "gamma", "delta", "sub"].into_iter().map(str::to_owned).collect();

    let top_mod_src = r#"
        use crate::{alpha, beta::Item, gamma::{A, B}, self};
        use super::{delta, sub::Thing};
        fn helper() -> super::alpha::T { todo!() }
    "#;
    let mut deps = BTreeSet::new();
    collect_crate_module_refs(top_mod_src, &mods, "current", 1, &mut deps);
    assert_eq!(deps, ["alpha", "beta", "delta", "gamma", "sub"].into_iter().map(str::to_owned).collect());

    // A depth-2 submodule (`current::nested`) referencing `super::sub` stays within `current`,
    // whereas `super::super::sub` and `super::{super::alpha, beta}` resolve to crate top-level.
    let sub_mod_src = r#"
        use super::sub;
        use super::gamma::LocalOnly;
        use super::{super::alpha, beta};
        fn call() -> super::super::delta::Out { todo!() }
    "#;
    let mut sub_deps = BTreeSet::new();
    collect_crate_module_refs(sub_mod_src, &mods, "current", 2, &mut sub_deps);
    assert_eq!(
        sub_deps,
        ["alpha", "delta"].into_iter().map(str::to_owned).collect(),
        "depth-2 super:: must only record crate-level edges when reaching crate root"
    );
}

#[test]
fn module_path_of_resolves_mod_rs_and_nested_files() {
    let root = Path::new("/repo/crates/quepaxa/src");
    assert_eq!(module_path_of(root, Path::new("/repo/crates/quepaxa/src/lib.rs")), Vec::<String>::new());
    assert_eq!(module_path_of(root, Path::new("/repo/crates/quepaxa/src/api.rs")), vec!["api"]);
    assert_eq!(module_path_of(root, Path::new("/repo/crates/quepaxa/src/replica/mod.rs")), vec!["replica"]);
    assert_eq!(
        module_path_of(root, Path::new("/repo/crates/quepaxa/src/replica/log_state/watermarks.rs")),
        vec!["replica", "log_state", "watermarks"]
    );
}

#[test]
fn safety_files_include_expanded_timing_free_submodules() {
    for required in [
        "crates/quepaxa/src/api/error.rs",
        "crates/quepaxa/src/probe.rs",
        "crates/quepaxa/src/replica/custody.rs",
        "crates/quepaxa/src/replica/entries/back.rs",
        "crates/quepaxa/src/replica/log_state.rs",
        "crates/quepaxa/src/replica/log_state/inspect.rs",
        "crates/quepaxa/src/replica/log_state/replay.rs",
        "crates/quepaxa/src/replica/log_state/watermarks.rs",
        "crates/quepaxa/src/replica/rules.rs",
        "crates/quepaxa-multi/src/guide.rs",
        "crates/quepaxa-multi/src/shard/config.rs",
    ] {
        assert!(SAFETY_FILES.contains(&required), "{required} missing from SAFETY_FILES");
    }
}
