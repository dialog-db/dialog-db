//! A rule has one identity in whatever order its premises are written and
//! whatever its variables are called, and two rules that differ have two
//! (#2249): over rules whose parts are alike, where nothing but how the
//! variables are joined tells them apart.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use dialog_notation::{Analyzer, Step, compiler::check};

const CONCEPTS: &str = "
(concept :p/is :the xyz.p/is :as text)
(concept :p/to :the xyz.p/to :as entity)
(concept :p/by :the xyz.p/by :as entity)
(concept :p/n :the xyz.p/n :as natural)
(concept :p/held :the xyz.p/held :as any)
(concept :p/kept :the xyz.p/kept :as any)
(concept :p/list :the xyz.p/list :as any)
(concept :p/all :the xyz.p/all :as any)
(concept :p/out :the xyz.p/out :as text)";

/// A splitmix64 stream: the same writings every run.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % bound as u64) as usize
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            items.swap(at, self.below(at + 1));
        }
    }
}

/// The identity of the rule `written`: its head, then its premises.
fn identity(analyzer: &Analyzer, written: &[String]) -> String {
    let body = written.join(" ");
    let text = format!("{CONCEPTS} (rule {body})");
    let checked = check(analyzer, &text);
    let said: Vec<&str> = checked
        .diagnostics()
        .iter()
        .map(|it| it.message.as_str())
        .collect();
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this().to_string()),
        _ => None,
    });
    rule.unwrap_or_else(|| panic!("{body}: {said:?}"))
}

/// The rule `written` with its premises in another order and its variables but
/// `?p` and `?v` called otherwise.
fn rewritten(written: &[String], random: &mut Random) -> Vec<String> {
    let mut names: BTreeSet<&str> = BTreeSet::new();
    let ends = |rest: &str| {
        let end = |at: char| !at.is_ascii_alphanumeric();
        rest.find(end).unwrap_or(rest.len())
    };
    for premise in written {
        for rest in premise.split('?').skip(1) {
            names.insert(&rest[..ends(rest)]);
        }
    }
    let names: Vec<&str> = names
        .into_iter()
        .filter(|it| !matches!(*it, "p" | "v"))
        .collect();
    let mut called: Vec<String> = (0..names.len()).map(|at| format!("w{at}")).collect();
    random.shuffle(&mut called);
    let called: BTreeMap<&str, String> = names.into_iter().zip(called).collect();
    let renamed = written.iter().map(|premise| {
        let mut parts = premise.split('?');
        let mut text = parts.next().unwrap_or_default().to_string();
        for rest in parts {
            let (name, after) = rest.split_at(ends(rest));
            text += "?";
            text += called.get(name).map_or(name, String::as_str);
            text += after;
        }
        text
    });
    let mut renamed: Vec<String> = renamed.collect();
    random.shuffle(&mut renamed[1..]);
    renamed
}

/// The rule that concludes the text of `?p` where `premises` hold.
fn rule(premises: impl IntoIterator<Item = String>) -> Vec<String> {
    let trunk = ["(deduce (?p :p/out ?v))", "(?p :p/is ?v)"].map(String::from);
    trunk.into_iter().chain(premises).collect()
}

/// Each of `count` variables `?a0`, `?a1`, … to the one `next` gives.
fn joined(count: usize, next: impl Fn(usize) -> usize) -> Vec<String> {
    let step = |at| format!("(?a{at} :p/to* ?a{})", next(at));
    rule((0..count).map(step))
}

/// Four branches of `?p`, each what `branch` writes for its number.
fn branches(branch: impl Fn(usize) -> String) -> Vec<String> {
    rule((0..4).flat_map(|at| {
        let to = format!("(?p :p/to* ?a{at})");
        [to].into_iter()
            .chain(branch(at).split('\n').map(String::from).collect::<Vec<_>>())
    }))
}

/// The rule that concludes the set of the pairs of `count` variables, each
/// paired with the one `next` gives, where each is read alike.
fn paired(count: usize, next: impl Fn(usize) -> usize) -> Vec<String> {
    let pairs: Vec<String> = (0..count)
        .map(|at| format!("[?a{at} ?a{}]", next(at)))
        .collect();
    let mut written = rule((0..count).map(|at| format!("(_ :p/kept* ?a{at})")));
    written[0] = format!("(deduce (?p :p/all* #{{{}}}))", pairs.join(" "));
    written
}

/// Rules that differ, by what each is.
fn rules() -> Vec<(&'static str, Vec<String>)> {
    vec![
        ("a ring of twelve", joined(12, |at| (at + 1) % 12)),
        (
            "two rings of six",
            joined(12, |at| at / 6 * 6 + (at + 1) % 6),
        ),
        (
            "three rings of four",
            joined(12, |at| at / 4 * 4 + (at + 1) % 4),
        ),
        (
            "four rings of three",
            joined(12, |at| at / 3 * 3 + (at + 1) % 3),
        ),
        ("a ring with a chord", {
            let mut ring = joined(12, |at| (at + 1) % 12);
            ring.push("(?a0 :p/by* ?a5)".into());
            ring
        }),
        ("a ring with a longer chord", {
            let mut ring = joined(12, |at| (at + 1) % 12);
            ring.push("(?a0 :p/by* ?a6)".into());
            ring
        }),
        ("a set of pairs in a ring", paired(12, |at| (at + 1) % 12)),
        (
            "a set of pairs in two rings",
            paired(12, |at| at / 6 * 6 + (at + 1) % 6),
        ),
        (
            "a set of pairs in a chain",
            paired(12, |at| (at + 1).min(11)),
        ),
        (
            "branches apart",
            branches(|at| format!("(?a{at} :p/by* ?b{at})")),
        ),
        (
            "branches that share two and two",
            branches(|at| format!("(?a{at} :p/by* ?b{})", at / 2)),
        ),
        (
            "branches that share one",
            branches(|_| {
                "(?a0 :p/by* ?b0)\n(?a1 :p/by* ?b0)\n(?a2 :p/by* ?b0)\n(?a3 :p/by* ?b0)".into()
            }),
        ),
        (
            "branches that share in a ring",
            branches(|at| format!("(?a{at} :p/by* ?b{at})\n(?a{at} :p/by* ?b{})", (at + 1) % 4)),
        ),
        (
            "branches that share in two rings",
            branches(|at| format!("(?a{at} :p/by* ?b{at})\n(?a{at} :p/by* ?b{})", at ^ 1)),
        ),
        (
            "branches of two branches",
            branches(|at| {
                format!(
                    "(?a{at} :p/by* ?b{at})\n(?a{at} :p/by* ?c{at})\n(?b{at} :p/n* ?m{at})\n(?c{at} :p/n* ?n{at})\n(?m{at} < ?n{at})"
                )
            }),
        ),
        (
            "branches of two branches crossed",
            branches(|at| {
                format!(
                    "(?a{at} :p/by* ?b{at})\n(?a{at} :p/by* ?c{at})\n(?b{at} :p/n* ?m{at})\n(?c{at} :p/n* ?n{at})\n(?m{at} < ?n{})",
                    (at + 1) % 4
                )
            }),
        ),
        (
            "branches each without another",
            branches(|at| format!("(?a{at} :p/by* ?b{at})\n(unless (?b{at} :p/to* ?a{at}))")),
        ),
        (
            "branches each without the next",
            branches(|at| {
                format!(
                    "(?a{at} :p/by* ?b{at})\n(unless (?b{at} :p/to* ?a{}))",
                    (at + 1) % 4
                )
            }),
        ),
        (
            "branches each without its pair",
            branches(|at| {
                format!(
                    "(?a{at} :p/by* ?b{at})\n(unless (?b{at} :p/to* ?a{}))",
                    at ^ 1
                )
            }),
        ),
        (
            "branches of a list's every member",
            branches(|at| format!("(?a{at} :p/list [... ?x{at}])\n(?a{at} :p/held* ?x{at})")),
        ),
        (
            "branches of a list's every member crossed",
            branches(|at| {
                format!(
                    "(?a{at} :p/list [... ?x{at}])\n(?a{at} :p/held* ?x{})",
                    (at + 1) % 4
                )
            }),
        ),
        (
            "branches of the fields of a list's first",
            branches(|at| {
                format!(
                    "(?a{at} :p/list [{{:k ?x{at} :l ?y{at}}} ... ?r{at}])\n(?a{at} :p/held* ?x{at})\n(?a{at} :p/kept* ?y{at})"
                )
            }),
        ),
        (
            "branches of the fields of a list's first crossed",
            branches(|at| {
                format!(
                    "(?a{at} :p/list [{{:k ?x{at} :l ?y{at}}} ... ?r{at}])\n(?a{at} :p/held* ?x{at})\n(?a{at} :p/kept* ?y{})",
                    (at + 1) % 4
                )
            }),
        ),
        (
            "branches of a list's first and rest",
            branches(|at| {
                format!(
                    "(?a{at} :p/list [?x{at} ?y{at} ... ?r{at}])\n(?a{at} :p/by* ?x{at})\n(?a{at} :p/to* ?y{at})"
                )
            }),
        ),
        (
            "branches of a list's first and rest swapped",
            branches(|at| {
                format!(
                    "(?a{at} :p/list [?y{at} ?x{at} ... ?r{at}])\n(?a{at} :p/by* ?x{at})\n(?a{at} :p/to* ?y{at})"
                )
            }),
        ),
    ]
}

#[dialog_common::test]
fn it_gives_a_rule_one_identity_and_two_rules_two() -> anyhow::Result<()> {
    let analyzer = Analyzer::new()?;
    let mut random = Random(0x2249);
    let mut known: BTreeMap<String, &str> = BTreeMap::new();
    for (what, premises) in rules() {
        let this = identity(&analyzer, &premises);
        for _ in 0..6 {
            let again = rewritten(&premises, &mut random);
            assert_eq!(identity(&analyzer, &again), this, "{what}: {again:?}");
        }
        if let Some(other) = known.insert(this, what) {
            panic!("{what} is taken for {other}");
        }
    }
    Ok(())
}
