//! What it costs to turn a tree into the value it is kept as, to name
//! it, to write its bytes and to read it back, printed and never
//! asserted: over one form, over every form of each fixture document,
//! and over applications nested ever deeper.
//!
//! ```text
//! cargo test -p dialog-notation --test syntax_value_cost -- --nocapture
//! ```
//!
//! Each line starts `VALUE` and gives the median of [`RUNS`] runs in
//! microseconds, for all the forms of the line together: `entity` builds
//! the value and names it, `entity_of` names a value already built. Native only:
//! a browser's test has no clock this reads, and the same code is
//! checked for what it answers on both targets by
//! `tests/syntax_identity.rs`.

#![cfg(not(target_arch = "wasm32"))]

#[path = "support/forms.rs"]
mod forms;

use dialog_common::time::Instant;
use std::hint::black_box;

use dialog_notation::{Syntax, read};

/// How many times each measurement runs.
const RUNS: usize = 201;

/// How many times each measurement runs before it is timed.
const WARM: usize = 20;

/// The median time of `work`, in microseconds, after [`WARM`] runs that
/// are not timed.
fn median(mut work: impl FnMut()) -> f64 {
    for _ in 0..WARM {
        work();
    }
    let mut times: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            work();
            start.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    times.sort_by(f64::total_cmp);
    times[RUNS / 2]
}

/// One line for `trees`: how many there are, the bytes of their values,
/// and the median time of each operation over all of them.
fn measure(name: &str, trees: &[Syntax]) {
    let values: Vec<_> = trees
        .iter()
        .map(|tree| tree.value().expect("a value"))
        .collect();
    let bytes: Vec<_> = trees
        .iter()
        .map(|tree| tree.encode().expect("bytes"))
        .collect();
    let size: usize = bytes.iter().map(Vec::len).sum();
    let parts: usize = trees.iter().map(parts).sum();
    let value = median(|| {
        for tree in trees {
            black_box(tree.value().expect("a value"));
        }
    });
    let entity = median(|| {
        for tree in trees {
            black_box(tree.entity().expect("an entity"));
        }
    });
    let encode = median(|| {
        for tree in trees {
            black_box(tree.encode().expect("bytes"));
        }
    });
    let reference = median(|| {
        for value in &values {
            black_box(value.reference());
        }
    });
    let entity_of = median(|| {
        for value in &values {
            black_box(Syntax::entity_of(value).expect("an entity"));
        }
    });
    let from_value = median(|| {
        for value in &values {
            black_box(Syntax::try_from(value).expect("a tree"));
        }
    });
    let decode = median(|| {
        for bytes in &bytes {
            black_box(Syntax::decode(bytes).expect("a tree"));
        }
    });
    println!(
        "VALUE {name:<24} forms={:<4} parts={parts:<6} bytes={size:<7} value={value:>10.1}us entity={entity:>10.1}us encode={encode:>10.1}us reference={reference:>9.1}us entity_of={entity_of:>9.1}us from_value={from_value:>9.1}us decode={decode:>9.1}us value/byte={:>6.1}ns",
        trees.len(),
        value * 1e3 / size as f64,
    );
}

/// How many nodes a tree has.
fn parts(tree: &Syntax) -> usize {
    1 + match tree {
        Syntax::Application(operator, operand) => {
            parts(operator)
                + operand.items.iter().map(parts).sum::<usize>()
                + operand.terms.values().map(parts).sum::<usize>()
        }
        Syntax::Map(entries) => entries
            .iter()
            .map(|(key, value)| parts(key) + parts(value))
            .sum(),
        Syntax::Tuple(items) => items.iter().map(parts).sum(),
        _ => 0,
    }
}

/// `depth` applications, each of the next: `(a (a (a ?x)))`.
fn nested(depth: usize) -> Syntax {
    let text = format!("{}?x{}", "(a ".repeat(depth), ")".repeat(depth));
    Syntax::try_from(&read(&text).expect("it reads")[0]).expect("a tree")
}

/// `width` variables in one application: `(a ?x0 ?x1 ...)`.
fn wide(width: usize) -> Syntax {
    let items: Vec<String> = (0..width).map(|at| format!("?x{at}")).collect();
    let text = format!("(a {})", items.join(" "));
    Syntax::try_from(&read(&text).expect("it reads")[0]).expect("a tree")
}

#[test]
fn it_prints_what_a_value_costs() {
    let all = forms::trees();
    let mut documents: Vec<(&str, Vec<Syntax>)> = Vec::new();
    for (name, tree) in &all {
        let document = name.split('#').next().expect("a name");
        let Ok(tree) = tree else { continue };
        if tree.value().is_err() {
            continue;
        }
        match documents.last_mut() {
            Some((last, trees)) if *last == document => trees.push(tree.clone()),
            _ => documents.push((document, vec![tree.clone()])),
        }
    }
    let mut every = Vec::new();
    for (name, trees) in &documents {
        measure(name, trees);
        if name.ends_with(".clj") {
            every.extend(trees.iter().cloned());
        }
    }
    measure("fixtures", &every);
    for depth in [1, 2, 4, 8, 16, 32] {
        measure(&format!("nested-{depth}"), &[nested(depth)]);
    }
    for width in [1, 2, 4, 8, 16, 32, 64, 128] {
        measure(&format!("wide-{width}"), &[wide(width)]);
    }
}
