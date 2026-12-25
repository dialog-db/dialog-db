//! What the old expander costs on the corpus.
//!
//! Each step is a function of its own that is never inlined, so callgrind
//! counts it alone:
//!
//! ```sh
//! CARGO_PROFILE_DEV_DEBUG=0 cargo build -p dialog-notation --example expander_corpus
//! valgrind --tool=callgrind --collect-atstart=no \
//!   --toggle-collect='*measure*step_define*' --callgrind-out-file=define.out \
//!   target/debug/examples/expander_corpus measure 400
//! ```
//!
//! Calls of the allocator are counted whatever `--toggle-collect` says, so
//! they are the difference of two whole runs, `measure 400 later` and
//! `measure 400 none`, read off the `malloc`, `calloc` and `realloc` of
//! each.
//!
//! The steps are `step_prelude`, `step_define`, `step_first`,
//! `step_later`, `step_port` and `step_corpus`. The time printed beside each is one
//! run's, and moves with the machine; the count of instructions does not.

use std::hint::black_box;
use std::time::Instant;

use anyhow::{Result, anyhow};
use dialog_notation::Syntax;
use dialog_notation::phase::Rules;

use crate::compare::form;
use crate::corpus::CORPUS;
use crate::old::expander;

/// How many forms `step_later` and `step_port` expand.
const LATER: usize = 1000;

/// The rule of the `at`th word of many: one pattern and one template, to
/// an `app/do` of `fixtures/core-form.clj`. It is the rule that
/// `tests/syntax_rules_engine.rs` of the driver's branch measures by.
fn rule(at: usize) -> String {
    format!(
        "(deduce {{:when #{{(expand (many/w{at} ?fact ... ?premise))}}
          :assert #{{(syntax (app/do {{:effect #{{(assert ?fact)}} :when #{{... ?premise}}}}))}}
          :name :many/w{at}}})"
    )
}

/// A use of the `at`th word, distinct by `nth`.
fn usage(at: usize, nth: usize) -> String {
    format!("(many/w{at} (?i :item/tag* ?n) (?i :item/name ?n) (?i :item/batch {nth}))")
}

/// The `at`th form of the port: the five kinds `tests/core_form.rs`
/// writes in turn, each distinct by a premise.
fn port(at: usize) -> String {
    let batch = format!("(?i :item/batch {at})");
    match at % 5 {
        0 => format!(
            r#"(app/assert-each #{{(?i :item/name ?n) (?i :item/tag* "new")}} :name :add :doc "an item, tagged new"
  (_ :item/add! {{:name ?n}}) ({{:name ?n}} entity/from ?i) {batch})"#
        ),
        1 => format!(
            r#"(app/derive (?i :item/fresh ?n) (?i :item/name ?n) (?i :item/tag* "new") {batch})"#
        ),
        2 => format!(
            "(app/derive-each #{{(?i :item/named ?n) (?i :item/known ?n)}} (?i :item/name ?n) {batch})"
        ),
        3 => format!(
            "(app/do {{:effect #{{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}}
               :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) {batch}}}}})"
        ),
        _ => format!(
            "(app/do {{:assert #{{(?i :item/tag* ?b)}} :retract #{{(?i :item/tag* ?a)}}
               :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) {batch}}}}})"
        ),
    }
}

fn expand(rules: &Rules, form: &Syntax) {
    // A refusal is a result of the corpus too.
    let _ = black_box(rules.expanded_all(black_box(form)));
}

/// The prelude's rules, read for the first time.
#[inline(never)]
fn step_prelude() -> Rules {
    black_box(Rules::prelude())
}

/// Every rule of the text defined, each already a tree.
#[inline(never)]
fn step_define(rules: &mut Rules, written: &[Syntax]) -> Result<()> {
    define(rules, written)
}

fn define(rules: &mut Rules, written: &[Syntax]) -> Result<()> {
    for rule in written {
        rules
            .define(rule)
            .map_err(|(_, error)| anyhow!("{error}"))?;
    }
    Ok(())
}

/// The first form expanded once the rules are defined.
#[inline(never)]
fn step_first(rules: &Rules, form: &Syntax) {
    expand(rules, form);
}

/// Forms expanded one at a time after the first, each of another word.
#[inline(never)]
fn step_later(rules: &Rules, forms: &[Syntax]) {
    for form in forms {
        expand(rules, form);
    }
}

/// The forms of `fixtures/core-form.clj` expanded.
#[inline(never)]
fn step_port(rules: &Rules, forms: &[Syntax]) {
    for form in forms {
        expand(rules, form);
    }
}

/// Every form of the corpus but the endless ones expanded once by its
/// own macro's rules.
#[inline(never)]
fn step_corpus(corpus: &[(Rules, Vec<Syntax>)]) {
    for (rules, forms) in corpus {
        for form in forms {
            expand(rules, form);
        }
    }
}

/// Run every step with `count` rules defined, or the one step `only`
/// names, and print what each did. What every step needs is made whether
/// or not it runs, so a run of `none` is what to take from a run of one.
pub fn run(count: usize, only: Option<&str>) -> Result<()> {
    let timed = |what: &str, units: usize, step: &mut dyn FnMut() -> Result<()>| -> Result<()> {
        if only.is_some_and(|only| only != what) {
            return Ok(());
        }
        let started = Instant::now();
        step()?;
        let each = started.elapsed().as_secs_f64() * 1e6 / units as f64;
        println!("{what} rules={count} units={units} us_each={each:.1}");
        Ok(())
    };

    let written = (0..count)
        .map(|at| form(&rule(at)))
        .collect::<Result<Vec<_>>>()?;
    let first = form(&usage(0, 0))?;
    let later = (1..=LATER)
        .map(|nth| form(&usage((nth * 7 + 1) % count, nth)))
        .collect::<Result<Vec<_>>>()?;
    let ported = (0..LATER)
        .map(|at| form(&port(at)))
        .collect::<Result<Vec<_>>>()?;

    timed("prelude", 1, &mut || {
        step_prelude();
        Ok(())
    })?;
    let core = include_str!("../../tests/fixtures/core-form.clj");
    let mut rules = expander(core)?;
    timed("define", count, &mut || step_define(&mut rules, &written))?;
    // Defined apart from the step, which may not have run.
    let mut rules = expander(core)?;
    define(&mut rules, &written)?;
    let corpus = CORPUS
        .iter()
        .filter(|entry| entry.name != "endless")
        .map(|entry| {
            let forms = entry.cases.iter().map(|case| form(case.form));
            Ok((expander(entry.old)?, forms.collect::<Result<Vec<_>>>()?))
        })
        .collect::<Result<Vec<_>>>()?;
    let units = corpus.iter().map(|(_, forms)| forms.len()).sum();

    timed("first", 1, &mut || {
        step_first(&rules, &first);
        Ok(())
    })?;
    timed("later", LATER, &mut || {
        step_later(&rules, &later);
        Ok(())
    })?;
    timed("port", LATER, &mut || {
        step_port(&rules, &ported);
        Ok(())
    })?;
    timed("corpus", units, &mut || {
        step_corpus(&corpus);
        Ok(())
    })
}
