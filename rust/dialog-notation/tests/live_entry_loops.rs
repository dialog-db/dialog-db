//! A live query over a keyed collection some entries of which are on a loop
//! of rules, carried from change to change, answers what one asked anew does.
//!
//! Where one loop of the whole collection would set a rule aside, the loops
//! of its entries are evaluated apart, and an entry on none is read by its
//! rules, which may read the entries of a loop. What a change moved of the
//! loop is then not all that such a read rests on.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, bail};
use dialog_corpus::Changes;
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Checked, Query, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::{ConceptConclusion, Statement as _};
use dialog_repository::{Branch, Stack};

const CLAIMS: &str = r#"
(concept :k/a :the app.ks :as {text any})
(concept :r/up :the app.r/up :as entity)
(concept :r/side :the app.r/side :as entity)
(concept :r/tag :the app.r/tag :as any)
(concept :r/more :the app.r/more :as any)
"#;

/// Two rules that stand by the entries they name. In a collection read whole
/// they are a loop through what the first tests for, so with them the
/// collection is taken apart.
const PAIR: [&str; 2] = [
    r#"(rule (deduce (?p :k/a@ {"e" ?v})) (?p :k/a@ {"b" ?v}) (unless (?p :r/tag@ ?v)))"#,
    r#"(rule (deduce (?p :r/tag@ ?v)) (?p :k/a@ {"c" ?v}))"#,
];

/// Every read of the collection a live query is made of here: of one entry, of
/// one thing or of all, and of the collection whole.
const SELECTS: [&str; 11] = [
    r#"(select (p:3 :k/a@ {"a" ?v}))"#,
    r#"(select (?p :k/a@ {"a" ?v}))"#,
    r#"(select (?p :k/a@ {"b" ?v}))"#,
    r#"(select (?p :k/a@ {"c" ?v}))"#,
    r#"(select (?p :k/a@ {"d" ?v}))"#,
    r#"(select (?p :k/a@ {"e" ?v}))"#,
    r#"(select (?p :r/tag@ ?v))"#,
    r#"(select (p:3 :k/a@ {?k ?v}))"#,
    r#"(select (?p :k/a@ {?k ?v}))"#,
    r#"(select {:p ?p :v ?v} (?p :k/a@ {"a" ?v}) (?v :k/a@ {"b" ?w}))"#,
    r#"(select {:p ?p :u ?u} (?p :r/side@ ?u) (?u :k/a@ {"b" ?v}))"#,
];

/// Numbers that follow from a seed, the same on every platform.
struct Draw(u64);

impl Draw {
    fn of(seed: u64) -> Self {
        Draw(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % bound as u64) as usize
    }

    fn one<'t>(&mut self, of: &[&'t str]) -> &'t str {
        of[self.below(of.len())]
    }
}

/// A rule that concludes an entry, mostly from one it names, of the thing
/// itself or of one it leads to.
fn rule(draw: &mut Draw) -> String {
    const KEYS: [&str; 7] = ["\"a\"", "\"a\"", "\"b\"", "\"b\"", "\"c\"", "\"d\"", "?k"];
    let read = draw.one(&KEYS);
    let head = match draw.one(&KEYS) {
        "?k" if read != "?k" => "\"c\"",
        head => head,
    };
    let of = draw.below(5);
    let (lead, of) = match of {
        0..=2 => ("(?p :r/up@ ?u) ", "?u"),
        3 => ("(?p :r/side@ ?u) ", "?u"),
        _ => ("", "?p"),
    };
    format!("(rule (deduce (?p :k/a@ {{{head} ?v}})) {lead}({of} :k/a@ {{{read} ?v}}))")
}

/// A write of a fact, or the retraction of one `held`.
fn write(draw: &mut Draw, held: &mut Vec<String>) -> String {
    if !held.is_empty() && draw.below(3) == 0 {
        let gone = held.swap_remove(draw.below(held.len()));
        return format!("(retract ({gone}))");
    }
    let (of, is) = (draw.below(4), draw.below(4));
    let key = draw.one(&["a", "b", "b", "c", "d"]);
    let fact = match draw.below(6) {
        0 | 1 => format!("p:{of} :r/up@ p:{is}"),
        2 => format!("p:{of} :r/side@ p:{is}"),
        _ => format!("p:{of} :k/a@ {{\"{key}\" p:{is}}}"),
    };
    held.push(fact.clone());
    format!("(assert ({fact}))")
}

struct Space<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

async fn space() -> Result<Space<impl Writer>> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let mut space = Space {
        env,
        branch,
        stack,
        analyzer: Analyzer::new()?,
    };
    space.submit(CLAIMS).await?;
    Ok(space)
}

impl<E: Writer> Space<E> {
    /// Whether `text` checks, as a rule does not that may conclude several
    /// values for an entry that holds one.
    fn takes(&self, text: &str) -> bool {
        check(&self.analyzer, text).refusals().next().is_none()
    }

    /// Submits `text`, one written `(uninstall (rule …))` by the entity the
    /// rule is installed under.
    async fn submit(&mut self, text: &str) -> Result<()> {
        let withdrawn = (text.strip_prefix("(uninstall (rule"))
            .and_then(|rest| Some(format!("(rule{}", rest.strip_suffix(')')?)));
        let text = &match withdrawn {
            Some(rule) => format!("(uninstall {})", self.installed(&rule)?),
            None => text.to_string(),
        };
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let transaction = self.stack.transaction();
        let (staged, _) = stage(transaction, &self.analyzer, &checked, &self.env).await?;
        if let Err(refused) = staged.commit().publish().perform(&self.env).await {
            self.arrives(&checked, refused.into()).await?;
        }
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// The rules of `checked`, which a commit `refused`, as they arrive from a
    /// peer, where that is for a loop they close through an absence test.
    async fn arrives(&self, checked: &Checked, refused: anyhow::Error) -> Result<()> {
        if !format!("{refused:#}").contains("closes-cycle: ") {
            return Err(refused);
        }
        let mut arriving = Changes::new();
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => rule.rule.clone().assert(&mut arriving),
                _ => return Err(refused),
            }
        }
        dialog_repository::arrive(&self.branch, &self.env, arriving).await?;
        Ok(())
    }

    /// The entity `rule` is installed under.
    fn installed(&self, rule: &str) -> Result<String> {
        let checked = check(&self.analyzer, rule);
        let mut rules = checked.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        rules.next().with_context(|| format!("{rule}: no rule"))
    }

    /// Polls every select after each of `writes`, and gives how many polls
    /// answered other than the one before.
    async fn follows(
        &mut self,
        rules: &[String],
        selects: &[String],
        writes: &[String],
    ) -> Result<usize> {
        let checked = check(&self.analyzer, &selects.join(" "));
        if let Some(refused) = checked.refusals().next() {
            bail!("{selects:?}: {}", refused.message);
        }
        let queries: Vec<&Query> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .collect();
        assert_eq!(queries.len(), selects.len());
        let mut kept = Vec::new();
        for query in &queries {
            let mut live = self.stack.subscription(query.select.clone());
            live.poll(&self.env).await?;
            kept.push(live);
        }
        let mut moved = 0;
        for (at, written) in writes.iter().enumerate() {
            self.submit(written).await?;
            for ((query, live), text) in queries.iter().zip(&mut kept).zip(selects) {
                let before = said(query, live.results())?;
                live.poll(&self.env).await?;
                let mut fresh = self.stack.subscription(query.select.clone());
                fresh.poll(&self.env).await?;
                let after = said(query, live.results())?;
                assert_eq!(
                    after,
                    said(query, fresh.results())?,
                    "{text} of {rules:#?} after {:#?}",
                    &writes[..=at]
                );
                moved += usize::from(before != after);
            }
        }
        Ok(moved)
    }
}

fn said(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut said = rows
        .iter()
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// Entry `"a"` is read from the loop of entry `"b"`, one thing further. What
/// is written is an entry nothing reads, the entry of the loop, and what leads
/// from thing to thing.
#[dialog_common::test]
async fn it_keeps_an_entry_read_from_a_loop_of_another() -> Result<()> {
    for star in ["", "*"] {
        for lead in [":r/up", ":r/side"] {
            let mut space = space().await?;
            let rules = [
                format!(
                    r#"(rule (deduce (?p :k/a{star} {{"b" ?v}})) (?p :r/up{star} ?u) (?u :k/a{star} {{"b" ?v}}))"#
                ),
                format!(
                    r#"(rule (deduce (?p :k/a{star} {{"a" ?v}})) (?p {lead}{star} ?u) (?u :k/a{star} {{"b" ?v}}))"#
                ),
            ];
            let held =
                "(assert (p:3 :r/up@ p:1)) (assert (p:3 :r/side@ p:2)) (assert (p:2 :r/up@ p:1))";
            space.submit(&held.replace('@', star)).await?;
            for rule in PAIR {
                space.submit(&rule.replace('@', star)).await?;
            }
            space
                .submit(&format!(r#"(assert (p:1 :k/a{star} {{"b" p:2}}))"#))
                .await?;
            for rule in &rules {
                space.submit(rule).await?;
            }
            let entry = |of: &str, key: &str, is: &str| {
                format!(r#"(p:{of} :k/a{star} {{"{key}" p:{is}}})"#)
            };
            let writes = [
                format!("(assert {})", entry("3", "d", "0")),
                format!("(retract {})", entry("3", "d", "0")),
                format!("(assert {})", entry("1", "d", "0")),
                format!("(assert {})", entry("0", "b", "3")),
                format!("(assert (p:3 :r/up{star} p:0))"),
                format!("(retract (p:3 :r/up{star} p:0))"),
                format!("(retract {})", entry("1", "b", "2")),
                format!("(assert {})", entry("1", "b", "3")),
                format!("(retract (p:2 :r/up{star} p:1))"),
            ];
            let selects = SELECTS.map(|select| select.replace('@', star));
            let moved = space.follows(&rules, &selects, &writes).await?;
            assert!(moved > 10, "{moved} polls answered other than before");
        }
    }
    Ok(())
}

/// Entry `"d"` reads every entry of what it leads to, beside a loop of `"a"`
/// and an entry read from it, and a link the rules read is taken away.
#[dialog_common::test]
async fn it_keeps_an_entry_of_another_thing_as_a_link_goes() -> Result<()> {
    let mut space = space().await?;
    let held =
        r#"(assert (p:1 :r/up* p:1)) (assert (p:3 :k/a* {"a" p:3})) (assert (p:3 :r/up* p:1))"#;
    space.submit(held).await?;
    let mut rules = vec![
        r#"(rule (deduce (?p :k/a* {"a" ?v})) (?p :r/more* ?v) (_ :k/a* {"a" ?v}))"#.to_string(),
        r#"(rule (deduce (?p :k/a* {"b" ?v})) (?p :r/up* _) (?p :k/a* {"a" ?v}))"#.to_string(),
        r#"(rule (deduce (?p :k/a* {"d" ?v})) (?p :r/up* ?u) (?u :k/a* {_ ?v}))"#.to_string(),
    ];
    rules.extend(PAIR.map(|rule| rule.replace('@', "*")));
    for rule in &rules {
        space.submit(rule).await?;
    }
    let writes = [
        "(retract (p:1 :r/up* p:1))",
        "(assert (p:1 :r/up* p:3))",
        "(retract (p:3 :r/up* p:1))",
        "(assert (p:0 :r/more* p:3))",
    ]
    .map(String::from);
    let selects = SELECTS.map(|select| select.replace('@', "*"));
    let moved = space.follows(&rules, &selects, &writes).await?;
    assert!(moved > 5, "{moved} polls answered other than before");
    Ok(())
}

/// The pair that has the collection taken apart is installed and withdrawn
/// beside live queries, each rule by itself: they answer on as the loops are
/// evaluated the one way and the other.
#[dialog_common::test]
async fn it_follows_a_collection_taken_apart_and_made_whole_again() -> Result<()> {
    for star in ["", "*"] {
        let mut space = space().await?;
        let rules = [
            r#"(rule (deduce (?p :k/a@ {"b" ?v})) (?p :r/up@ ?u) (?u :k/a@ {"b" ?v}))"#,
            r#"(rule (deduce (?p :k/a@ {"c" ?v})) (?p :r/side@ ?u) (?u :k/a@ {"b" ?v}))"#,
        ]
        .map(|rule| rule.replace('@', star));
        let held = r#"
            (assert (p:3 :r/up@ p:2)) (assert (p:2 :r/up@ p:1))
            (assert (p:2 :r/side@ p:1)) (assert (p:1 :k/a@ {"b" p:2}))"#;
        space.submit(&held.replace('@', star)).await?;
        for rule in &rules {
            space.submit(rule).await?;
        }
        let [tests, tags] = PAIR;
        let mut writes = Vec::new();
        for (first, then) in [(tests, tags), (tags, tests)] {
            for written in [
                first.to_string(),
                then.to_string(),
                "(assert (p:0 :r/up@ p:3))".to_string(),
                "(retract (p:0 :r/up@ p:3))".to_string(),
                format!("(uninstall {first})"),
                "(assert (p:0 :r/side@ p:3))".to_string(),
                format!("(uninstall {then})"),
                "(retract (p:0 :r/side@ p:3))".to_string(),
            ] {
                writes.push(written.replace('@', star));
            }
        }
        let selects = SELECTS.map(|select| select.replace('@', star));
        let moved = space.follows(&rules, &selects, &writes).await?;
        assert!(moved > 20, "{moved} polls answered other than before");
    }
    Ok(())
}

/// Programs of two to four rules among the entries, some with several loops,
/// some with entries on none, some with rules for every key. Half of them hold
/// the pair that has the collection taken apart, one of it withdrawn on the way
/// in half of those, and others are given it on the way. A rule that closes a loop
/// through the test of the pair is a peer's.
#[dialog_common::test]
async fn it_carries_the_loops_of_a_collection_as_a_query_asked_anew() -> Result<()> {
    let mut moved = 0;
    for seed in 0..60 {
        let mut draw = Draw::of(seed);
        let star = draw.one(&["", "*", "*"]);
        let mut space = space().await?;
        let mut held = Vec::new();
        for _ in 0..6 {
            let written = write(&mut draw, &mut held).replace('@', star);
            space.submit(&written).await?;
        }
        let mut rules = Vec::new();
        for _ in 0..2 + draw.below(3) {
            let rule = rule(&mut draw).replace('@', star);
            if space.takes(&rule) && space.submit(&rule).await.is_ok() {
                rules.push(rule);
            }
        }
        let pair = PAIR.map(|rule| rule.replace('@', star));
        let of = draw.below(4);
        if of < 2 {
            for rule in &pair {
                space.submit(rule).await?;
                rules.push(rule.clone());
            }
        }
        let mut writes: Vec<String> = (0..6)
            .map(|_| write(&mut draw, &mut held).replace('@', star))
            .collect();
        let at = draw.below(5);
        match of {
            1 => writes.insert(at, format!("(uninstall {})", pair[draw.below(2)])),
            2 => drop(writes.splice(at..at, pair)),
            _ => {}
        }
        let selects = SELECTS.map(|select| select.replace('@', star));
        moved += space.follows(&rules, &selects, &writes).await?;
    }
    assert!(moved > 100, "{moved} polls answered other than before");
    Ok(())
}
