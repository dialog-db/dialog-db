//! One rule text is one stored rule, whatever rules the program that submits
//! it knows (#2415): a rule that reads what another rule builds is stored as
//! it is by a program that never saw that other one.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Selector;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step};
use futures_util::TryStreamExt as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod support {
    pub mod session;
}
use support::session::Notebook;

const CLAIMS: &str = "(concept :list/name :the app.list/name :as text)
    (concept :item/list :the app.item/list :as entity)
    (concept :item/title :the app.item/title :as text)
    (concept :list/under :the app.list/under :as entity)
    (concept :list/shape :the app.list/shape :as any)
    (concept :list/read :the app.list/read :as any)
    (concept :list/over :the app.list/over :as any)
    (concept :list/copy :the app.list/copy :as any)";

/// What a rule builds of the titles `?t` of a list named `?n`.
const BUILT: [&str; 8] = [
    "{:r [... (distinct ?t)]}",
    "{:r (distinct ?t)}",
    "{:r (count ?t)}",
    "{:n ?n :r [... (distinct {:t ?t})]}",
    "{:r [... (distinct {:title ?t :of ?i})]}",
    "[... (distinct ?t)]",
    "{:html [:ul ... (distinct [:li ?t])]}",
    "{:r ?n}",
];

/// What another builds of it, `?v`, beside the name `?m`.
const READ: [&str; 11] = [
    "?v",
    "{:got ?v}",
    "{:m ?m :got ?v}",
    "{:got {:in ?v}}",
    "[?v]",
    "{:got [... (distinct ?v)]}",
    "{:got (distinct ?v)}",
    "{:got (count ?v)}",
    "{:m ?m :got [... (distinct {:in ?v})]}",
    "{:html [:p ?v]}",
    "{:html [:p ?m]}",
];

fn building(value: &str) -> String {
    format!(
        "(rule (deduce (?l :list/shape {value}))
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))"
    )
}

/// A program that knows the concepts and `known`.
fn program(known: &[&str]) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for known in [CLAIMS].iter().chain(known) {
        let told = check(&analyzer, known);
        if let Some(refused) = told.refusals().next() {
            bail!("{known}: {}", refused.message);
        }
        analyzer.applied(&told);
    }
    Ok(analyzer)
}

/// The rules `analyzer` stores `text` as, or why it refuses it.
fn stored(analyzer: &Analyzer, text: &str) -> Result<Result<BTreeSet<String>, String>> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.message.clone()));
    }
    let mut rules = BTreeSet::new();
    for step in checked.steps() {
        match step {
            Step::Shaped(shaped) => {
                rules.extend(shaped.stored.iter().map(|rule| rule.this().to_string()));
            }
            Step::Deduce(rule) => {
                rules.insert(rule.this().to_string());
            }
            Step::Induce(rule) => {
                rules.insert(rule.this().to_string());
            }
            other => bail!("{text}: {other:?}"),
        }
    }
    Ok(Ok(rules))
}

#[dialog_common::test]
fn it_stores_a_text_as_one_rule_whatever_the_program_knows() -> Result<()> {
    let over = "(rule (deduce (?l :list/over {:of ?v})) (?l :list/read ?v))";
    let bare = program(&[])?;
    let over_alone = stored(&bare, over)?;
    let mut apart = Vec::new();
    let mut accepted = 0;
    // A program that knows none of the rules says one thing of a text.
    let mut alone = BTreeMap::new();
    for built in BUILT {
        let first = building(built);
        let knows = program(&[&first])?;
        for read in READ {
            for part in ["?v", "{:r ?v}"] {
                let texts = [
                    format!(
                        "(rule (deduce (?l :list/read {read})) (?l :list/name ?m) \
                         (?l :list/shape {part}))"
                    ),
                    format!(
                        "(rule (assert (?l :list/copy {read})) (?l :list/name ?m) \
                         (?l :list/shape {part}))"
                    ),
                ];
                for text in &texts {
                    if !alone.contains_key(text) {
                        alone.insert(text.clone(), stored(&bare, text)?);
                    }
                    let beside = stored(&knows, text)?;
                    // A page that would draw a whole record or a set as text is
                    // refused by a program that sees it would: none is stored.
                    let page = beside.is_err() && read.starts_with("{:html");
                    match (&alone[text], &beside) {
                        (Ok(alone), Ok(beside)) if alone == beside => accepted += 1,
                        (Ok(_), Err(_)) if page => (),
                        (Err(_), Err(_)) => (),
                        (alone, _) => {
                            apart.push(format!("{text}\n  over {built}: {beside:?}, {alone:?}"));
                        }
                    }
                }
                // One that reads this one in turn.
                if stored(&knows, &texts[0])?.is_ok() {
                    let known = program(&[&first, &texts[0]])?;
                    if stored(&known, over)? != over_alone {
                        apart.push(format!("{over}\n  over {}\n  over {built}", texts[0]));
                    }
                }
            }
        }
    }
    assert!(accepted > 200, "{accepted}");
    assert!(apart.is_empty(), "{}:\n{}", apart.len(), apart.join("\n"));
    Ok(())
}

/// A rule that builds a list beside a form, and one that reads the form: where
/// it builds a list or a page itself, one that names a part of the form, and
/// where it holds the form as it is.
#[dialog_common::test]
fn it_stores_a_read_of_a_form_as_one_rule() -> Result<()> {
    let first = "(rule (deduce (?l :list/shape {:r [... (distinct ?t)] :f `(app/a ?n)}))
        (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))";
    let (bare, knows) = (program(&[])?, program(&[first])?);
    for (read, form) in [
        ("{:all [... (distinct ?x)]}", "{:f `(app/a ?x)}"),
        ("{:all (count ?x)}", "{:f `(app/a ?x)}"),
        ("{:html [:p ?x]}", "{:f `(app/a ?x)}"),
        ("{:got ?x}", "{:f `(app/a ?x)}"),
        ("{:all [... (distinct ?x)]}", "{:f ?x}"),
        ("{:got ?x}", "{:f ?x}"),
    ] {
        let text = format!(
            "(rule (deduce (?l :list/read {read})) (?l :list/name _) (?l :list/shape {form}))"
        );
        let alone = stored(&bare, &text)?;
        assert!(alone.is_ok(), "{text}: {alone:?}");
        assert_eq!(stored(&knows, &text)?, alone, "{text}");
    }
    Ok(())
}

/// A rule that concludes of `_`, no entity, is refused by both programs.
#[dialog_common::test]
fn it_refuses_a_rule_of_no_entity_whatever_the_program_knows() -> Result<()> {
    let text = "(rule (deduce (_ :list/read {:got ?v})) (l:1 :list/shape ?v))";
    let first = building(BUILT[0]);
    let mut said = Vec::new();
    for known in [&[][..], &[&*first]] {
        let checked = check(&program(known)?, text);
        let refused: Vec<_> = checked.refusals().collect();
        assert_eq!(refused.len(), 1, "{known:?}: {refused:?}");
        said.push(refused[0].message.clone());
    }
    assert_eq!(said[0], said[1]);
    Ok(())
}

/// Every rule stored.
async fn rules<E: dialog_notation::apply::Writer>(
    notebook: &Notebook<E>,
) -> Result<BTreeSet<String>> {
    let sources = Selector::new().the("dialog.rule/source".parse()?);
    let claims = notebook.branch.claims().select(sources);
    let found = claims.perform(&notebook.operator).await?;
    let found: Vec<_> = found.try_collect().await?;
    let mut rules = BTreeSet::new();
    for fact in found {
        rules.insert(fact.to_owned()?.of.to_string());
    }
    Ok(rules)
}

/// A program started again, which knows the concepts alone, stores no second
/// rule of the text, and to uninstall the one takes its answer away.
#[dialog_common::test]
async fn it_stores_no_second_rule_from_a_program_started_again() -> Result<()> {
    let text = "(rule (deduce (?l :list/read {:got ?v})) (?l :list/name _) (?l :list/shape ?v))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(&building(BUILT[0])).await?;
    let before = rules(&notebook).await?;
    notebook.submit(text).await?;
    let after = rules(&notebook).await?;
    let own: Vec<_> = after.difference(&before).collect();
    assert_eq!(own.len(), 1, "{own:?}");
    notebook
        .submit("(assert (l:1 :list/name \"Corner\")) (assert (i:1 :item/list l:1 :item/title \"Milk\"))")
        .await?;

    notebook.reopen(&[CLAIMS])?;
    notebook.submit(text).await?;
    assert_eq!(rules(&notebook).await?, after);
    let select = "(select (l:1 :list/read ?v))";
    assert_eq!(notebook.submit(select).await?.0.len(), 1);
    notebook.submit(&format!("(uninstall {})", own[0])).await?;
    assert_eq!(notebook.submit(select).await?.0.len(), 0);
    Ok(())
}

/// The rule of `:list/shape` whose value is `value`, of a list named `?n` that
/// `premises` hold of.
fn shaping(value: &str, premises: &str) -> String {
    format!("(rule (deduce (?l :list/shape {value})) (?l :list/name ?n) {premises})")
}

/// The one of `:list/over`, the same.
fn over(value: &str, premises: &str) -> String {
    shaping(value, premises).replacen(":list/shape", ":list/over", 1)
}

/// What a program may know of `:list/shape` as its rule is edited: no rule, a
/// page, a list, and each beside a rule that reads it and one that reads that.
fn known_before() -> [Vec<String>; 6] {
    let page = shaping("{:html [:p ?n]}", "");
    let list = building("{:r [... (distinct ?t)]}");
    let holds = over("{:m ?n :of ?v}", "(?l :list/shape ?v)");
    let gathers = over(
        "{:all [... (distinct ?v)]}",
        "(?k :list/under ?l) (?k :list/shape ?v)",
    );
    let copies = "(rule (deduce (?l :list/copy {:c ?v})) (?l :list/over ?v))".to_string();
    [
        vec![],
        vec![page.clone()],
        vec![list.clone()],
        vec![page.clone(), holds.clone()],
        vec![list, holds, copies.clone()],
        vec![page, gathers, copies],
    ]
}

/// A rule edited until it reads its own value, directly or through another
/// rule, is the rule its text says: the one it is written in place of, which the
/// program still knows, is put in nowhere. Checked again it is the same.
#[dialog_common::test]
fn it_stores_a_rule_that_reads_itself_as_one_rule() -> Result<()> {
    let under = "(?l :list/under ?k) (?k :list/shape ?v)";
    let through = shaping("{:n ?n :over ?v}", "(?l :list/over ?v)");
    let back = over("{:m ?n :of ?v}", "(?l :list/shape ?v)");
    for text in [
        shaping("{:n ?n :old ?v}", "(?l :list/shape ?v)"),
        shaping("{:n ?n :old ?v}", under),
        shaping("{:n ?n :old ?v}", "(?l :list/shape {:n ?v})"),
        shaping("{:n ?n}", "(?l :list/shape _)"),
        format!("{through} {back}"),
        format!("{back} {through}"),
    ] {
        let alone = stored(&program(&[])?, &text)?;
        assert!(alone.is_ok(), "{text}: {alone:?}");
        for known in known_before() {
            let known: Vec<&str> = known.iter().map(String::as_str).collect();
            let mut program = program(&known)?;
            let mut pages = Vec::new();
            for _ in 0..3 {
                assert_eq!(stored(&program, &text)?, alone, "{text}\n  after {known:?}");
                let checked = check(&program, &text);
                program.applied(&checked);
                let shaped = checked.steps().iter().filter_map(|step| match step {
                    Step::Shaped(shaped) => Some((shaped.name.clone(), shaped.value.clone())),
                    _ => None,
                });
                pages.push(shaped.collect::<Vec<_>>());
            }
            assert_eq!(pages[0], pages[1], "{text}\n  after {known:?}");
            assert_eq!(pages[1], pages[2], "{text}\n  after {known:?}");
        }
    }
    Ok(())
}

/// One that builds a count, a list or a page of its own value is refused by
/// every program as reading its own, whatever it knows of the relation.
#[dialog_common::test]
fn it_refuses_a_rule_built_of_its_own_value_whatever_the_program_knows() -> Result<()> {
    let under = "(?k :list/under ?l) (?k :list/shape ?v)";
    let gathers = over(
        "{:all [... (distinct ?v)]}",
        "(?k :list/under ?l) (?k :list/shape ?v)",
    );
    let through = shaping("{:n ?n :over ?v}", "(?l :list/over ?v)");
    for text in [
        shaping("{:n (count ?v)}", under),
        shaping("{:n ?n :all [... (distinct ?v)]}", under),
        shaping("{:html [:div ?n ?v]}", "(?l :list/shape {:html ?v})"),
        format!("{through} {gathers}"),
        format!("{gathers} {through}"),
    ] {
        for known in known_before() {
            let known: Vec<&str> = known.iter().map(String::as_str).collect();
            let checked = check(&program(&known)?, &text);
            let refusals: Vec<_> = checked.refusals().map(|it| &it.refusal).collect();
            let own = |it: &&Option<Error>| {
                matches!(it, Some(Error::Shape(ShapeError::Recursive { .. })))
            };
            assert!(
                refusals.iter().any(own),
                "{text}\n  after {known:?}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// The edited rule takes the place of the one before it, and answers what it
/// does for a program that never knew that one: once and as it is kept.
#[dialog_common::test]
async fn it_answers_a_rule_edited_to_read_itself_as_any_program_does() -> Result<()> {
    let text = shaping("{:n ?n}", "(?l :list/under ?k) (?k :list/shape _)");
    let facts = "(assert (l:0 :list/shape {:n \"Top\"}))
        (assert (l:1 :list/name \"Home\" :list/under l:0))
        (assert (l:2 :list/name \"Work\" :list/under l:1))";
    let expected = ["{:n \"Home\"}", "{:n \"Work\"}"];
    let alone = stored(&program(&[])?, &text)?.map_err(|refused| anyhow!(refused))?;
    for known in known_before() {
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, facts]
            .into_iter()
            .chain(known.iter().map(String::as_str))
        {
            notebook.submit(text).await?;
        }
        // The author's rule of the relation, which the text takes the place of.
        let before = known.first().map(|first| notebook.check(first));
        let before = before.iter().flat_map(|checked| checked.steps());
        let before: Vec<String> = before
            .filter_map(|step| match step {
                Step::Shaped(shaped) => Some(shaped.rule()?.this().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(before.len(), known.len().min(1));
        assert!(before.iter().all(|rule| !alone.contains(rule)));
        notebook.submit(&text).await?;
        let left = rules(&notebook).await?;
        assert!(left.is_superset(&alone), "after {known:?}: {left:?}");
        assert!(before.iter().all(|rule| !left.contains(rule)), "{known:?}");

        for (of, expected) in ["l:1", "l:2"].into_iter().zip(expected) {
            let select = format!("(select ({of} :list/shape ?v))");
            let query = notebook.select(&select)?;
            let mut standing = Live::new(notebook.branch.clone()).standing(&query)?;
            let kept = standing.poll(&notebook.operator).await?.unwrap_or_default();
            let kept: Vec<String> = kept.iter().map(ToString::to_string).collect();
            let (once, _) = notebook.submit(&select).await?;
            assert_eq!(once, kept, "{of} after {known:?}");
            assert_eq!(once.len(), 1, "{of} after {known:?}: {once:?}");
            assert!(once[0].contains(expected), "{of} after {known:?}: {once:?}");
        }
    }
    Ok(())
}

/// Every fact of the rules stored, as it is written.
async fn rule_facts<E: dialog_notation::apply::Writer>(
    notebook: &Notebook<E>,
) -> Result<BTreeSet<String>> {
    let mut facts = BTreeSet::new();
    for rule in rules(notebook).await? {
        let claims = Selector::new().of(rule.parse()?);
        let claims = notebook.branch.claims().select(claims);
        let found = claims.perform(&notebook.operator).await?;
        let found: Vec<_> = found.try_collect().await?;
        for fact in found {
            let fact = fact.to_owned()?;
            facts.insert(format!("{} {} {:?}", fact.of, fact.the, fact.is));
        }
    }
    Ok(facts)
}

/// A rule with a variable of it renamed is the same rule: a program that saves
/// it over the one it knows leaves what is stored as a program started again
/// does, and the rule answers.
#[dialog_common::test]
async fn it_keeps_a_rule_whose_variable_is_renamed() -> Result<()> {
    for [before, after] in [
        ["{:r [... (distinct ?t)]}", "{:r [... (distinct ?title)]}"],
        ["{:r (distinct ?t)}", "{:r (distinct ?title)}"],
        [
            "{:html [:ul ... (distinct [:li ?t])]}",
            "{:html [:ul ... (distinct [:li ?title])]}",
        ],
    ] {
        let renamed = building(after).replace(":item/title ?t)", ":item/title ?title)");
        let mut left = Vec::new();
        for again in [false, true] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook
                .submit("(assert (l:1 :list/name \"Corner\")) (assert (i:1 :item/list l:1 :item/title \"Milk\"))")
                .await?;
            notebook.submit(&building(before)).await?;
            let stored = rules(&notebook).await?;
            assert!(!stored.is_empty());
            if again {
                notebook.reopen(&[CLAIMS])?;
            }
            notebook.submit(&renamed).await?;
            assert_eq!(
                rules(&notebook).await?,
                stored,
                "{after}, started again: {again}"
            );
            let select = "(select (l:1 :list/shape ?v))";
            let (rows, _) = notebook.submit(select).await?;
            assert_eq!(rows.len(), 1, "{after}, started again: {again}");
            left.push((rule_facts(&notebook).await?, rows));
        }
        assert_eq!(left[0], left[1], "{after}");
    }
    Ok(())
}

/// How long the check of an edit takes, with `n` rules that read it in a chain
/// or each by itself: one that reads itself, and one that does not.
#[dialog_common::test]
fn zz_time() -> Result<()> {
    for chain in [false, true] {
        for n in [10usize, 40, 80, 160] {
            let mut claims = CLAIMS.to_string();
            for at in 0..n {
                claims.push_str(&format!("\n(concept :zz/r{at} :the app.zz/r{at} :as any)"));
            }
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let mut texts = vec![
                claims,
                shaping("{:n ?n}", "(?l :list/under ?k)").replace("{:n ?n}", "{:html [:p ?n]}"),
            ];
            for at in 0..n {
                let from = if chain && at > 0 {
                    format!(":zz/r{}", at - 1)
                } else {
                    ":list/shape".into()
                };
                texts.push(format!("(rule (deduce (?l :zz/r{at} {{:html [:div ?n ?v]}})) (?l :list/name ?n) (?l {from} {{:html ?v}}))"));
            }
            let mut told = std::time::Duration::ZERO;
            for text in &texts {
                let start = std::time::Instant::now();
                let checked = check(&analyzer, text);
                if let Some(refused) = checked.refusals().next() {
                    bail!("{text}: {}", refused.message);
                }
                analyzer.applied(&checked);
                told += start.elapsed();
            }
            for (name, text) in [
                (
                    "no loop",
                    shaping("{:html [:p ?n \"!\"]}", "(?l :list/under ?k)"),
                ),
                (
                    "itself",
                    shaping("{:n ?n}", "(?l :list/under ?k) (?k :list/shape _)"),
                ),
                (
                    "itself, a page",
                    shaping("{:html [:p ?n]}", "(?l :list/under ?k) (?k :list/shape _)"),
                ),
                (
                    "through the last",
                    shaping(
                        "{:n ?n}",
                        &format!("(?l :list/under ?k) (?k :zz/r{} _)", n - 1),
                    ),
                ),
            ] {
                let start = std::time::Instant::now();
                let checked = check(&analyzer, &text);
                let took = start.elapsed();
                println!(
                    "ZZT chain {chain} n {n} {name}: {took:?} (all of them first: {told:?}) refused {:?}",
                    checked.refusals().next().map(|it| it
                        .message
                        .chars()
                        .take(60)
                        .collect::<String>())
                );
            }
        }
    }
    Ok(())
}

const RELS: [&str; 3] = [":list/shape", ":list/over", ":list/copy"];
struct Rand(u64);
impl Rand {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }
}
/// A rule of the relation `to`: a value, and what it reads.
fn zz_rule(rand: &mut Rand, to: usize) -> String {
    let from = RELS[rand.below(3)];
    let v = ["?v", "?w"][rand.below(2)];
    let n = ["?n", "?m"][rand.below(2)];
    let value = [
        "{:n N}",
        "{:n N :old V}",
        "{:got V}",
        "V",
        "[N V]",
        "{:all [... (distinct V)]}",
        "{:c (count V)}",
        "{:html [:p N]}",
        "{:html [:div N V]}",
        "{:got {:in V}}",
    ][rand.below(10)];
    let reads = [
        format!("(?l {from} {v})"),
        format!("(?l :list/under ?k) (?k {from} {v})"),
        format!("(?k :list/under ?l) (?k {from} {v})"),
        format!("(?l {from} {{:n {v}}})"),
        format!("(?i :item/list ?l) (?i :item/title {v})"),
        String::new(),
    ];
    let mut read = reads[rand.below(6)].clone();
    let value = value.replace('N', n).replace('V', v);
    if read.is_empty() && value.contains(v) {
        read = format!("(?l {from} {v})");
    }
    format!(
        "(rule (deduce (?l {} {value})) (?l :list/name {n}) {read})",
        RELS[to]
    )
}
/// What a document writes: a rule, or two of two relations.
fn zz_step(rand: &mut Rand, now: &[Option<String>; 3]) -> Vec<(usize, String)> {
    let to = rand.below(3);
    let held: Vec<usize> = (0..3).filter(|at| now[*at].is_some()).collect();
    match rand.below(5) {
        // One held, with its variables renamed, or as it is.
        0 if !held.is_empty() => {
            let at = held[rand.below(held.len())];
            let text = now[at].clone().unwrap_or_default();
            let text = match rand.below(3) {
                0 => text,
                1 => text
                    .replace("?v", "?z")
                    .replace("?w", "?v")
                    .replace("?z", "?w"),
                _ => text
                    .replace("?n", "?z")
                    .replace("?m", "?n")
                    .replace("?z", "?m"),
            };
            vec![(at, text)]
        }
        1 => {
            let other = (to + 1 + rand.below(2)) % 3;
            vec![(to, zz_rule(rand, to)), (other, zz_rule(rand, other))]
        }
        _ => vec![(to, zz_rule(rand, to))],
    }
}
fn zz_text(step: &[(usize, String)]) -> String {
    step.iter()
        .map(|(_, text)| text.clone())
        .collect::<Vec<_>>()
        .join("\n")
}

#[dialog_common::test]
fn zz_checks() -> Result<()> {
    let runs: u64 = std::env::var("ZZ_RUNS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(300);
    let (mut same, mut refused, mut apart) = (0, 0, BTreeMap::<&str, Vec<String>>::new());
    let bare = zz_program()?;
    for seed in 1..=runs {
        let mut rand = Rand(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rand.below(2);
        }
        let mut now: [Option<String>; 3] = Default::default();
        let mut long = zz_program()?;
        let mut past = Vec::new();
        for _ in 0..8 {
            let step = zz_step(&mut rand, &now);
            let text = zz_text(&step);
            let told = stored(&long, &text)?;
            let alone = stored(&bare, &text)?;
            // A program started again, told of the rules in force but those
            // the text writes.
            let mut again = zz_program()?;
            for (at, rule) in now.iter().enumerate() {
                if let Some(rule) = rule
                    && !step.iter().any(|(to, _)| *to == at)
                {
                    let checked = check(&again, rule);
                    if checked.refusals().next().is_none() {
                        again.applied(&checked);
                    }
                }
            }
            let again = stored(&again, &text)?;
            println!(
                "ZZK\t{seed}\t{}\t{told:?}\t{again:?}\t{}",
                past.len(),
                text.replace('\n', " ")
            );
            let kind = match (&told, &alone, &again) {
                (Ok(told), Ok(alone), Ok(again)) if told == alone && told == again => {
                    same += 1;
                    None
                }
                (Err(_), Err(_), Err(_)) => {
                    refused += 1;
                    None
                }
                (Ok(a), Ok(b), _) if a != b => Some("other rule than alone"),
                (Ok(a), _, Ok(b)) if a != b => Some("other rule than started again"),
                (Ok(_), Err(_), _) => Some("taken, refused alone"),
                (Ok(_), _, Err(_)) => Some("taken, refused started again"),
                (Err(_), _, Ok(_)) => Some("refused, taken started again"),
                (Err(_), Ok(_), Err(_)) => Some("refused, taken alone"),
                _ => Some("rest"),
            };
            if let Some(kind) = kind {
                apart.entry(kind).or_default().push(format!("seed {seed}\n{text}\n   after {past:#?}\n   told {told:?}\n   alone {alone:?}\n   again {again:?}"));
            }
            if told.is_ok() {
                let checked = check(&long, &text);
                long.applied(&checked);
                for (at, rule) in step {
                    now[at] = Some(rule);
                }
                past.push(text);
            }
        }
    }
    println!("ZZC same {same} refused {refused}");
    for (kind, them) in &apart {
        println!("ZZC {kind}: {}", them.len());
        let mut them: Vec<_> = them.iter().collect();
        them.sort_by_key(|it| it.len());
        for it in them.iter().take(3) {
            println!("ZZD {kind}: {it}");
        }
    }
    Ok(())
}

/// The same documents saved for real: by one program, by one started again
/// before each, and by two in turn. What is stored and answered is the same.
#[dialog_common::test]
async fn zz_saves() -> Result<()> {
    let runs: u64 = std::env::var("ZZ_SAVES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(40);
    let (mut same, mut apart, mut fails) = (0, Vec::new(), 0);
    for seed in 1..=runs {
        let mut left: Vec<(BTreeSet<String>, Vec<Vec<String>>, Vec<bool>)> = Vec::new();
        let mut said = Vec::new();
        for how in 0..3 {
            let mut rand = Rand(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            for _ in 0..5 {
                rand.below(2);
            }
            let mut one = Notebook::open().await?;
            one.submit(ZZ_CLAIMS).await?;
            one.submit("(assert (l:0 :list/name \"Top\")) (assert (l:1 :list/name \"Corner\" :list/under l:0)) (assert (i:1 :item/list l:1 :item/title \"Milk\"))").await?;
            let mut two = Notebook::on(one.operator.clone(), one.branch.clone())?;
            two.reopen(&[ZZ_CLAIMS])?;
            let mut now: [Option<String>; 3] = Default::default();
            let mut took = Vec::new();
            said.clear();
            for at in 0..6 {
                // The same documents in each: what is held is by what was tried.
                let step = zz_step(&mut rand, &now);
                let text = zz_text(&step);
                if how == 1 {
                    one.reopen(&[ZZ_CLAIMS])?;
                }
                let book = if how == 2 && at % 2 == 1 {
                    &mut two
                } else {
                    &mut one
                };
                let done = book.submitted(&text).await;
                took.push(done.is_ok());
                said.push(match done {
                    Ok(_) => text.clone(),
                    Err(error) => format!("REFUSED {text}: {error:#}"),
                });
                for (to, rule) in step {
                    now[to] = Some(rule);
                }
            }
            let mut rows = Vec::new();
            one.reopen(&[ZZ_CLAIMS])?;
            for rel in RELS {
                rows.push(
                    match one.submitted(&format!("(select (?l {rel} ?v))")).await {
                        Ok((rows, _)) => rows,
                        Err(error) => {
                            fails += 1;
                            vec![format!("{error:#}")]
                        }
                    },
                );
            }
            left.push((rules(&one).await?, rows, took));
        }
        for how in 1..3 {
            println!(
                "ZZS\t{seed}\t{how}\t{}\t{}\t{}\t{:?}",
                left[0].0 == left[how].0,
                left[0].1 == left[how].1,
                left[0].2 == left[how].2,
                (&left[how].1, &left[how].2)
            );
            if left[0] == left[how] {
                same += 1;
            } else {
                apart.push(format!("seed {seed} way {how}: rules {} {}, took {:?} {:?}\n rows {:?}\n rows {:?}\n{said:#?}", left[0].0.len(), left[how].0.len(), left[0].2, left[how].2, left[0].1, left[how].1));
            }
        }
    }
    println!(
        "ZZC saves same {same} apart {} selects failed {fails}",
        apart.len()
    );
    apart.sort_by_key(String::len);
    for it in apart.iter().take(6) {
        println!("ZZD {it}");
    }
    Ok(())
}

const ZZ_CLAIMS: &str = "(concept :list/name :the app.list/name :as text)
    (concept :item/list :the app.item/list :as entity)
    (concept :item/title :the app.item/title :as text)
    (concept :list/under :the app.list/under :as entity)
    (concept :list/shape :the app.list/shape :as any)
    (concept :list/over :the app.list/over :as any)
    (concept :list/copy :the app.list/copy :as any)";
fn zz_program() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let told = check(&analyzer, ZZ_CLAIMS);
    assert!(told.refusals().next().is_none());
    analyzer.applied(&told);
    Ok(analyzer)
}

#[dialog_common::test]
fn zz_sixteen() -> Result<()> {
    let file = std::fs::read_to_string(std::env::var("ZZ_SIXTEEN")?)?;
    let cases: Vec<serde_json::Value> = serde_json::from_str(&file)?;
    for case in cases {
        let text = case["text"].as_str().unwrap_or_default();
        let mut said = Vec::new();
        for known in ["history", "once"] {
            let known: Vec<&str> = case[known]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|it| it.as_str())
                .collect();
            said.push(match program(&known) {
                Ok(known) => format!("{:?}", stored(&known, text)?.map(|_| "taken")),
                Err(error) => format!("setup {error}"),
            });
        }
        println!(
            "ZZX {} | saved again: {} | never saved again: {}",
            case["seed"],
            said[0].chars().take(90).collect::<String>(),
            said[1].chars().take(90).collect::<String>()
        );
    }
    Ok(())
}
