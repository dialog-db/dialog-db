//! SPIKE, not a test of behaviour: rules about syntax evaluated by the
//! rule engine (`dialog-query`) over facts about forms held in memory,
//! measured against today's hand-written expander
//! (`dialog_notation::phase::Rules`).
//!
//! It prints lines that start with `SPIKE ` and asserts nothing about
//! time. Run it alone:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test spike_engine -- --nocapture
//! ```
//!
//! `SPIKE_PARTS=bc` runs parts B and C alone; `SPIKE_KS=10,100` and
//! `SPIKE_NS=1,10` name the sizes of parts B and C.
//!
//! What is real and what is a shortcut:
//!
//! - The rules are ordinary `deduce` rules written in the notation,
//!   checked by the analyzer, stored on a branch and evaluated by the
//!   engine. Nothing of the hand-written expander runs on that path.
//! - A form is one fact, `(form:<hash> :syntax.form/is <Syntax::value()>)`,
//!   asserted by this file into the branch's memory line
//!   (`Branch::overlay`, an `Ephemeral`): nothing is committed for a
//!   form. The branch itself is on in-memory storage (`VolatileSpace`).
//! - The rules are committed to that branch, not held in the memory
//!   line.
//! - A fact in the memory line is in the layer `:session`, and a select
//!   that names no layer reads `:in :memory`, so the selects of the
//!   derived assert and retract facts say `:in :session`. The record a
//!   fold collects answers the other way about; part A prints which
//!   relation answers in which layer.
//! - The engine side stops at the facts "this form asserts X" and "this
//!   form retracts Y", and one record of the two sets. It does not build
//!   the `induce` form the expander builds.

#![allow(deprecated)]

use std::time::Duration;

use dialog_common::time::Instant;

use anyhow::{Context, Result, bail};
use dialog_corpus::Value;
use dialog_notation::compiler::check;
use dialog_notation::phase::{Rule, Rules};
use dialog_notation::store::Read as _;
use dialog_notation::{Analyzer, Checked, Step, Syntax, answer, apply, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::AttributeDescriptor;
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::json;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The most one phase of one case may take before it is capped.
const BUDGET: Duration = Duration::from_secs(180);

/// The form of the brief.
const FORM: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
         :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// A form with two asserts and one retract: two facts of the one kind.
const FORM_TWO: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (assert (?i :item/seen true)) (retract (?i :item/tag* ?a))}
         :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// The relations the rules of part A read and derive. `:form/is` is the
/// stored fact; the rest are derived.
const CLAIMS: &str = r#"
(claim (:form/is any) :syntax.form/is)
(claim (:spike/members* any) :spike.form/members)
(claim (:spike/assert* any) :spike.form/assert)
(claim (:spike/retract* any) :spike.form/retract)
(claim (:spike/asserts any) :spike.form/asserts)
(claim (:spike/expansion any) :spike.form/expansion)
"#;

/// The members of the `:effect` set of an `app/do`, as the list of
/// pairs a set is kept as.
const RULE_MEMBERS: &str = r#"(deduce (?f :spike/members* ?members)
  (?f :form/is {:type :application
                :operator {:type :reference :name app/do}
                :operand {:type :parameters :items []
                          :terms {:effect {:type :map :entries ?members} ... _}}}))"#;

/// Every suffix of that list: a list pattern takes a list apart from its
/// front only, so "some member" is "the first of some suffix".
const RULE_WALK: &str = r#"(deduce (?f :spike/members* ?rest) (?f :spike/members* [_ ... ?rest]))"#;

/// "This form asserts ?fact", one fact a member.
const RULE_ASSERT: &str = r#"(deduce (?f :spike/assert* ?fact)
  (?f :spike/members* [[_ {:type :application
                           :operator {:type :reference :name /assert}
                           :operand {:type :parameters :items [?fact] :terms {}}}] ... _]))"#;

/// "This form retracts ?fact", one fact a member.
const RULE_RETRACT: &str = r#"(deduce (?f :spike/retract* ?fact)
  (?f :spike/members* [[_ {:type :application
                           :operator {:type :reference :name /retract}
                           :operand {:type :parameters :items [?fact] :terms {}}}] ... _]))"#;

/// The collected sets of a form, in one rule that pulls the facts.
const RULE_EXPANSION: &str = r#"(deduce (?f :spike/expansion {:assert ?a :retract ?r})
  (?f :spike/assert* (distinct ?a)) (?f :spike/retract* (distinct ?r)))"#;

/// The rules of part A in the order they are installed.
const RULES: [(&str, &str); 5] = [
    ("members", RULE_MEMBERS),
    ("walk", RULE_WALK),
    ("assert", RULE_ASSERT),
    ("retract", RULE_RETRACT),
    ("expansion", RULE_EXPANSION),
];

/// A branch on in-memory storage and the analyzer of what was submitted.
struct Bench {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    analyzer: Analyzer,
}

impl Bench {
    async fn open() -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Ok(Bench {
            operator,
            branch,
            analyzer: Analyzer::new()?,
        })
    }

    /// Check `text` and commit what it installs. The time to check and
    /// the time to apply.
    async fn submit(&mut self, text: &str) -> Result<(Duration, Duration)> {
        let started = Instant::now();
        let checked = check(&self.analyzer, text);
        let checking = started.elapsed();
        if let Some(refused) = checked.refusals().next() {
            bail!("refused: {}", refused.message);
        }
        let started = Instant::now();
        apply(&mut self.analyzer, &self.branch, &checked, &self.operator)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        Ok((checking, started.elapsed()))
    }

    /// `text`, a select, checked by what was submitted so far.
    fn prepare(&self, text: &str) -> Result<Checked> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("refused: {}", refused.message);
        }
        Ok(checked)
    }

    /// The rows of a prepared select, as the notation answers them.
    async fn rows(&self, checked: &Checked) -> Result<Vec<Syntax>> {
        let mut rows = Vec::new();
        for form in answer(&self.branch, checked, &self.operator).await.forms {
            rows.extend(form.answered.map_err(|error| anyhow::anyhow!("{error}"))?);
        }
        Ok(rows)
    }

    /// How many rows the engine gives a prepared select, with nothing of
    /// the notation's between: the query and the rules laid over it,
    /// read from the branch.
    async fn engine_rows(&self, checked: &Checked) -> Result<usize> {
        let mut count = 0;
        for step in checked.steps() {
            if let Step::Query(query) = step {
                let mut rules = query.laid.clone();
                rules.extend(query.rule.clone());
                let read = self
                    .branch
                    .read(query.select.clone(), &rules, &self.operator)
                    .await
                    .map_err(|error| anyhow::anyhow!("{error}"))?;
                count += read.rows.len();
            }
        }
        Ok(count)
    }

    /// The values the engine binds in the rows of a prepared select,
    /// besides the entity: each row's, in the order of its fields.
    async fn engine_values(&self, checked: &Checked) -> Result<Vec<Vec<Value>>> {
        let mut found = Vec::new();
        for step in checked.steps() {
            if let Step::Query(query) = step {
                let mut rules = query.laid.clone();
                rules.extend(query.rule.clone());
                let read = self
                    .branch
                    .read(query.select.clone(), &rules, &self.operator)
                    .await
                    .map_err(|error| anyhow::anyhow!("{error}"))?;
                for row in read.rows {
                    let mut values = Vec::new();
                    for (field, term) in row.terms().iter() {
                        if field != "this"
                            && let Ok(binding) = row.source().lookup(term)
                            && let Ok(value) = binding.content()
                        {
                            values.push(value);
                        }
                    }
                    found.push(values);
                }
            }
        }
        Ok(found)
    }

    /// The forms the rows of `text`, a select of a relation whose value
    /// is a form, hold: each value the engine binds that reads as a
    /// form, as text, sorted.
    async fn forms(&self, text: &str) -> Result<Vec<String>> {
        let mut forms: Vec<String> = self
            .engine_values(&self.prepare(text)?)
            .await?
            .iter()
            .flatten()
            .filter_map(|value| Syntax::try_from(value).ok())
            .map(|form| form.to_string())
            .collect();
        forms.sort();
        Ok(forms)
    }

    /// The rows of `text`, a select.
    async fn select(&self, text: &str) -> Result<Vec<Syntax>> {
        self.rows(&self.prepare(text)?).await
    }

    /// Hold `fact` in the branch's memory line: nothing is committed.
    fn hold(&self, fact: ConceptStatement) -> Result<()> {
        self.branch
            .overlay()
            .assert(fact)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        Ok(())
    }
}

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// The attribute a form's value is kept under.
fn form_is() -> Result<AttributeDescriptor> {
    Ok(serde_json::from_value(
        json!({ "the": "syntax.form/is", "as": "composite:map" }),
    )?)
}

/// The fact that holds `form` whole: its entity, and its value under
/// `syntax.form/is`.
fn fact(is: &AttributeDescriptor, form: &Syntax) -> Result<ConceptStatement> {
    Ok(ConceptStatement {
        this: form.entity()?,
        with: vec![is.resolve(form.value()?)?],
    })
}

/// The forms in the set `value` is, as text, sorted.
fn members(value: &Value) -> Result<Vec<String>> {
    let mut forms = Vec::new();
    for member in dialog_notation::value::list(value)?.context("a set")? {
        forms.push(Syntax::try_from(&member)?.to_string());
    }
    forms.sort();
    Ok(forms)
}

/// The set under `key` in `form`, wherever it stands: a named part of
/// an application, or an entry of a map in it.
fn keyed<'a>(form: &'a Syntax, key: &str) -> Option<&'a Syntax> {
    match form {
        Syntax::Application(_, operand) => operand
            .terms
            .get(key)
            .or_else(|| operand.items.iter().find_map(|item| keyed(item, key))),
        Syntax::Map(entries) => entries.iter().find_map(|(name, held)| {
            let said = name.to_string();
            (said == format!(":{key}") || said == key).then_some(held)
        }),
        _ => None,
    }
}

/// The members of the set under `key` of an `induce`, as text, sorted.
fn induced(form: &Syntax, key: &str) -> Vec<String> {
    let mut members: Vec<String> = match keyed(form, key) {
        Some(Syntax::Map(entries)) => entries
            .iter()
            .map(|(_, member)| member.to_string())
            .collect(),
        _ => Vec::new(),
    };
    members.sort();
    members
}

/// Today's expander with the rules of `fixtures/core-form.clj` defined.
fn expander() -> Result<Rules> {
    let mut rules = Rules::prelude();
    let trees: Vec<Syntax> = read(include_str!("fixtures/core-form.clj"))?
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?;
    let written: Vec<(usize, &Syntax)> = trees
        .iter()
        .enumerate()
        .filter(|(_, tree)| Rule::is(tree))
        .collect();
    let count = written.len();
    let refused = rules.define_all(written);
    if !refused.is_empty() {
        bail!("the fixture's rules were refused: {refused:?}");
    }
    let kept = rules.definition("app/do").map_or(0, <[Rule]>::len);
    println!("SPIKE baseline rules read from fixtures/core-form.clj: {count}, of app/do: {kept}");
    Ok(rules)
}

fn ms(duration: Duration) -> String {
    format!("{:.3}", duration.as_secs_f64() * 1000.0)
}

fn median(times: &mut [Duration]) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// `median min max` of `times`, in milliseconds.
fn spread(times: &mut [Duration]) -> String {
    if times.is_empty() {
        return "no runs".into();
    }
    let median = median(times);
    format!(
        "median_ms={} min_ms={} max_ms={} runs={}",
        ms(median),
        ms(times[0]),
        ms(times[times.len() - 1]),
        times.len()
    )
}

fn short(text: &str) -> String {
    let mut short: String = text.chars().take(300).collect();
    if short.len() < text.len() {
        short.push('…');
    }
    short.replace('\n', " ")
}

/// A bench with the claims and the rules of part A installed, in the
/// order `order` gives.
async fn installed(order: &[usize]) -> Result<Bench> {
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    for at in order {
        bench.submit(RULES[*at].1).await?;
    }
    Ok(bench)
}

/// The select of the assert facts, of the retract facts and of the
/// collected record of every form held in the memory line. The facts
/// are read `:in :session`, where a fact in the memory line is; the
/// record, which a fold derives, is read naming no layer, which is
/// `:in :memory`: it answers nothing `:in :session` (see the layer notes
/// part A prints).
const ASSERTS: &str = "(select (?f :spike/assert* ?fact :in :session))";
const RETRACTS: &str = "(select (?f :spike/retract* ?fact :in :session))";
const RECORDS: &str = "(select (?f :spike/expansion ?e))";

/// What the engine derives of the forms held: the assert facts, the
/// retract facts, and the two sets of the collected record of the one
/// form held, each as the forms they hold, as text.
async fn derived(bench: &Bench) -> Result<(Vec<String>, Vec<String>, Vec<String>, Vec<String>)> {
    let asserts = bench.forms(ASSERTS).await?;
    let retracts = bench.forms(RETRACTS).await?;
    let (mut collected_asserts, mut collected_retracts) = (Vec::new(), Vec::new());
    for row in bench.engine_values(&bench.prepare(RECORDS)?).await? {
        for value in row {
            if let Some(record) = dialog_notation::value::record(&value)? {
                collected_asserts.extend(members(record.get("assert").context(":assert")?)?);
                collected_retracts.extend(members(record.get("retract").context(":retract")?)?);
            }
        }
    }
    Ok((asserts, retracts, collected_asserts, collected_retracts))
}

/// Part A: feasibility.
async fn part_a_feasibility() -> Result<()> {
    println!(
        "SPIKE A approach=1 the form stored whole as one value, taken apart by the engine's map and list patterns"
    );
    for (name, rule) in RULES {
        println!(
            "SPIKE A rule {name}: {}",
            rule.split_whitespace().collect::<Vec<_>>().join(" ")
        );
    }
    let is = form_is()?;
    let form = tree(FORM)?;
    let entity = form.entity()?;

    let bench = installed(&[0, 1, 2, 3, 4]).await?;
    bench.hold(fact(&is, &form)?)?;
    println!(
        "SPIKE A stored (in the branch's memory line) {entity} :syntax.form/is <value of {} bytes>",
        form.encode()?.len()
    );

    // What a pattern that names the operator the wrong way answers.
    let wrong = bench
        .select("(select (?f :form/is {:operator {:type :reference :name /app/do} ... _}))")
        .await?;
    println!(
        "SPIKE A note: a pattern naming the operator `/app/do` answers {} rows and says nothing; `app/do` is the spelling (a word with no namespace is `/assert`)",
        wrong.len()
    );

    let members = bench
        .select("(select (?f :spike/members* ?m :in :session))")
        .await?;
    println!(
        "SPIKE A helper facts :spike/members* (one a suffix of the set's list): {}",
        members.len()
    );
    for row in bench.select(ASSERTS).await? {
        println!("SPIKE A engine row: {}", short(&row.to_string()));
    }
    for row in bench.select(RETRACTS).await? {
        println!("SPIKE A engine row: {}", short(&row.to_string()));
    }
    let (asserts, retracts, collected_asserts, collected_retracts) = derived(&bench).await?;
    println!("SPIKE A engine asserts (decoded to forms): {asserts:?}");
    println!("SPIKE A engine retracts (decoded to forms): {retracts:?}");

    // Which layer a select reads: the facts of a form in the memory
    // line are in `:session`.
    for relation in [
        ":form/is",
        ":spike/members*",
        ":spike/assert*",
        ":spike/retract*",
        ":spike/expansion",
    ] {
        let bare = bench
            .select(&format!("(select (?f {relation} ?v))"))
            .await?
            .len();
        let memory = bench
            .select(&format!("(select (?f {relation} ?v :in :memory))"))
            .await?
            .len();
        let session = bench
            .select(&format!("(select (?f {relation} ?v :in :session))"))
            .await?
            .len();
        println!(
            "SPIKE A layer note: rows of (select (?f {relation} ?v)) naming no layer={bare}, `:in :memory`={memory}, `:in :session`={session}"
        );
    }

    // Collecting inside a rule, three ways.
    // 1. The engine's `reduce` clause on a deductive rule.
    let reduced: Result<dialog_query::DeductiveRuleDescriptor, _> = serde_json::from_value(json!({
        "deduce": { "with": { "asserts": { "the": "spike.form/asserts" } } },
        "when": [{
            "assert": { "with": { "fact": { "the": "spike.form/assert", "cardinality": "many" } } },
            "where": { "this": { "?": { "name": "this" } }, "fact": { "?": { "name": "fact" } } }
        }],
        "reduce": { "asserts": { "apply": "distinct", "of": { "?": { "name": "fact" } } } }
    }));
    match reduced {
        Ok(descriptor) => match descriptor.compile() {
            Ok(_) => println!("SPIKE A collect-in-rule (engine `reduce` clause): compiled"),
            Err(error) => println!(
                "SPIKE A collect-in-rule (engine `reduce` clause): REFUSED when compiled: {}",
                short(&error.to_string())
            ),
        },
        Err(error) => {
            println!("SPIKE A collect-in-rule (engine `reduce` clause): REFUSED when read: {error}")
        }
    }
    // 2. The notation's fold in a head that derives, over a derived
    //    relation.
    let mut folding = installed(&[0, 1, 2, 3]).await?;
    folding.hold(fact(&is, &form)?)?;
    match folding
        .submit("(deduce (?f :spike/asserts (distinct ?fact)) (?f :spike/assert* ?fact))")
        .await
    {
        Ok(_) => {
            let rows = folding.select("(select (?f :spike/asserts ?s))").await?;
            println!(
                "SPIKE A collect-in-rule (notation, `(distinct ?fact)` in the head): accepted, rows={}",
                rows.len()
            );
            for row in rows {
                println!("SPIKE A collect-in-rule row: {}", short(&row.to_string()));
            }
        }
        Err(error) => println!(
            "SPIKE A collect-in-rule (notation, `(distinct ?fact)` in the head): REFUSED: {error:#}"
        ),
    }
    // 3. A rule that pulls both sets by a fold read in a premise, which
    //    is `RULE_EXPANSION`, installed above.
    let records = bench.select(RECORDS).await?;
    println!(
        "SPIKE A collect-in-rule (notation, `(distinct ?a)` read in a premise, rule `expansion`): rows={}",
        records.len()
    );
    for record in &records {
        println!("SPIKE A collected record: {}", short(&record.to_string()));
    }
    println!(
        "SPIKE A collected by the rule `expansion` (decoded to forms): asserts={collected_asserts:?} retracts={collected_retracts:?}"
    );

    // Collected in test code from the rows, as the brief asks.
    println!(
        "SPIKE A collected in test code from the rows: asserts={asserts:?} retracts={retracts:?}"
    );
    println!(
        "SPIKE A collected by the rule == collected in test code: asserts={} retracts={}",
        collected_asserts == asserts,
        collected_retracts == retracts
    );
    assert_eq!(collected_asserts, asserts);
    assert_eq!(collected_retracts, retracts);

    // Today's expander, for the same form.
    let rules = expander()?;
    let steps = rules
        .steps(&form)
        .map_err(|(_, error)| anyhow::anyhow!("{error}"))?;
    let names: Vec<&str> = steps.iter().map(|step| step.rule.as_str()).collect();
    let last = steps.last().context("a step")?;
    println!("SPIKE A expander steps: {names:?}");
    println!("SPIKE A expander result: {}", last.form);
    let expected_asserts = induced(&last.form, "assert");
    let expected_retracts = induced(&last.form, "retract");
    println!("SPIKE A expander asserts: {expected_asserts:?} retracts: {expected_retracts:?}");
    println!(
        "SPIKE A engine == expander: asserts={} retracts={}",
        asserts == expected_asserts,
        retracts == expected_retracts
    );
    assert_eq!(asserts, expected_asserts);
    assert_eq!(retracts, expected_retracts);
    assert_eq!(asserts, ["(?i :item/tag* ?b)"]);
    assert_eq!(retracts, ["(?i :item/tag* ?a)"]);

    // The rules installed in the opposite order.
    let reversed = installed(&[4, 3, 2, 1, 0]).await?;
    reversed.hold(fact(&is, &form)?)?;
    let other = derived(&reversed).await?;
    println!(
        "SPIKE A rules installed in the opposite order (expansion, retract, assert, walk, members): same asserts={} same retracts={} same collected sets={}",
        other.0 == asserts,
        other.1 == retracts,
        other.2 == collected_asserts && other.3 == collected_retracts
    );
    assert_eq!(
        other,
        (asserts, retracts, collected_asserts, collected_retracts)
    );

    // One fact a member: a form with two asserts gives two.
    let two = tree(FORM_TWO)?;
    let both = installed(&[0, 1, 2, 3, 4]).await?;
    both.hold(fact(&is, &two)?)?;
    let (asserts, retracts, collected_asserts, collected_retracts) = derived(&both).await?;
    println!(
        "SPIKE A a form with two asserts and one retract: asserts={asserts:?} retracts={retracts:?}"
    );
    assert_eq!(asserts.len(), 2);
    assert_eq!(retracts.len(), 1);
    assert_eq!(collected_asserts, asserts);
    assert_eq!(collected_retracts, retracts);
    let steps = rules
        .steps(&two)
        .map_err(|(_, error)| anyhow::anyhow!("{error}"))?;
    let last = steps.last().context("a step")?;
    assert_eq!(asserts, induced(&last.form, "assert"));
    assert_eq!(retracts, induced(&last.form, "retract"));
    println!("SPIKE A that form, engine == expander: true");
    Ok(())
}

/// How the K rules of part B guard on a form's word.
#[derive(Clone, Copy, PartialEq)]
enum Guard {
    /// A pattern over the form's whole value, the constant in it.
    Whole,
    /// A plain fact of the form's operator, which this file wrote.
    Plain,
}

impl Guard {
    fn name(self) -> &'static str {
        match self {
            Guard::Whole => "whole-value",
            Guard::Plain => "plain-fact",
        }
    }

    fn relation(self) -> &'static str {
        match self {
            Guard::Whole => ":spike/exp*",
            Guard::Plain => ":spike/pexp*",
        }
    }

    fn rule(self, word: usize) -> String {
        match self {
            Guard::Whole => format!(
                "(deduce (?f :spike/exp* ?x) (?f :form/is {{:type :application :operator {{:type :reference :name app/w{word}}} :operand {{:type :parameters :items [?x] :terms {{}}}}}}))"
            ),
            Guard::Plain => format!(
                "(deduce (?f :spike/pexp* ?x) (?f :spike/operator \"app/w{word}\") (?f :spike/operand ?x))"
            ),
        }
    }
}

const CLAIMS_B: &str = r#"
(claim (:form/is any) :syntax.form/is)
(claim (:spike/operator text) :spike.form/operator)
(claim (:spike/operand any) :spike.form/operand)
(claim (:spike/exp* any) :spike.form/exp)
(claim (:spike/pexp* any) :spike.form/pexp)
(claim (:spike/bump text) :spike.form/bump)
"#;

/// Part B for `count` rules guarded as `guard` says.
async fn hypothesis(count: usize, guard: Guard) -> Result<()> {
    let label = format!("K={count} guard={}", guard.name());
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS_B).await?;

    // Install the rules, a hundred a document.
    let started = Instant::now();
    let (mut checking, mut applying) = (Duration::ZERO, Duration::ZERO);
    let mut installed = 0;
    while installed < count {
        if started.elapsed() > BUDGET {
            println!(
                "SPIKE B {label} CAPPED: installing passed {}s with {installed} rules in; measured with those",
                BUDGET.as_secs()
            );
            break;
        }
        let upto = (installed + 100).min(count);
        let document: Vec<String> = (installed..upto).map(|word| guard.rule(word)).collect();
        let (check, apply) = bench.submit(&document.join("\n")).await?;
        checking += check;
        applying += apply;
        installed = upto;
    }
    println!(
        "SPIKE B {label} install_ms={} (check_ms={} apply_ms={}) rules={installed} documents={}",
        ms(started.elapsed()),
        ms(checking),
        ms(applying),
        installed.div_ceil(100)
    );

    // One form a word, held in memory.
    let is = form_is()?;
    let operator: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "spike.form/operator", "as": "text:" }))?;
    let operand: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "spike.form/operand", "as": "composite:map" }))?;
    let bump: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "spike.form/bump", "as": "text:" }))?;
    let mut entities = Vec::new();
    let started = Instant::now();
    for word in 0..installed {
        let form = tree(&format!("(app/w{word} {word})"))?;
        let entity = form.entity()?;
        match guard {
            Guard::Whole => bench.hold(fact(&is, &form)?)?,
            Guard::Plain => bench.hold(ConceptStatement {
                this: entity.clone(),
                with: vec![
                    operator.resolve(Value::String(format!("app/w{word}")))?,
                    operand.resolve(Syntax::Constant(Value::UnsignedInt(word as u128)).value()?)?,
                ],
            })?,
        }
        entities.push(entity);
    }
    println!(
        "SPIKE B {label} forms_held={} (one a word) read_and_hold_ms={}",
        entities.len(),
        ms(started.elapsed())
    );
    let bumped = tree("(app/bump 0)")?.entity()?;

    // A query bound to one form's entity, a different form each time.
    let runs = 21;
    let queries: Vec<Checked> = (0..=runs)
        .map(|run| {
            let entity = &entities[(run * 7 + 3) % entities.len()];
            bench.prepare(&format!(
                "(select ({entity} {} ?x :in :session))",
                guard.relation()
            ))
        })
        .collect::<Result<_>>()?;

    // Warm-up, and the check that it answers the one row.
    let started = Instant::now();
    let rows = bench.rows(&queries[runs]).await?;
    println!(
        "SPIKE B {label} warm-up (first query after install) ms={} rows={}",
        ms(started.elapsed()),
        rows.len()
    );
    assert_eq!(rows.len(), 1, "{rows:?}");

    // Cold: the memory line changed since the last query, and the form
    // asked about is another.
    let phase = Instant::now();
    let mut cold = Vec::new();
    for (run, query) in queries.iter().take(runs).enumerate() {
        if phase.elapsed() > BUDGET {
            println!(
                "SPIKE B {label} CAPPED: the bound queries passed {}s after {run} runs",
                BUDGET.as_secs()
            );
            break;
        }
        bench.hold(ConceptStatement {
            this: bumped.clone(),
            with: vec![bump.resolve(Value::String(format!("{run}")))?],
        })?;
        let started = Instant::now();
        let rows = bench.rows(query).await?;
        cold.push(started.elapsed());
        assert_eq!(rows.len(), 1);
    }
    println!(
        "SPIKE B {label} bound query, another form each run, memory changed between runs: {}",
        spread(&mut cold)
    );

    // The same query again and again, nothing changed between.
    let phase = Instant::now();
    let mut same = Vec::new();
    for run in 0..runs {
        if phase.elapsed() > BUDGET {
            println!(
                "SPIKE B {label} CAPPED: the repeated query passed {}s after {run} runs",
                BUDGET.as_secs()
            );
            break;
        }
        let started = Instant::now();
        let rows = bench.rows(&queries[0]).await?;
        same.push(started.elapsed());
        assert_eq!(rows.len(), 1);
    }
    println!(
        "SPIKE B {label} bound query, the same one repeated, nothing changed: {}",
        spread(&mut same)
    );

    // The engine alone, with none of the notation's reading of rows.
    let phase = Instant::now();
    let mut engine = Vec::new();
    for (run, query) in queries.iter().take(runs).enumerate() {
        if phase.elapsed() > BUDGET {
            println!(
                "SPIKE B {label} CAPPED: the engine reads passed {}s after {run} runs",
                BUDGET.as_secs()
            );
            break;
        }
        bench.hold(ConceptStatement {
            this: bumped.clone(),
            with: vec![bump.resolve(Value::String(format!("e{run}")))?],
        })?;
        let started = Instant::now();
        let rows = bench.engine_rows(query).await?;
        engine.push(started.elapsed());
        assert_eq!(rows, 1);
    }
    println!(
        "SPIKE B {label} bound query, engine read alone (no rows made into syntax), memory changed between runs: {}",
        spread(&mut engine)
    );

    // For scale: every form at once.
    let every = bench.prepare(&format!(
        "(select (?f {} ?x :in :session))",
        guard.relation()
    ))?;
    let started = Instant::now();
    let rows = bench.rows(&every).await?;
    println!(
        "SPIKE B {label} unbound query (every form) ms={} rows={}",
        ms(started.elapsed()),
        rows.len()
    );
    assert_eq!(rows.len(), entities.len());

    // Control: the same rules, and one form held, the one asked about.
    bench.branch.overlay().clear();
    let word = 3 % entities.len();
    let form = tree(&format!("(app/w{word} {word})"))?;
    match guard {
        Guard::Whole => bench.hold(fact(&is, &form)?)?,
        Guard::Plain => bench.hold(ConceptStatement {
            this: form.entity()?,
            with: vec![
                operator.resolve(Value::String(format!("app/w{word}")))?,
                operand.resolve(Syntax::Constant(Value::UnsignedInt(word as u128)).value()?)?,
            ],
        })?,
    }
    let phase = Instant::now();
    let mut alone = Vec::new();
    for run in 0..runs {
        if phase.elapsed() > BUDGET {
            println!(
                "SPIKE B {label} CAPPED: the control passed {}s after {run} runs",
                BUDGET.as_secs()
            );
            break;
        }
        bench.hold(ConceptStatement {
            this: bumped.clone(),
            with: vec![bump.resolve(Value::String(format!("c{run}")))?],
        })?;
        let started = Instant::now();
        let rows = bench.rows(&queries[0]).await?;
        alone.push(started.elapsed());
        assert_eq!(rows.len(), 1);
    }
    println!(
        "SPIKE B {label} control, bound query with ONE form held (the same {installed} rules), memory changed between runs: {}",
        spread(&mut alone)
    );
    Ok(())
}

/// Part B: hypothesis H3.
async fn part_b_hypothesis_h3() -> Result<()> {
    println!(
        "SPIKE B H3: K rules deriving one relation, each guarded by its own operator word; a query bound to one form's entity"
    );
    for guard in [Guard::Whole, Guard::Plain] {
        for count in sizes("SPIKE_KS", &[10, 100, 1000]) {
            hypothesis(count, guard).await?;
        }
    }
    Ok(())
}

/// The sizes a part runs, `default` or what the environment names.
fn sizes(variable: &str, default: &[usize]) -> Vec<usize> {
    match std::env::var(variable) {
        Ok(given) => given
            .split(',')
            .filter_map(|size| size.trim().parse().ok())
            .collect(),
        Err(_) => default.to_vec(),
    }
}

/// The `at`th `app/do` of run `run`: the form of the brief with one more
/// premise, whose constant differs.
fn nth(run: usize, at: usize) -> String {
    format!(
        "(app/do {{:effect #{{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}}
         :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) (?i :item/batch {})}}}})",
        run * 1_000_000 + at
    )
}

/// Part C for `count` forms.
async fn cost(count: usize, rules: &Rules) -> Result<()> {
    let runs = if count <= 100 { 5 } else { 3 };
    let is = form_is()?;
    let bench = installed(&[0, 1, 2, 3, 4]).await?;
    let asserts = bench.prepare(ASSERTS)?;
    let retracts = bench.prepare(RETRACTS)?;
    let records = bench.prepare(RECORDS)?;

    // The forms of every run, read before anything is timed: reading
    // text is the same work on both sides.
    let started = Instant::now();
    let written: Vec<Vec<Syntax>> = (0..=runs)
        .map(|run| (0..count).map(|at| tree(&nth(run, at))).collect())
        .collect::<Result<_>>()?;
    let reading = started.elapsed() / (runs as u32 + 1);

    // Warm-up, with forms no timed run holds.
    let started = Instant::now();
    for form in &written[runs] {
        bench.hold(fact(&is, form)?)?;
    }
    assert_eq!(bench.rows(&asserts).await?.len(), count);
    for form in &written[runs] {
        rules
            .steps(form)
            .map_err(|(_, error)| anyhow::anyhow!("{error}"))?;
    }
    let warming = started.elapsed();

    let (mut encode, mut hold, mut ask_asserts, mut ask_retracts, mut ask_records) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut engine_asserts, mut engine_retracts) = (Vec::new(), Vec::new());
    let mut expand = Vec::new();
    let (mut value_of, mut entity_of, mut resolve) = (Vec::new(), Vec::new(), Vec::new());
    let phase = Instant::now();
    for (run, forms) in written.iter().take(runs).enumerate() {
        if run > 0 && phase.elapsed() > BUDGET {
            println!(
                "SPIKE C N={count} CAPPED: passed {}s after {run} runs",
                BUDGET.as_secs()
            );
            break;
        }
        bench.branch.overlay().clear();

        // (i) The engine: the facts of N forms, then what is derived.
        let started = Instant::now();
        let values: Vec<Value> = forms.iter().map(Syntax::value).collect::<Result<_, _>>()?;
        let valued = started.elapsed();
        let started = Instant::now();
        let entities: Vec<_> = forms.iter().map(Syntax::entity).collect::<Result<_, _>>()?;
        let named = started.elapsed();
        let started = Instant::now();
        let mut facts = Vec::with_capacity(count);
        for (this, value) in entities.into_iter().zip(values) {
            facts.push(ConceptStatement {
                this,
                with: vec![is.resolve(value)?],
            });
        }
        let resolved = started.elapsed();
        encode.push(valued + named + resolved);
        value_of.push(valued);
        entity_of.push(named);
        resolve.push(resolved);
        let started = Instant::now();
        for fact in facts {
            bench.hold(fact)?;
        }
        hold.push(started.elapsed());

        let started = Instant::now();
        let rows = bench.rows(&asserts).await?;
        ask_asserts.push(started.elapsed());
        assert_eq!(rows.len(), count);
        let started = Instant::now();
        let rows = bench.rows(&retracts).await?;
        ask_retracts.push(started.elapsed());
        assert_eq!(rows.len(), count);
        let started = Instant::now();
        let rows = bench.rows(&records).await?;
        ask_records.push(started.elapsed());
        assert_eq!(rows.len(), count);

        // The same two reads by the engine alone, asked again of the
        // same memory.
        let started = Instant::now();
        assert_eq!(bench.engine_rows(&asserts).await?, count);
        engine_asserts.push(started.elapsed());
        let started = Instant::now();
        assert_eq!(bench.engine_rows(&retracts).await?, count);
        engine_retracts.push(started.elapsed());

        // (ii) Today's expander, the same forms.
        let started = Instant::now();
        let mut steps = 0;
        for form in forms {
            steps += rules
                .steps(form)
                .map_err(|(_, error)| anyhow::anyhow!("{error}"))?
                .len();
        }
        expand.push(started.elapsed());
        // One step parts the effects by their kind and one comes to the
        // `induce`.
        assert_eq!(steps, count * 2, "two steps a form");
    }
    println!(
        "SPIKE C N={count} (not timed on either side) reading the text to trees: ms={}; warm-up run ms={}",
        ms(reading),
        ms(warming)
    );
    let mut both: Vec<Duration> = encode.iter().zip(&hold).map(|(a, b)| *a + *b).collect();
    let mut asked: Vec<Duration> = ask_asserts
        .iter()
        .zip(&ask_retracts)
        .map(|(a, b)| *a + *b)
        .collect();
    let mut total: Vec<Duration> = both.iter().zip(&asked).map(|(a, b)| *a + *b).collect();
    println!(
        "SPIKE C N={count} engine store (value+entity of each form, then held in memory): {}",
        spread(&mut both)
    );
    println!(
        "SPIKE C N={count} engine store, value+entity+resolve alone: {}",
        spread(&mut encode)
    );
    println!(
        "SPIKE C N={count} engine store, Syntax::value() alone: {}",
        spread(&mut value_of)
    );
    println!(
        "SPIKE C N={count} engine store, Syntax::entity() alone: {}",
        spread(&mut entity_of)
    );
    println!(
        "SPIKE C N={count} engine store, AttributeDescriptor::resolve alone: {}",
        spread(&mut resolve)
    );
    println!(
        "SPIKE C N={count} engine store, held in memory alone: {}",
        spread(&mut hold)
    );
    println!(
        "SPIKE C N={count} engine query asserts+retracts of all N (first ask after the store): {}",
        spread(&mut asked)
    );
    println!(
        "SPIKE C N={count} engine query asserts alone (asked first): {}",
        spread(&mut ask_asserts)
    );
    println!(
        "SPIKE C N={count} engine query retracts alone (asked second): {}",
        spread(&mut ask_retracts)
    );
    println!(
        "SPIKE C N={count} engine query collected record of all N (asked third): {}",
        spread(&mut ask_records)
    );
    println!(
        "SPIKE C N={count} engine read alone (no rows made into syntax), asserts, asked again of the same memory: {}",
        spread(&mut engine_asserts)
    );
    println!(
        "SPIKE C N={count} engine read alone (no rows made into syntax), retracts, asked again of the same memory: {}",
        spread(&mut engine_retracts)
    );
    println!(
        "SPIKE C N={count} engine store+query total: {}",
        spread(&mut total)
    );
    println!(
        "SPIKE C N={count} expander steps() over all N (2 steps a form, to `induce`): {}",
        spread(&mut expand)
    );
    let (total, expand) = (median(&mut total), median(&mut expand));
    println!(
        "SPIKE C N={count} per form, from the medians: engine_us={:.1} expander_us={:.1} engine/expander={:.1}",
        total.as_secs_f64() * 1e6 / count as f64,
        expand.as_secs_f64() * 1e6 / count as f64,
        total.as_secs_f64() / expand.as_secs_f64()
    );
    Ok(())
}

/// Part C: cost a form against today's expander.
async fn part_c_cost_a_form() -> Result<()> {
    println!(
        "SPIKE C cost a form: the engine (store the forms' facts in memory, query the derived asserts and retracts) against Rules::steps"
    );
    let started = Instant::now();
    let rules = expander()?;
    println!(
        "SPIKE C expander set up (prelude and the fixture's rules) ms={}",
        ms(started.elapsed())
    );
    let started = Instant::now();
    let bench = installed(&[0, 1, 2, 3, 4]).await?;
    println!(
        "SPIKE C engine set up (a branch, the claims and the five rules checked and committed) ms={}",
        ms(started.elapsed())
    );
    drop(bench);
    for count in sizes("SPIKE_NS", &[1, 10, 100, 1000]) {
        cost(count, &rules).await?;
    }
    Ok(())
}

/// Part D: two rules that conclude different values of one relation for
/// the same form. What a select answers, of a relation that holds one
/// value and of one that holds many, in each layer, and whether a rule
/// can count them.
async fn part_d_two_rules_two_values() -> Result<()> {
    let is = form_is()?;
    let form = tree(FORM)?;
    let claims = r#"
(claim (:form/is any) :syntax.form/is)
(claim (:spike/deduction text) :spike.form/deduction)
(claim (:spike/deduction* text) :spike.form/deductions)
(claim (:spike/deductions natural) :spike.form/count)
"#;
    for (label, first, second) in [("one, two", "one", "two"), ("two, one", "two", "one")] {
        let mut bench = Bench::open().await?;
        bench.submit(claims).await?;
        for author in [first, second] {
            for relation in [":spike/deduction", ":spike/deduction*"] {
                let rule = format!(r#"(deduce (?f {relation} "by {author}") (?f :form/is ?v))"#);
                match bench.submit(&rule).await {
                    Ok(_) => {}
                    Err(error) => println!("SPIKE D [{label}] REFUSED {rule}: {error:#}"),
                }
            }
        }
        bench.hold(fact(&is, &form)?)?;
        for relation in [":spike/deduction", ":spike/deduction*"] {
            for layer in ["", " :in :memory", " :in :session"] {
                let text = format!("(select (?f {relation} ?d{layer}))");
                match bench.select(&text).await {
                    Ok(rows) => println!(
                        "SPIKE D [{label}] {text} rows={} {:?}",
                        rows.len(),
                        rows.iter()
                            .map(|row| short(&row.to_string()))
                            .collect::<Vec<_>>()
                    ),
                    Err(error) => println!("SPIKE D [{label}] {text} REFUSED: {error:#}"),
                }
            }
        }
        let count = r#"(deduce (?f :spike/deductions (count ?d)) (?f :spike/deduction* ?d))"#;
        match bench.submit(count).await {
            Ok(_) => {
                for layer in ["", " :in :memory", " :in :session"] {
                    let text = format!("(select (?f :spike/deductions ?n{layer}))");
                    match bench.select(&text).await {
                        Ok(rows) => println!(
                            "SPIKE D [{label}] {text} rows={} {:?}",
                            rows.len(),
                            rows.iter()
                                .map(|row| short(&row.to_string()))
                                .collect::<Vec<_>>()
                        ),
                        Err(error) => println!("SPIKE D [{label}] {text} REFUSED: {error:#}"),
                    }
                }
            }
            Err(error) => println!("SPIKE D [{label}] count rule REFUSED: {error:#}"),
        }
    }
    Ok(())
}

/// The three parts, one after another, so that nothing else runs while
/// one is timed.
#[dialog_common::test]
async fn spike() -> Result<()> {
    let parts = std::env::var("SPIKE_PARTS").unwrap_or_else(|_| "abc".into());
    println!(
        "SPIKE profile: debug_assertions={} parts={parts}",
        cfg!(debug_assertions)
    );
    if parts.contains('a') {
        part_a_feasibility().await?;
    }
    if parts.contains('d') {
        part_d_two_rules_two_values().await?;
    }
    if parts.contains('b') {
        part_b_hypothesis_h3().await?;
    }
    if parts.contains('c') {
        part_c_cost_a_form().await?;
    }
    Ok(())
}
