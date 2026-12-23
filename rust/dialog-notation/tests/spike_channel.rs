//! SPIKE, not a test of behaviour: compiling a source text as an
//! invocation, its forms rows of a channel, taken apart by the rules of
//! `spike_engine.rs` part A while the dispatch runs.
//!
//! It prints lines that start with `CHANNEL ` and asserts little: that
//! the facts derived equal the first spike's, and the row counts of the
//! timed runs. Run it alone:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test spike_channel -- --nocapture
//! ```
//!
//! `SPIKE_PARTS=37` runs parts 3 and 7 alone; `SPIKE_NS=1,10` names the
//! sizes of part 7. The parts are numbered after the questions asked:
//!
//! 1. Forms in: each form sent into `channel:syntax` as one row,
//!    `(form:<hash> :syntax.form/is <Syntax::value()>)`.
//! 2. Results out: read from `channel:compiled` with `Arrivals`, inside
//!    the body of `Stack::transact`, from a stack transaction that is
//!    committed and never published, and by a query with the forms laid
//!    over it.
//! 3. The loop: a rule that writes a form's expansion into
//!    `channel:syntax` for the next tick.
//! 4. Nothing stored: the head, the archive blocks written, the effects
//!    performed and the rows of the stack's own layer, around a compile.
//! 5. Rules that are not committed: held in `session:`, or laid over a
//!    query.
//! 6. In which layer each derived relation answers during the tick
//!    (printed by part 1), and whether a fold takes in the primary
//!    (printed by part 4).
//! 7. Cost.
//!
//! What is real and what is a shortcut:
//!
//! - The rules are ordinary `deduce` and `induce` rules written in the
//!   notation, checked by the analyzer and evaluated by the engine.
//!   Nothing of the hand-written expander runs.
//! - A named channel, `channel:syntax`, takes the forms, and another,
//!   `channel:compiled`, the results: the loopback hands back what is
//!   sent into it as a command, which part 1 shows.
//! - The engine side stops where the first spike's did: the facts "this
//!   form asserts X", "this form retracts Y" and one record of the two
//!   sets. It builds no `induce`.
//! - `app/assert-each` expands to one `app/do` for each fact, not to one
//!   `app/do` asserting them all: no fold gives the list of pairs a set
//!   is kept as.
//! - The branch is on in-memory storage (`VolatileSpace`), one writer,
//!   one stack.

// Native only: it times with `std::time::Instant` and counts the
// effects performed through `dialog-capability`, a native dev-dependency
// of this crate. On wasm nothing of it is built, and no other test
// covers it there: it is a spike that measures, not a test of behaviour.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use std::any::type_name;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use dialog_capability::{Command, Provider, Resume};
use dialog_common::{Held, Holds};

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Change, Changes, Entity, Fact, Selector, Statement as _, Value};
use dialog_notation::{Analyzer, Checked, Query, Step, Syntax, check, read, stage};
use dialog_peer::helpers::metered::{Metered, Tally};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::AttributeDescriptor;
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::query::Output as _;
use dialog_repository::{Branch, Stack};
use dialog_repository::{InvocationReport, session_layer};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::json;

type Operator = Counted<Metered<Peer<VolatileSpace, Session>, Tally>>;

/// An operator that counts every effect performed through it, by the
/// name of the command's type.
#[derive(Clone)]
struct Counted<Env> {
    inner: Env,
    performed: Arc<Mutex<BTreeMap<&'static str, usize>>>,
}

impl<Env: Holds> Holds for Counted<Env> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

impl<C: Command, Env: Provider<C>> Provider<C> for Counted<Env> {
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        *self
            .performed
            .lock()
            .expect("a lock")
            .entry(type_name::<C>())
            .or_default() += 1;
        self.inner.execute(input)
    }
}

impl<Env> Counted<Env> {
    fn performed(&self) -> BTreeMap<&'static str, usize> {
        self.performed.lock().expect("a lock").clone()
    }
}

/// The effects performed between `before` and `after`, each command's
/// type by its short name and how many times.
fn effects(
    before: &BTreeMap<&'static str, usize>,
    after: &BTreeMap<&'static str, usize>,
) -> String {
    let mut said = Vec::new();
    for (name, count) in after {
        let more = count - before.get(name).copied().unwrap_or(0);
        if more > 0 {
            let short: Vec<&str> = name
                .split(['<', '>', ','])
                .map(|part| part.trim().rsplit("::").next().unwrap_or(part))
                .filter(|part| !part.is_empty())
                .collect();
            said.push(format!("{}x{more}", short.join("/")));
        }
    }
    if said.is_empty() {
        "none".into()
    } else {
        said.join(" ")
    }
}

const FORM: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
         :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

const CLAIMS: &str = r#"
(claim (:form/is any) :syntax.form/is)
(claim (:spike/members* any) :spike.form/members)
(claim (:spike/assert* any) :spike.form/assert)
(claim (:spike/retract* any) :spike.form/retract)
(claim (:spike/expansion any) :spike.form/expansion)
(claim (:out/form any) :spike.out/form)
(claim (:out/members* any) :spike.out/members)
(claim (:out/assert* any) :spike.out/assert)
(claim (:out/retract* any) :spike.out/retract)
(claim (:out/expansion any) :spike.out/expansion)
(claim (:out/layer* entity) :spike.out/layer)
"#;

const RULE_MEMBERS: &str = r#"(deduce (?f :spike/members* ?members)
  (?f :form/is {:type :application
                :operator {:type :reference :name app/do}
                :operand {:type :parameters :items []
                          :terms {:effect {:type :map :entries ?members} ... _}}}))"#;
const RULE_WALK: &str = r#"(deduce (?f :spike/members* ?rest) (?f :spike/members* [_ ... ?rest]))"#;
const RULE_ASSERT: &str = r#"(deduce (?f :spike/assert* ?fact)
  (?f :spike/members* [[_ {:type :application
                           :operator {:type :reference :name /assert}
                           :operand {:type :parameters :items [?fact] :terms {}}}] ... _]))"#;
const RULE_RETRACT: &str = r#"(deduce (?f :spike/retract* ?fact)
  (?f :spike/members* [[_ {:type :application
                           :operator {:type :reference :name /retract}
                           :operand {:type :parameters :items [?fact] :terms {}}}] ... _]))"#;
const RULE_EXPANSION: &str = r#"(deduce (?f :spike/expansion {:assert ?a :retract ?r})
  (?f :spike/assert* (distinct ?a)) (?f :spike/retract* (distinct ?r)))"#;

const DEDUCTIONS: [&str; 5] = [
    RULE_MEMBERS,
    RULE_WALK,
    RULE_ASSERT,
    RULE_RETRACT,
    RULE_EXPANSION,
];

struct Bench {
    repo: dialog_repository::Repository<dialog_credentials::Credential>,
    operator: Operator,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Bench {
    async fn open() -> Result<Self> {
        let (session, profile) = test_session_with_peer().await;
        let repo = test_repo(&session, &profile).await;
        let operator = Counted {
            inner: Metered::new(session, Tally::default()),
            performed: Arc::default(),
        };
        let branch = repo.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        Ok(Bench {
            repo,
            operator,
            branch,
            stack,
            analyzer: Analyzer::new()?,
        })
    }

    fn checked(&mut self, text: &str) -> Result<Checked> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("refused: {}", refused.message);
        }
        Ok(checked)
    }

    /// Check `text`, stage it through the stack and publish.
    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = self.checked(text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, &self.operator)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    fn head(&self) -> String {
        format!("{:?}", self.branch.revision())
    }
}

fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

fn form_is() -> Result<AttributeDescriptor> {
    Ok(serde_json::from_value(
        json!({ "the": "syntax.form/is", "as": "composite:map" }),
    )?)
}

fn fact(is: &AttributeDescriptor, form: &Syntax) -> Result<ConceptStatement> {
    Ok(ConceptStatement {
        this: form.entity()?,
        with: vec![is.resolve(form.value()?)?],
    })
}

fn short(text: &str) -> String {
    let mut short: String = text.chars().take(200).collect();
    if short.len() < text.len() {
        short.push('…');
    }
    short.replace('\n', " ")
}

fn shown(value: &Value) -> String {
    match Syntax::try_from(value) {
        Ok(form) => form.to_string(),
        Err(_) => short(&format!("{value:?}")),
    }
}

fn ms(duration: Duration) -> String {
    format!("{:.3}", duration.as_secs_f64() * 1000.0)
}

fn spread(times: &mut [Duration]) -> String {
    if times.is_empty() {
        return "no runs".into();
    }
    times.sort();
    format!(
        "median_ms={} min_ms={} max_ms={} runs={}",
        ms(times[times.len() / 2]),
        ms(times[0]),
        ms(times[times.len() - 1]),
        times.len()
    )
}

fn syntax_channel() -> Entity {
    "channel:syntax".parse().expect("an entity")
}

fn compiled_channel() -> Entity {
    "channel:compiled".parse().expect("an entity")
}

/// The facts `changes` asserts.
fn asserted(changes: &Changes) -> Vec<Fact> {
    changes
        .iter()
        .filter_map(|(of, the, change)| match change {
            Change::Assert(is, _) => Some(Fact {
                the: the.clone(),
                of: of.clone(),
                is: is.clone(),
            }),
            Change::Retract(_) => None,
        })
        .collect()
}

/// The rows of `rows` under the attribute `the`, each value as text,
/// sorted.
fn under(rows: &[Fact], the: &str) -> Vec<String> {
    let mut found: Vec<String> = rows
        .iter()
        .filter(|row| row.the.to_string() == the)
        .map(|row| shown(&row.is))
        .collect();
    found.sort();
    found
}

/// What a compile changed outside the channels.
struct Mark {
    head: String,
    stored: String,
    writes: usize,
    session: usize,
    performed: BTreeMap<&'static str, usize>,
}

impl Bench {
    /// Like `submit`, saying what happened and failing nothing.
    async fn install(&mut self, label: &str, text: &str) -> bool {
        match self.submit(text).await {
            Ok(()) => true,
            Err(error) => {
                println!("CHANNEL {label} REFUSED: {} :: {error:#}", short(text));
                false
            }
        }
    }

    /// The queries `text`, selects, compile to, checked by what was
    /// submitted so far.
    fn queries(&self, text: &str) -> Result<Vec<Query>> {
        let checked = check(&mut self.analyzer.clone(), text);
        if let Some(refused) = checked.refusals().next() {
            bail!("refused: {}", refused.message);
        }
        Ok(checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .collect())
    }

    /// The stack's own layer, `session:`.
    fn own(&self) -> dialog_repository::Ephemeral {
        self.stack
            .layer(&session_layer())
            .and_then(|layer| layer.ephemeral().cloned())
            .expect("every stack holds its own layer")
    }

    /// The rules the stack set aside, as its own layer reports them.
    fn set_aside(&self) -> Vec<Fact> {
        let selector: Selector<Constrained> = Selector::new().the(
            "dialog.rule/set-aside"
                .parse::<dialog_corpus::Relation>()
                .expect("a relation"),
        );
        self.own().scan(&selector)
    }

    /// Where the branch stands: the head this handle holds, the head a
    /// handle opened afresh reads from storage, the archive blocks
    /// written so far and the rows of the stack's own layer.
    async fn mark(&self) -> Result<Mark> {
        let fresh = self
            .repo
            .branch("main")
            .open()
            .perform(&self.operator)
            .await?;
        Ok(Mark {
            head: self.head(),
            stored: format!("{:?}", fresh.revision()),
            writes: self.operator.inner.meter().writes(),
            session: self.own().len(),
            performed: self.operator.performed(),
        })
    }

    /// What changed since `before`, said in one line.
    async fn changed(&self, before: &Mark) -> Result<String> {
        let performed = self.operator.performed();
        self.branch.refresh(&self.operator).await?;
        let after = self.mark().await?;
        Ok(format!(
            "head_moved={} stored_head_moved={} archive_blocks_written={} session_layer_rows {}->{} effects performed: {}",
            before.head != after.head,
            before.stored != after.stored,
            after.writes - before.writes,
            before.session,
            after.session,
            effects(&before.performed, &performed)
        ))
    }

    /// Compile `forms` as one invocation: each sent into
    /// `channel:syntax`, one dispatch, and what landed on
    /// `channel:compiled`.
    async fn compile(
        &self,
        forms: &[Syntax],
    ) -> Result<(Result<InvocationReport, String>, Vec<Fact>)> {
        self.compile_with(forms, Changes::new()).await
    }

    /// `compile`, the dispatch also writing `changes`.
    async fn compile_with(
        &self,
        forms: &[Syntax],
        changes: Changes,
    ) -> Result<(Result<InvocationReport, String>, Vec<Fact>)> {
        let is = form_is()?;
        let channel = self.stack.channel(&syntax_channel())?;
        let mut arrivals = self
            .stack
            .arrivals_rows(&compiled_channel())
            .context("channel:compiled")?;
        for form in forms {
            channel.send(fact(&is, form)?);
        }
        let report = self
            .stack
            .assert(changes)
            .perform(&self.operator)
            .await
            .map_err(|error| format!("{error}"));
        if report.is_err() && channel.is_waiting() {
            println!(
                "CHANNEL note: the failed dispatch put the sent forms back on channel:syntax, for the next dispatch to take"
            );
        }
        Ok((report, arrivals.rows()))
    }
}

/// The copies out: one `induce` a derived relation, reading it in
/// `layer` and writing a tag that says which relation and which layer
/// into `channel:compiled`.
fn tag_rules() -> Vec<(String, String)> {
    let mut rules = Vec::new();
    for (name, relation) in [
        ("form", ":form/is"),
        ("members", ":spike/members*"),
        ("assert", ":spike/assert*"),
        ("retract", ":spike/retract*"),
        ("expansion", ":spike/expansion"),
    ] {
        for (layer, read) in [
            ("channel:syntax", " :in channel:syntax"),
            (":channel", " :in :channel"),
            (":memory", " :in :memory"),
            (":session", " :in :session"),
            ("_", " :in _"),
            ("none", ""),
        ] {
            rules.push((
                format!("{name} read in {layer}"),
                format!(
                    "(induce {{:when #{{(?f {relation} ?v{read})}} :assert #{{(?f :out/seen* \"{name} in {layer}\" :in channel:compiled)}}}})"
                ),
            ));
        }
        rules.push((
            format!("{name} read in ?l"),
            format!(
                "(induce {{:when #{{(?f {relation} ?v :in ?l)}} :assert #{{(?f :out/{name}-in* ?l :in channel:compiled)}}}})"
            ),
        ));
    }
    rules
}

const OUT_CLAIMS: &str = r#"
(claim (:out/seen* text) :spike.out/seen)
(claim (:out/form-in* entity) :spike.out/form-in)
(claim (:out/members-in* entity) :spike.out/members-in)
(claim (:out/assert-in* entity) :spike.out/assert-in)
(claim (:out/retract-in* entity) :spike.out/retract-in)
(claim (:out/expansion-in* entity) :spike.out/expansion-in)
(claim (:out/folded any) :spike.out/folded)
"#;

/// The copies a compile needs: the assert facts, the retract facts and
/// the collected record of each form in `channel:syntax`, written into
/// `channel:compiled`.
const COPY_ASSERT: &str = "(induce {:when #{(?f :spike/assert* ?v :in channel:syntax)} :assert #{(?f :out/assert* ?v :in channel:compiled)}})";
const COPY_RETRACT: &str = "(induce {:when #{(?f :spike/retract* ?v :in channel:syntax)} :assert #{(?f :out/retract* ?v :in channel:compiled)}})";
const COPY_RECORD: &str = "(induce {:when #{(?f :spike/expansion ?v)} :assert #{(?f :out/expansion ?v :in channel:compiled)}})";

/// A bench with the claims, the five deductions and `more` committed.
async fn installed(more: &[&str]) -> Result<Bench> {
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    bench.submit(OUT_CLAIMS).await?;
    for rule in DEDUCTIONS {
        bench.submit(rule).await?;
    }
    for rule in more {
        bench.submit(rule).await?;
    }
    Ok(bench)
}

/// Points 1 and 6: forms sent into `channel:syntax`, the rules
/// committed, and in which layer each relation answers during the tick.
async fn part_1_forms_in() -> Result<()> {
    let mut bench = installed(&[]).await?;
    for (label, rule) in tag_rules() {
        bench.install(&format!("1 tag rule ({label})"), &rule).await;
    }
    // A fold read in an induce's own premise, over the channel.
    bench
        .install(
            "1 induce folding in its premise",
            "(induce {:when #{(?f :spike/assert* (distinct ?a) :in channel:syntax)} :assert #{(?f :out/folded ?a :in channel:compiled)}})",
        )
        .await;
    for copy in [COPY_ASSERT, COPY_RETRACT, COPY_RECORD] {
        bench.install("1 copy", copy).await;
    }
    let before = bench.mark().await?;
    let started = Instant::now();
    let (report, rows) = bench.compile(&[tree(FORM)?]).await?;
    let took = started.elapsed();
    match &report {
        Ok(report) => println!(
            "CHANNEL 1 one form sent into channel:syntax: dispatch ok ticks={} loopback_commands={} ms={}",
            report.ticks(),
            report.commands().len(),
            ms(took)
        ),
        Err(error) => println!("CHANNEL 1 dispatch FAILED: {error}"),
    }
    println!("CHANNEL 1 rows landed on channel:compiled: {}", rows.len());
    println!(
        "CHANNEL 1 asserts out: {:?}",
        under(&rows, "spike.out/assert")
    );
    println!(
        "CHANNEL 1 retracts out: {:?}",
        under(&rows, "spike.out/retract")
    );
    for row in rows
        .iter()
        .filter(|row| row.the.to_string() == "spike.out/expansion")
    {
        if let Some(record) = dialog_notation::value::record(&row.is)? {
            for key in ["assert", "retract"] {
                let mut members = Vec::new();
                for member in
                    dialog_notation::value::list(record.get(key).context(key)?)?.context("a set")?
                {
                    members.push(Syntax::try_from(&member)?.to_string());
                }
                println!("CHANNEL 1 collected record out, :{key} = {members:?}");
            }
        }
    }
    println!(
        "CHANNEL 6 which relation an induce reads in which layer during the tick (tags landed): {:?}",
        under(&rows, "spike.out/seen")
    );
    for name in ["form", "members", "assert", "retract", "expansion"] {
        println!(
            "CHANNEL 6 layers `:in ?l` binds for {name}: {:?}",
            under(&rows, &format!("spike.out/{name}-in"))
        );
    }
    println!(
        "CHANNEL 6 an induce folding in its own premise over the channel landed: {} rows",
        under(&rows, "spike.out/folded").len()
    );
    println!("CHANNEL 4 [part 1] {}", bench.changed(&before).await?);
    println!("CHANNEL 1 rules set aside: {}", bench.set_aside().len());
    assert_eq!(under(&rows, "spike.out/assert"), ["(?i :item/tag* ?b)"]);
    assert_eq!(under(&rows, "spike.out/retract"), ["(?i :item/tag* ?a)"]);

    // The same through the loopback: the form invoked as a command.
    let mut bench = installed(&[
        "(induce {:when #{(?f :spike/assert* ?v :in :channel)} :assert #{(?f :out/assert* ?v :in channel:compiled)}})",
    ])
    .await?;
    bench
        .install(
            "1 loopback, read by `!`",
            "(induce {:when #{(?f :form/is! ?v)} :assert #{(?f :out/form ?v :in channel:compiled)}})",
        )
        .await;
    let mut arrivals = bench
        .stack
        .arrivals_rows(&compiled_channel())
        .context("channel:compiled")?;
    let report = bench
        .stack
        .invoke(fact(&form_is()?, &tree(FORM)?)?)
        .perform(&bench.operator)
        .await;
    match report {
        Ok(report) => {
            let rows = arrivals.rows();
            println!(
                "CHANNEL 1 loopback (`Stack::invoke` of the form): ticks={} the form came back out as a command: commands={} asserts out={:?} rows out={}",
                report.ticks(),
                report.commands().len(),
                under(&rows, "spike.out/assert"),
                rows.len()
            );
        }
        Err(error) => println!("CHANNEL 1 loopback FAILED: {error}"),
    }
    Ok(())
}

/// Point 2: how the host reads the results.
async fn part_2_results_out() -> Result<()> {
    let bench = installed(&[COPY_ASSERT, COPY_RETRACT, COPY_RECORD]).await?;
    let is = form_is()?;
    let form = tree(FORM)?;
    let selects = [
        "(select (?f :form/is ?v :in channel:syntax))",
        "(select (?f :spike/assert* ?v :in channel:syntax))",
        "(select (?f :spike/assert* ?v :in :memory))",
        "(select (?f :spike/assert* ?v :in :session))",
        "(select (?f :spike/assert* ?v))",
        "(select (?f :spike/expansion ?v :in channel:syntax))",
        "(select (?f :spike/expansion ?v))",
        "(select (?f :out/assert* ?v :in channel:compiled))",
    ];
    let mut queries = Vec::new();
    for select in selects {
        for query in bench.queries(select)? {
            queries.push((select, query));
        }
    }

    // (a) Arrivals: part 1.
    // (b) A read inside the body of `Stack::transact`.
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    bench
        .stack
        .channel(&syntax_channel())?
        .send(fact(&is, &form)?);
    let before = bench.mark().await?;
    let report = bench
        .stack
        .transact({
            let (env, queries, seen) = (bench.operator.clone(), queries.clone(), seen.clone());
            move |attempt| {
                let (env, queries, seen) = (env.clone(), queries.clone(), seen.clone());
                async move {
                    for (text, query) in &queries {
                        let mut layer = attempt.query();
                        for rule in query.laid.iter().chain(&query.rule) {
                            layer = layer.with(rule.clone());
                        }
                        let rows = layer
                            .select(query.select.clone())
                            .perform(&env)
                            .try_vec()
                            .await;
                        let said = match rows {
                            Ok(rows) => format!("rows={}", rows.len()),
                            Err(error) => format!("FAILED {error}"),
                        };
                        seen.lock().expect("a lock").push(format!("{text} {said}"));
                    }
                    Ok(())
                }
            }
        })
        .perform(&bench.operator)
        .await;
    println!(
        "CHANNEL 2b `Stack::transact` body, reading through `Attempt::query` (the form sent before): dispatch {}",
        match &report {
            Ok(report) => format!("ok ticks={}", report.ticks()),
            Err(error) => format!("FAILED {error}"),
        }
    );
    for line in seen.lock().expect("a lock").iter() {
        println!("CHANNEL 2b body read: {line}");
    }
    println!("CHANNEL 4 [2b] {}", bench.changed(&before).await?);

    // (c) A stack transaction committed and not published: the ticks'
    // writes read from the staged batch.
    staged_read(
        &bench,
        "the form asserted `.at(channel:syntax)`",
        bench
            .stack
            .transaction()
            .assert(fact(&is, &form)?.at(syntax_channel())),
        &queries,
    )
    .await?;
    staged_read(
        &bench,
        "the form dispatched `.at(channel:syntax)`",
        bench
            .stack
            .transaction()
            .dispatch(fact(&is, &form)?.at(syntax_channel())),
        &queries,
    )
    .await?;
    let looped = installed(&[
        "(induce {:when #{(?f :spike/assert* ?v :in :channel)} :assert #{(?f :out/assert* ?v :in channel:compiled)}})",
        "(induce {:when #{(?f :spike/retract* ?v :in :channel)} :assert #{(?f :out/retract* ?v :in channel:compiled)}})",
    ])
    .await?;
    staged_read(
        &looped,
        "the form dispatched into the loopback, rules reading `:in :channel`",
        looped.stack.transaction().dispatch(fact(&is, &form)?),
        &queries,
    )
    .await?;

    // (d) No dispatch: a query over the stack with the form laid over
    // it for that query alone.
    let before = bench.mark().await?;
    for (label, placed) in [
        ("laid `.at(channel:syntax)`", Some(syntax_channel())),
        ("laid `.at(session:)`", Some(session_layer())),
        ("laid naming no layer", None),
    ] {
        for (text, query) in &queries {
            let mut layer = bench.stack.query();
            for rule in query.laid.iter().chain(&query.rule) {
                layer = layer.with(rule.clone());
            }
            layer = match &placed {
                Some(at) => layer.with(fact(&is, &form)?.at(at.clone())),
                None => layer.with(fact(&is, &form)?),
            };
            let started = Instant::now();
            let rows = layer
                .select(query.select.clone())
                .perform(&bench.operator)
                .try_vec()
                .await;
            println!(
                "CHANNEL 2d no dispatch, `Stack::query().with(form)` {label}: {text} {} ms={}",
                match rows {
                    Ok(rows) => format!("rows={}", rows.len()),
                    Err(error) => format!("FAILED {error}"),
                },
                ms(started.elapsed())
            );
        }
    }
    println!("CHANNEL 4 [2d] {}", bench.changed(&before).await?);
    Ok(())
}

/// Commit `transaction` through the stack without publishing it, and
/// say what the staged batch holds of the ticks' writes.
async fn staged_read(
    bench: &Bench,
    label: &str,
    transaction: dialog_repository::StackTransaction<&Branch>,
    queries: &[(&str, Query)],
) -> Result<()> {
    let mut arrivals = bench
        .stack
        .arrivals_rows(&compiled_channel())
        .context("channel:compiled")?;
    let _ = arrivals.rows();
    let before = bench.mark().await?;
    let started = Instant::now();
    match transaction.commit().perform(&bench.operator).await {
        Ok(batch) => {
            let took = started.elapsed();
            println!(
                "CHANNEL 2c [{label}] `Stack::transaction` committed, NOT published: ms={} ticks with writes outside the primary={} transient facts induced={}",
                ms(took),
                batch.shares().len(),
                batch.induced().iter().count()
            );
            let mut out = Vec::new();
            for (tick, shares) in batch.shares().iter().enumerate() {
                for (layer, changes) in shares {
                    let rows = asserted(changes);
                    println!(
                        "CHANNEL 2c [{label}] tick {} wrote {} rows into {layer}",
                        tick + 1,
                        rows.len()
                    );
                    out.extend(rows);
                }
            }
            // What the rules wrote into a channel is held in the shares
            // of the induced changes, by channel.
            let mut induced = Vec::new();
            for (layer, changes) in batch.induced().clone().take_shares() {
                let rows = asserted(&changes);
                println!(
                    "CHANNEL 2c [{label}] `StackBatch::induced` holds {} rows bound for {layer}",
                    rows.len()
                );
                induced.extend(rows);
            }
            induced.extend(asserted(batch.induced()));
            println!(
                "CHANNEL 2c [{label}] read from `StackBatch::shares`: asserts={:?} retracts={:?}; from `StackBatch::induced`: asserts={:?} retracts={:?} ({} rows)",
                under(&out, "spike.out/assert"),
                under(&out, "spike.out/retract"),
                under(&induced, "spike.out/assert"),
                under(&induced, "spike.out/retract"),
                induced.len()
            );
            let mut answered = Vec::new();
            for (text, query) in queries {
                let mut layer = batch.query();
                for rule in query.laid.iter().chain(&query.rule) {
                    layer = layer.with(rule.clone());
                }
                let rows = layer
                    .select(query.select.clone())
                    .perform(&bench.operator)
                    .try_vec()
                    .await;
                match rows {
                    Ok(rows) if rows.is_empty() => {}
                    Ok(rows) => answered.push(format!("{text} rows={}", rows.len())),
                    Err(error) => answered.push(format!("{text} FAILED {error}")),
                }
            }
            println!(
                "CHANNEL 2c [{label}] `StackBatch::query`, the selects of {} that answer any row: {answered:?}",
                queries.len()
            );
            drop(batch);
        }
        Err(error) => println!("CHANNEL 2c [{label}] commit FAILED: {error}"),
    }
    println!(
        "CHANNEL 2c [{label}] after the batch is dropped: rows landed on channel:compiled={}",
        arrivals.rows().len()
    );
    println!("CHANNEL 4 [2c {label}] {}", bench.changed(&before).await?);
    Ok(())
}

const LOOP_CLAIMS: &str = r#"
(claim (:spike/each* any) :spike.form/each)
(claim (:spike/each-when any) :spike.form/each-when)
(claim (:out/expansion-of entity) :spike.out/expansion-of)
(claim (:out/expanded* any) :spike.out/expanded)
"#;

const EACH_FACTS: &str = r#"(deduce (?f :spike/each* ?facts)
  (?f :form/is {:type :application
                :operator {:type :reference :name app/assert-each}
                :operand {:type :parameters :items []
                          :terms {:facts {:type :map :entries ?facts} ... _}}}))"#;
const EACH_WALK: &str = "(deduce (?f :spike/each* ?rest) (?f :spike/each* [_ ... ?rest]))";
const EACH_WHEN: &str = r#"(deduce (?f :spike/each-when ?when)
  (?f :form/is {:type :application
                :operator {:type :reference :name app/assert-each}
                :operand {:type :parameters :items []
                          :terms {:when ?when ... _}}}))"#;

/// "This form expands to that one, which is to be compiled still": for
/// each fact of an `app/assert-each`, an `app/do` that asserts it,
/// written into `channel:syntax` as a form of its own, and the link
/// from the new form to the one it came of written out.
const EACH_EXPAND: &str = r#"(induce {:when #{(?f :spike/each* [[?k ?fact] ... _] :in channel:syntax)
                 (?f :spike/each-when ?when :in channel:syntax)
                 ({:of ?f :fact ?fact} entity/from ?g)}
         :assert #{(?g :form/is {:type :application
                                 :operator {:type :reference :name app/do}
                                 :operand {:type :parameters
                                           :items []
                                           :terms {:effect {:type :map
                                                            :entries [[?k {:type :application
                                                                           :operator {:type :reference :name /assert}
                                                                           :operand {:type :parameters :items [?fact] :terms {}}}]]}
                                                   :when ?when}}}
                        :in channel:syntax)
                   (?g :out/expansion-of ?f :in channel:compiled)}})"#;

const COPY_FORM: &str = "(induce {:when #{(?f :form/is ?v :in channel:syntax)} :assert #{(?f :out/form ?v :in channel:compiled)}})";

/// One layer of `app/wrap` taken off a tick.
const WRAP: &str = r#"(induce {:when #{(?f :form/is {:type :application
                               :operator {:type :reference :name app/wrap}
                               :operand {:type :parameters :items [?inner] :terms {}}}
                     :in channel:syntax)}
         :assert #{(?f :form/is ?inner :in channel:syntax)}})"#;

/// A form that expands to itself.
const AGAIN: &str = r#"(induce {:when #{(?f :form/is ?v :in channel:syntax)
                 (?f :form/is {:type :application
                               :operator {:type :reference :name app/again}
                               :operand ?o}
                     :in channel:syntax)}
         :assert #{(?f :form/is ?v :in channel:syntax)}})"#;

/// A form that expands to itself wrapped once more.
const GROW: &str = r#"(induce {:when #{(?f :form/is ?v :in channel:syntax)
                 (?f :form/is {:type :application
                               :operator {:type :reference :name app/grow}
                               :operand ?o}
                     :in channel:syntax)}
         :assert #{(?f :form/is {:type :application
                                 :operator {:type :reference :name app/grow}
                                 :operand {:type :parameters :items [?v] :terms {}}}
                        :in channel:syntax)}})"#;

const EACH: &str = r#"(app/assert-each {:facts #{(?i :item/tag* ?b) (?i :item/seen true)}
                  :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

fn said(report: &Result<InvocationReport, String>) -> String {
    match report {
        Ok(report) => format!("dispatch ok ticks={}", report.ticks()),
        Err(error) => format!("dispatch FAILED: {error}"),
    }
}

fn print_set_aside(label: &str, bench: &Bench) {
    let aside = bench.set_aside();
    println!("CHANNEL {label} rules set aside: {}", aside.len());
    for row in aside {
        println!(
            "CHANNEL {label} set aside: {} {}",
            row.of,
            short(&format!("{:?}", row.is))
        );
    }
}

/// Point 3: an expansion that is to be compiled still.
async fn part_3_the_loop() -> Result<()> {
    // `app/assert-each`, each fact to an `app/do` of its own.
    let mut bench = installed(&[COPY_ASSERT, COPY_RETRACT, COPY_RECORD, COPY_FORM]).await?;
    bench.submit(LOOP_CLAIMS).await?;
    let mut ready = true;
    for (label, rule) in [
        ("each facts", EACH_FACTS),
        ("each walk", EACH_WALK),
        ("each when", EACH_WHEN),
        ("each expand", EACH_EXPAND),
    ] {
        ready &= bench.install(&format!("3 rule {label}"), rule).await;
    }
    println!("CHANNEL 3 app/assert-each rules installed: {ready}");
    let before = bench.mark().await?;
    let started = Instant::now();
    let (report, rows) = bench.compile(&[tree(EACH)?]).await?;
    println!(
        "CHANNEL 3 (app/assert-each …) sent: {} ms={} rows out={}",
        said(&report),
        ms(started.elapsed()),
        rows.len()
    );
    for row in rows
        .iter()
        .filter(|row| row.the.to_string() == "spike.out/form")
    {
        println!(
            "CHANNEL 3 a form the dispatch saw in channel:syntax: {} = {}",
            row.of,
            shown(&row.is)
        );
    }
    for row in rows
        .iter()
        .filter(|row| row.the.to_string() == "spike.out/expansion-of")
    {
        println!(
            "CHANNEL 3 expansion link: {} came of {}",
            row.of,
            shown(&row.is)
        );
    }
    for row in rows.iter().filter(|row| {
        ["spike.out/assert", "spike.out/retract"].contains(&row.the.to_string().as_str())
    }) {
        println!(
            "CHANNEL 3 derived of the expanded form: {} {} {}",
            row.of,
            row.the,
            shown(&row.is)
        );
    }
    println!(
        "CHANNEL 3 asserts out, of the forms the expansion made: {:?}",
        under(&rows, "spike.out/assert")
    );
    println!(
        "CHANNEL 4 [3 assert-each] {}",
        bench.changed(&before).await?
    );
    print_set_aside("3 assert-each", &bench);

    // A chain of expansions, one a tick.
    for depth in [1usize, 5, 13, 14, 15, 16, 20] {
        let mut bench = installed(&[COPY_ASSERT, COPY_RETRACT]).await?;
        if !bench.install("3 rule wrap", WRAP).await {
            break;
        }
        let text = format!("{}{FORM}{}", "(app/wrap ".repeat(depth), ")".repeat(depth));
        let started = Instant::now();
        let (report, rows) = bench.compile(&[tree(&text)?]).await?;
        println!(
            "CHANNEL 3 app/wrap nested {depth} deep (one expansion a tick): {} ms={} asserts out={:?}",
            said(&report),
            ms(started.elapsed()),
            under(&rows, "spike.out/assert")
        );
        print_set_aside(&format!("3 wrap depth {depth}"), &bench);
        if depth == 20 {
            let (report, rows) = bench
                .compile(&[tree(&format!("(app/wrap {FORM})"))?])
                .await?;
            println!(
                "CHANNEL 3 after that, on the same stack, app/wrap nested 1 deep: {} asserts out={:?}",
                said(&report),
                under(&rows, "spike.out/assert")
            );
            let (report, rows) = bench.compile(&[tree(FORM)?]).await?;
            println!(
                "CHANNEL 3 after that, on the same stack, a plain app/do: {} asserts out={:?}",
                said(&report),
                under(&rows, "spike.out/assert")
            );
        }
    }

    // A form that expands to itself, and one that grows, each sent
    // beside a plain app/do.
    for (name, rule, form) in [
        ("app/again (expands to itself)", AGAIN, "(app/again 1)"),
        (
            "app/grow (expands to itself wrapped once more)",
            GROW,
            "(app/grow 1)",
        ),
    ] {
        let mut bench = installed(&[COPY_ASSERT, COPY_RETRACT]).await?;
        if !bench.install(&format!("3 rule {name}"), rule).await {
            continue;
        }
        let before = bench.mark().await?;
        let started = Instant::now();
        let (report, rows) = bench.compile(&[tree(form)?, tree(FORM)?]).await?;
        println!(
            "CHANNEL 3 {name}, rule committed before, sent beside a plain app/do: {} ms={} asserts out of the app/do={:?}",
            said(&report),
            ms(started.elapsed()),
            under(&rows, "spike.out/assert")
        );
        print_set_aside(&format!("3 {name}"), &bench);
        println!("CHANNEL 4 [3 {name}] {}", bench.changed(&before).await?);
        let (report, rows) = bench.compile(&[tree(form)?, tree(FORM)?]).await?;
        println!(
            "CHANNEL 3 {name}, the same again on the same stack: {} asserts out of the app/do={:?}",
            said(&report),
            under(&rows, "spike.out/assert")
        );
        print_set_aside(&format!("3 {name}, second time"), &bench);
    }
    Ok(())
}

/// The rules `texts` write, each placed in the stack's own layer,
/// `session:`, as one batch of changes; nothing is committed for them.
fn session_rules(bench: &mut Bench, texts: &[&str]) -> Result<Changes> {
    let mut changes = Changes::new();
    for text in texts {
        let checked = bench.checked(text)?;
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => (**rule).clone().at(session_layer()).assert(&mut changes),
                Step::Induce(rule) => (**rule).clone().at(session_layer()).assert(&mut changes),
                other => println!("CHANNEL 5 a step that is no rule, left out: {other:?}"),
            }
        }
    }
    Ok(changes)
}

/// Point 5: rules that are not committed.
async fn part_5_rules_of_the_same_text() -> Result<()> {
    let rules: Vec<&str> = DEDUCTIONS
        .into_iter()
        .chain([COPY_ASSERT, COPY_RETRACT, COPY_RECORD])
        .collect();

    // (a) Rules written into the stack's own layer by one dispatch,
    // the forms compiled by the next.
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    bench.submit(OUT_CLAIMS).await?;
    let before = bench.mark().await?;
    let changes = session_rules(&mut bench, &rules)?;
    let held = bench
        .stack
        .assert(changes)
        .perform(&bench.operator)
        .await
        .map_err(|error| format!("{error}"));
    println!(
        "CHANNEL 5a the eight rules written `.at(session:)` by a dispatch: {}; {}",
        said(&held),
        bench.changed(&before).await?
    );
    let before = bench.mark().await?;
    let (report, rows) = bench.compile(&[tree(FORM)?]).await?;
    println!(
        "CHANNEL 5a a form compiled by rules held in session: alone: {} asserts out={:?} retracts out={:?} records out={}; {}",
        said(&report),
        under(&rows, "spike.out/assert"),
        under(&rows, "spike.out/retract"),
        under(&rows, "spike.out/expansion").len(),
        bench.changed(&before).await?
    );
    let other = bench.branch.stack().perform(&bench.operator).await?;
    let mut arrivals = other
        .arrivals_rows(&compiled_channel())
        .context("channel:compiled")?;
    other
        .channel(&syntax_channel())?
        .send(fact(&form_is()?, &tree(FORM)?)?);
    let report = other.assert(Changes::new()).perform(&bench.operator).await;
    println!(
        "CHANNEL 5a a second stack on the same branch, the same form: {} rows out={}",
        match report {
            Ok(report) => format!("dispatch ok ticks={}", report.ticks()),
            Err(error) => format!("dispatch FAILED: {error}"),
        },
        arrivals.rows().len()
    );

    // (b) Rules and forms in the one dispatch.
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    bench.submit(OUT_CLAIMS).await?;
    let before = bench.mark().await?;
    let changes = session_rules(&mut bench, &rules)?;
    let started = Instant::now();
    let (report, rows) = bench.compile_with(&[tree(FORM)?], changes.clone()).await?;
    println!(
        "CHANNEL 5b the rules written `.at(session:)` and the form sent in ONE dispatch: {} ms={} asserts out={:?} retracts out={:?} records out={}; {}",
        said(&report),
        ms(started.elapsed()),
        under(&rows, "spike.out/assert"),
        under(&rows, "spike.out/retract"),
        under(&rows, "spike.out/expansion").len(),
        bench.changed(&before).await?
    );
    // Taking them out again.
    let before = bench.mark().await?;
    let mut retraction = Changes::new();
    changes.retract(&mut retraction);
    let gone = bench
        .stack
        .assert(retraction)
        .perform(&bench.operator)
        .await
        .map_err(|error| format!("{error}"));
    let (report, rows) = bench.compile(&[tree(FORM)?]).await?;
    println!(
        "CHANNEL 5b the rules retracted from session: by a dispatch: {}; the form compiled after: {} rows out={}; {}",
        said(&gone),
        said(&report),
        rows.len(),
        bench.changed(&before).await?
    );

    // (c) A rule that expands a form to itself, written by the dispatch
    // that sends the form.
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    bench.submit(OUT_CLAIMS).await?;
    let mut looping = rules.clone();
    looping.push(AGAIN);
    let changes = session_rules(&mut bench, &looping)?;
    let before = bench.mark().await?;
    let started = Instant::now();
    let (report, rows) = bench
        .compile_with(&[tree("(app/again 1)")?, tree(FORM)?], changes)
        .await?;
    println!(
        "CHANNEL 5c a rule that expands a form to itself, written by the dispatch that sends the form: {} ms={} rows out={}; {}",
        said(&report),
        ms(started.elapsed()),
        rows.len(),
        bench.changed(&before).await?
    );
    print_set_aside("5c", &bench);

    // (d) No dispatch: the deductions and the form laid over one query.
    let mut bench = Bench::open().await?;
    bench.submit(CLAIMS).await?;
    let before = bench.mark().await?;
    let mut laid = Vec::new();
    for text in DEDUCTIONS {
        let checked = bench.checked(text)?;
        for step in checked.steps() {
            if let Step::Deduce(rule) = step {
                laid.push((**rule).clone());
            }
        }
    }
    for text in [
        "(select (?f :spike/assert* ?v :in :session))",
        "(select (?f :spike/retract* ?v :in :session))",
        "(select (?f :spike/expansion ?v))",
    ] {
        for query in bench.queries(text)? {
            let mut rules = laid.clone();
            rules.extend(query.laid.iter().cloned());
            rules.extend(query.rule.clone());
            let mut layer = bench.stack.query();
            for rule in &rules {
                layer = layer.with(rule.clone());
            }
            layer = layer.with(fact(&form_is()?, &tree(FORM)?)?);
            let rows = layer
                .select(query.select.clone())
                .perform(&bench.operator)
                .try_vec()
                .await;
            println!(
                "CHANNEL 5d no dispatch, the five deductions and the form laid over one query (`QueryLayer::with`), nothing installed: {text} {}",
                match rows {
                    Ok(rows) => format!("rows={}", rows.len()),
                    Err(error) => format!("FAILED {error}"),
                }
            );
        }
    }
    println!("CHANNEL 5d {}", bench.changed(&before).await?);
    Ok(())
}

/// The `at`th `app/do` of run `run`, as the first spike's part C
/// writes it.
fn nth(run: usize, at: usize) -> String {
    format!(
        "(app/do {{:effect #{{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}}
         :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) (?i :item/batch {})}}}})",
        run * 1_000_000 + at
    )
}

fn sizes(variable: &str, default: &[usize]) -> Vec<usize> {
    match std::env::var(variable) {
        Ok(given) => given
            .split(',')
            .filter_map(|size| size.trim().parse().ok())
            .collect(),
        Err(_) => default.to_vec(),
    }
}

/// The most the timed runs of one way at one size may take.
const BUDGET: Duration = Duration::from_secs(240);

/// The facts of `forms`, and the time to make them.
fn encoded(forms: &[Syntax]) -> Result<(Vec<ConceptStatement>, Duration)> {
    let is = form_is()?;
    let started = Instant::now();
    let facts = forms
        .iter()
        .map(|form| fact(&is, form))
        .collect::<Result<Vec<_>>>()?;
    Ok((facts, started.elapsed()))
}

fn count_under(rows: &[Fact], the: &str) -> usize {
    rows.iter().filter(|row| row.the.to_string() == the).count()
}

/// Point 7 for `count` forms.
async fn cost(count: usize) -> Result<()> {
    let runs = if count <= 100 { 5 } else { 3 };
    let written: Vec<Vec<Syntax>> = (0..=runs)
        .map(|run| (0..count).map(|at| tree(&nth(run, at))).collect())
        .collect::<Result<_>>()?;

    // (i) One invocation: the forms sent into channel:syntax, one
    // dispatch, the rows read from channel:compiled.
    for (way, copies, relations) in [
        (
            "invocation, assert and retract rows out",
            vec![COPY_ASSERT, COPY_RETRACT],
            vec!["spike.out/assert", "spike.out/retract"],
        ),
        (
            "invocation, one collected record a form out",
            vec![COPY_RECORD],
            vec!["spike.out/expansion"],
        ),
    ] {
        let bench = installed(&copies).await?;
        let channel = bench.stack.channel(&syntax_channel())?;
        let mut arrivals = bench
            .stack
            .arrivals_rows(&compiled_channel())
            .context("channel:compiled")?;
        let (mut encode, mut send, mut dispatch, mut take, mut decode, mut total) = (
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );
        let mut ticks = 0;
        let phase = Instant::now();
        // The last set of forms is the warm-up.
        for (run, forms) in [&written[runs]]
            .into_iter()
            .chain(&written[..runs])
            .enumerate()
        {
            if run > 1 && phase.elapsed() > BUDGET {
                println!(
                    "CHANNEL 7 N={count} [{way}] CAPPED: passed {}s after {} timed runs",
                    BUDGET.as_secs(),
                    run - 1
                );
                break;
            }
            let (facts, encoding) = encoded(forms)?;
            let started = Instant::now();
            for fact in facts {
                channel.send(fact);
            }
            let sending = started.elapsed();
            let started = Instant::now();
            let report = bench
                .stack
                .assert(Changes::new())
                .perform(&bench.operator)
                .await
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            let dispatching = started.elapsed();
            let started = Instant::now();
            let rows = arrivals.rows();
            let taking = started.elapsed();
            let started = Instant::now();
            for row in &rows {
                dialog_notation::value::record(&row.is).ok();
                Syntax::try_from(&row.is).ok();
            }
            let decoding = started.elapsed();
            for relation in &relations {
                assert_eq!(count_under(&rows, relation), count, "{relation}");
            }
            ticks = report.ticks();
            if run == 0 {
                println!(
                    "CHANNEL 7 N={count} [{way}] warm-up run (not counted) ms={}",
                    ms(encoding + sending + dispatching + taking)
                );
                continue;
            }
            encode.push(encoding);
            send.push(sending);
            dispatch.push(dispatching);
            take.push(taking);
            decode.push(decoding);
            total.push(encoding + sending + dispatching + taking);
        }
        println!(
            "CHANNEL 7 N={count} [{way}] value+entity+resolve of each form: {}",
            spread(&mut encode)
        );
        println!(
            "CHANNEL 7 N={count} [{way}] Channel::send of each: {}",
            spread(&mut send)
        );
        println!(
            "CHANNEL 7 N={count} [{way}] the dispatch (ticks={ticks}): {}",
            spread(&mut dispatch)
        );
        println!(
            "CHANNEL 7 N={count} [{way}] Arrivals::rows: {}",
            spread(&mut take)
        );
        println!(
            "CHANNEL 7 N={count} [{way}] rows made into syntax (not in the total): {}",
            spread(&mut decode)
        );
        let said = spread(&mut total);
        println!("CHANNEL 7 N={count} [{way}] TOTAL encode+send+dispatch+read: {said}");
        if !total.is_empty() {
            println!(
                "CHANNEL 7 N={count} [{way}] per form, from the median: us={:.1}",
                total[total.len() / 2].as_secs_f64() * 1e6 / count as f64
            );
        }
    }

    // (ii) A stack transaction committed and never published, the rows
    // read from what it induced.
    {
        let way = "stack transaction committed, not published, rows read from StackBatch::induced";
        let bench = installed(&[COPY_ASSERT, COPY_RETRACT]).await?;
        let mut total = Vec::new();
        let phase = Instant::now();
        for (run, forms) in [&written[runs]]
            .into_iter()
            .chain(&written[..runs])
            .enumerate()
        {
            if run > 1 && phase.elapsed() > BUDGET {
                println!(
                    "CHANNEL 7 N={count} [{way}] CAPPED after {} timed runs",
                    run - 1
                );
                break;
            }
            let started = Instant::now();
            let (facts, _) = encoded(forms)?;
            let mut transaction = bench.stack.transaction();
            for fact in facts {
                transaction = transaction.assert(fact.at(syntax_channel()));
            }
            let batch = transaction
                .commit()
                .perform(&bench.operator)
                .await
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            let mut rows = Vec::new();
            for (_, changes) in batch.induced().clone().take_shares() {
                rows.extend(asserted(&changes));
            }
            drop(batch);
            let took = started.elapsed();
            assert_eq!(count_under(&rows, "spike.out/assert"), count);
            assert_eq!(count_under(&rows, "spike.out/retract"), count);
            if run > 0 {
                total.push(took);
            }
        }
        let said = spread(&mut total);
        println!("CHANNEL 7 N={count} [{way}] TOTAL encode+commit+read: {said}");
        if !total.is_empty() {
            println!(
                "CHANNEL 7 N={count} [{way}] per form, from the median: us={:.1}",
                total[total.len() / 2].as_secs_f64() * 1e6 / count as f64
            );
        }
    }

    // (iii) No dispatch: the forms laid over one query of the stack,
    // the assert and the retract facts selected `:in :session`.
    {
        let way =
            "no dispatch, forms laid over a query (QueryLayer::with), asserts+retracts selected";
        let bench = installed(&[]).await?;
        let mut queries = bench.queries("(select (?f :spike/assert* ?v :in :session))")?;
        queries.extend(bench.queries("(select (?f :spike/retract* ?v :in :session))")?);
        let mut total = Vec::new();
        let phase = Instant::now();
        for (run, forms) in [&written[runs]]
            .into_iter()
            .chain(&written[..runs])
            .enumerate()
        {
            if run > 1 && phase.elapsed() > BUDGET {
                println!(
                    "CHANNEL 7 N={count} [{way}] CAPPED after {} timed runs",
                    run - 1
                );
                break;
            }
            let started = Instant::now();
            let (facts, _) = encoded(forms)?;
            let mut layer = bench.stack.query();
            for fact in facts {
                layer = layer.with(fact);
            }
            for query in &queries {
                let rows = layer
                    .select(query.select.clone())
                    .perform(&bench.operator)
                    .try_vec()
                    .await?;
                assert_eq!(rows.len(), count);
            }
            if run > 0 {
                total.push(started.elapsed());
            }
        }
        let said = spread(&mut total);
        println!("CHANNEL 7 N={count} [{way}] TOTAL encode+two queries: {said}");
        if !total.is_empty() {
            println!(
                "CHANNEL 7 N={count} [{way}] per form, from the median: us={:.1}",
                total[total.len() / 2].as_secs_f64() * 1e6 / count as f64
            );
        }
    }
    Ok(())
}

/// Point 4: what three compiles in a row leave behind, and what the
/// stack's own layer holds after them.
async fn part_4_nothing_stored() -> Result<()> {
    let bench = installed(&[COPY_ASSERT, COPY_RETRACT, COPY_RECORD]).await?;
    let held = |bench: &Bench| -> Vec<String> {
        let mut rows = Vec::new();
        for the in [
            "dialog.layer/revision",
            "dialog.layer/type",
            "dialog.rule/set-aside",
            "dialog.branch/revision",
        ] {
            let selector: Selector<Constrained> =
                Selector::new().the(the.parse::<dialog_corpus::Relation>().expect("a relation"));
            for row in bench.own().scan(&selector) {
                rows.push(format!(
                    "({} {} {})",
                    row.of,
                    row.the,
                    short(&shown(&row.is))
                ));
            }
        }
        rows.sort();
        rows
    };
    let first = held(&bench);
    for run in 0..3 {
        let before = bench.mark().await?;
        let (report, rows) = bench.compile(&[tree(&nth(run, 0))?]).await?;
        println!(
            "CHANNEL 4 compile {} of 3 on one stack: {} rows out={}; {}",
            run + 1,
            said(&report),
            rows.len(),
            bench.changed(&before).await?
        );
    }
    let last = held(&bench);
    for row in last.iter().filter(|row| !first.contains(row)) {
        println!(
            "CHANNEL 4 a row of the stack's own layer, session:, that the compiles left: {row}"
        );
    }
    for row in first.iter().filter(|row| !last.contains(row)) {
        println!("CHANNEL 4 a row of session: the compiles replaced: {row}");
    }
    // The same by a stack transaction that is committed and dropped.
    let before = bench.mark().await?;
    let batch = bench
        .stack
        .transaction()
        .assert(fact(&form_is()?, &tree(FORM)?)?.at(syntax_channel()))
        .commit()
        .perform(&bench.operator)
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let rows: usize = batch
        .induced()
        .clone()
        .take_shares()
        .iter()
        .map(|(_, changes)| asserted(changes).len())
        .sum();
    drop(batch);
    println!(
        "CHANNEL 4 a stack transaction committed and dropped, never published: rows read={rows}; {}",
        bench.changed(&before).await?
    );
    // And by a query with the form laid over it.
    let before = bench.mark().await?;
    let mut answered = 0;
    for query in bench.queries("(select (?f :spike/assert* ?v :in :session))")? {
        answered += bench
            .stack
            .query()
            .with(fact(&form_is()?, &tree(FORM)?)?)
            .select(query.select.clone())
            .perform(&bench.operator)
            .try_vec()
            .await?
            .len();
    }
    println!(
        "CHANNEL 4 a query with the form laid over it, no dispatch: rows read={answered}; {}",
        bench.changed(&before).await?
    );

    // Point 6, the fold's layer: with a form committed to the primary
    // too, does the record collected for a form in the channel take in
    // what the primary holds?
    let stored = tree(&nth(7, 7))?;
    bench
        .stack
        .transaction()
        .assert(fact(&form_is()?, &stored)?)
        .commit()
        .publish()
        .perform(&bench.operator)
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    bench.branch.refresh(&bench.operator).await?;
    let sent = tree(FORM)?;
    let (report, rows) = bench.compile(std::slice::from_ref(&sent)).await?;
    let of = |entity: &Entity, the: &str| {
        rows.iter()
            .filter(|row| row.of == *entity && row.the.to_string() == the)
            .count()
    };
    println!(
        "CHANNEL 6 one form committed to the primary, another sent into the channel: {}; rows out for the form SENT: assert={} retract={} record={}; rows out for the form STORED, which was not sent: assert={} retract={} record={}",
        said(&report),
        of(&sent.entity()?, "spike.out/assert"),
        of(&sent.entity()?, "spike.out/retract"),
        of(&sent.entity()?, "spike.out/expansion"),
        of(&stored.entity()?, "spike.out/assert"),
        of(&stored.entity()?, "spike.out/retract"),
        of(&stored.entity()?, "spike.out/expansion"),
    );
    Ok(())
}

/// Point 7: the cost of one invocation that compiles N forms.
async fn part_7_cost() -> Result<()> {
    for count in sizes("SPIKE_NS", &[1, 10, 100, 1000]) {
        cost(count).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn spike() -> Result<()> {
    let parts = std::env::var("SPIKE_PARTS").unwrap_or_else(|_| "123457".into());
    println!(
        "CHANNEL profile: debug_assertions={} parts={parts}",
        cfg!(debug_assertions)
    );
    if parts.contains('1') {
        part_1_forms_in().await?;
    }
    if parts.contains('2') {
        part_2_results_out().await?;
    }
    if parts.contains('3') {
        part_3_the_loop().await?;
    }
    if parts.contains('4') {
        part_4_nothing_stored().await?;
    }
    if parts.contains('5') {
        part_5_rules_of_the_same_text().await?;
    }
    if parts.contains('7') {
        part_7_cost().await?;
    }
    Ok(())
}
