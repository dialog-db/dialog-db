//! What a definition deduces over premises that read the primary and
//! premises that read every layer, `:in _`: a value once, whichever layers
//! hold the facts it is deduced from, however many of them do and however
//! many definitions it is read through, and in no layer. Joining members
//! that answer one binding several times builds rows in proportion to their
//! number (#1390).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::rows_built;
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica<E = Peer<VolatileSpace, Session>> {
    operator: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A volatile replica holding `text` ([`over`](Replica::over)).
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Replica::over(operator, branch, text).await
    }
}

impl<E: Writer> Replica<E> {
    /// `branch` with the layers `memory:a` and `memory:b`, holding `text`.
    async fn over(operator: E, branch: Branch, text: &str) -> Result<Self> {
        let declared = |name: &str| -> Result<LayerDeclaration> {
            Ok(LayerDeclaration::new(name.parse()?, LayerType::Branch))
        };
        let (a, b) = (declared("memory:a")?, declared("memory:b")?);
        branch
            .transact(|transaction| {
                let staged = transaction.assert(a.clone()).assert(b.clone());
                async move { Ok::<_, CommitError>(staged) }
            })
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        self.analyzer.applied(&checked);
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// `select`, kept current.
    fn keep(&self, select: &str) -> Result<Standing> {
        let query = check(&self.analyzer, select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }
}

const CLAIMS: &str = "(concept :n/u :the app.n/u :as natural)
(concept :n/w :the app.n/w :as natural)
(concept :n/one :the app.n/one :as natural)
(concept :n/key :the app.n.key :as {text natural})
(concept :h/i :the demo.h/i :as natural)
(concept :h/j :the demo.h/j :as natural)
(concept :h/k :the demo.h/k :as natural)
(concept :h/one :the demo.h/one :as natural)
(concept :h/key :the demo.h.key :as {text natural})";

const CHAIN: &str = "(rule (deduce (?t :h/j* ?x)) (?t :h/i* ?x))
(rule (deduce (?t :h/k* ?x)) (?t :h/j* ?x :in _))";

/// Each way a read finds what a definition deduces.
const READS: [&str; 4] = ["", " :in :memory", " :in _", " :in ?l"];

/// Over `rules` and `writes`, each of `relations` answers `7` once to every
/// read that finds what is deduced.
async fn answers_once(rules: &str, writes: &[&str], relations: &[&str]) -> Result<()> {
    let mut replica = Replica::open(&format!("{CLAIMS}\n{rules}")).await?;
    for write in writes {
        replica.write(write).await?;
    }
    for relation in relations {
        for within in READS {
            let select = format!("(select (?t :{relation} ?x{within}))");
            assert_eq!(
                replica.rows(&select).await?,
                [format!("(n:1 :{relation} 7)")],
                "{select} over\n{rules}\n{writes:?}"
            );
        }
    }
    Ok(())
}

/// The document of #1298: a value two rules deduce, each from a fact of a
/// layer of its own.
#[dialog_common::test]
async fn it_answers_a_value_two_rules_deduce_once() -> Result<()> {
    let rules = format!(
        "(rule (deduce (?t :h/i* ?x)) (?t :n/u* ?x :in _))
(rule (deduce (?t :h/i* ?x)) (?t :n/w* ?x :in _))
{CHAIN}"
    );
    let (u, w) = (
        "(assert (n:1 :n/u* 7 :in memory:a))",
        "(assert (n:1 :n/w* 7 :in memory:b))",
    );
    for writes in [[u, w], [w, u]] {
        answers_once(&rules, &writes, &["h/i*", "h/j*", "h/k*"]).await?;
    }
    Ok(())
}

/// One fact two layers hold, in either order, the primary one of them or
/// not: read as many values, as one, and as an entry.
#[dialog_common::test]
async fn it_answers_a_fact_several_layers_hold_once() -> Result<()> {
    for (member, fact) in [
        (":n/u* ?x", ":n/u* 7"),
        (":n/one ?x", ":n/one 7"),
        (":n/key {\"m\" ?x}", ":n/key {\"m\" 7}"),
    ] {
        let rules = format!("(rule (deduce (?t :h/i* ?x)) (?t {member} :in _))\n{CHAIN}");
        let write = |layer: &str| format!("(assert (n:1 {fact} {layer}))");
        let (primary, a, b) = (write(""), write(":in memory:a"), write(":in memory:b"));
        for writes in [[&a, &b], [&b, &a], [&primary, &b], [&b, &primary]] {
            let writes = writes.map(String::as_str);
            answers_once(&rules, &writes, &["h/i*", "h/j*", "h/k*"]).await?;
        }
    }
    Ok(())
}

/// Read through a head of one value and through an entry, by a premise that
/// elects one value across every layer, which the primitive form alone writes:
/// the value kept is the one elected.
#[dialog_common::test]
async fn it_answers_the_value_elected_across_every_layer() -> Result<()> {
    for head in [":h/one ?x", ":h/key {\"m\" ?x}"] {
        let rules = format!(
            "(rule (deduce (?t {head})) (_ claim-one {{:the :app.n/one :of ?t :is (natural ?x)}}))
(rule (deduce (?t :h/j* ?x)) (?t {head}))"
        );
        let writes = [
            "(assert (n:1 :n/one 3 :in memory:a))",
            "(assert (n:1 :n/one 7 :in memory:b))",
            "(assert (n:1 :n/one 7 :in memory:a))",
        ];
        answers_once(&rules, &writes, &["h/j*"]).await?;
    }
    Ok(())
}

/// A fold over such a definition counts a value once, however many layers
/// it lies in.
#[dialog_common::test]
async fn it_folds_a_value_two_layers_hold_once() -> Result<()> {
    let mut replica = Replica::open(&format!(
        "{CLAIMS}
(concept :h/n :the demo.h/n :as natural)
(rule (deduce (?t :h/i* ?x)) (?t :n/u* ?x :in _))
(rule (deduce (?t :h/n (count ?x))) (?t :h/i* _) (?t :h/i* ?x))
(concept :h/top :the demo.h/top :as {{:x any}})
(rule (deduce (?t :h/top {{:x (max ?x)}})) (?t :h/i* ?x :in _))"
    ))
    .await?;
    for write in [
        "(assert (n:1 :n/u* 7 :in memory:a))",
        "(assert (n:1 :n/u* 7 :in memory:b))",
        "(assert (n:1 :n/u* 5 :in memory:b))",
    ] {
        replica.write(write).await?;
    }
    for (relation, value) in [("h/n", "2"), ("h/top", "{:x 7}")] {
        for within in READS {
            let select = format!("(select (?t :{relation} ?x{within}))");
            let rows = replica.rows(&select).await?;
            assert_eq!(rows, [format!("(n:1 :{relation} {value})")], "{select}");
        }
    }
    Ok(())
}

/// A small deterministic generator (xorshift64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// The values each deduced relation holds.
type Deduced = BTreeSet<(&'static str, usize)>;

/// A stored fact: its relation, its value and the layer it is in.
type Stored = (&'static str, usize, usize);

const LAYERS: [&str; 3] = [":memory", "memory:a", "memory:b"];

/// A member of a rule: the relation it reads, and whether in every layer or
/// in the primary.
#[derive(Clone, Copy)]
struct Member {
    relation: &'static str,
    every: bool,
}

impl Member {
    fn text(&self, value: &str) -> String {
        let within = if self.every { " :in _" } else { "" };
        format!("(?t :{} {value}{within})", self.relation)
    }

    /// Whether this member finds `value`: deduced, whatever it reads, or
    /// stored in a layer it reads.
    fn finds(&self, value: usize, facts: &BTreeSet<Stored>, deduced: &Deduced) -> bool {
        deduced.contains(&(self.relation, value))
            || facts.iter().any(|(relation, held, layer)| {
                *relation == self.relation && *held == value && (self.every || *layer == 0)
            })
    }
}

/// A rule: what it concludes, the members that give its value, and those
/// that only have to hold.
struct Rule {
    head: &'static str,
    value: Vec<Member>,
    beside: Vec<Member>,
}

impl Rule {
    fn text(&self) -> String {
        let valued = self.value.iter().map(|member| member.text("?x"));
        let beside = self.beside.iter().map(|member| member.text("_"));
        let body: Vec<String> = valued.chain(beside).collect();
        format!("(rule (deduce (?t :{} ?x)) {})", self.head, body.join(" "))
    }

    /// Whether this rule deduces `value`.
    fn deduces(&self, value: usize, facts: &BTreeSet<Stored>, deduced: &Deduced) -> bool {
        let valued = |member: &Member| member.finds(value, facts, deduced);
        let beside = |member: &Member| (0..2).any(|value| member.finds(value, facts, deduced));
        self.value.iter().all(valued) && self.beside.iter().all(beside)
    }
}

/// Three definitions, each of one or two rules over those before it, of
/// one to six members.
fn generated(random: &mut Random) -> Vec<Rule> {
    let mut rules = Vec::new();
    for (head, read) in [
        ("h/i*", &["n/u*", "n/w*"][..]),
        ("h/j*", &["n/u*", "h/i*", "h/i*"][..]),
        ("h/k*", &["n/w*", "h/i*", "h/j*", "h/j*"][..]),
    ] {
        for _ in 0..1 + random.below(2) {
            let mut some = |least: usize, more: usize| -> Vec<Member> {
                (0..least + random.below(more + 1))
                    .map(|_| Member {
                        relation: read[random.below(read.len())],
                        every: random.below(2) == 0,
                    })
                    .collect()
            };
            rules.push(Rule {
                head,
                value: some(1, 3),
                beside: some(0, 2),
            });
        }
    }
    rules
}

/// `rules` as a document.
fn document(rules: &[Rule]) -> String {
    let rules: Vec<String> = rules.iter().map(Rule::text).collect();
    format!("{CLAIMS}\n{}", rules.join("\n"))
}

/// Facts written to and taken from three layers of `replica`, which holds
/// `rules`: after each, a definition answers exactly the values the facts
/// each member reads say, once, asked anew and kept current. The rows
/// compared.
async fn follows_the_facts<E: Writer>(
    mut replica: Replica<E>,
    rules: &[Rule],
    random: &mut Random,
) -> Result<usize> {
    let text = document(rules);
    let mut answered = 0;
    let mut kept = Vec::new();
    for relation in ["h/i*", "h/j*", "h/k*"] {
        let mut standing = replica.keep(&format!("(select (?t :{relation} ?x))"))?;
        standing.poll(&replica.operator).await?;
        kept.push((relation, standing, Vec::new()));
    }
    let mut facts: BTreeSet<Stored> = BTreeSet::new();
    let mut written = Vec::new();
    for _ in 0..7 {
        let fact = (
            ["n/u*", "n/w*"][random.below(2)],
            random.below(2),
            random.below(3),
        );
        let form = match facts.remove(&fact) {
            true => "retract",
            false => {
                facts.insert(fact);
                "assert"
            }
        };
        let (relation, value, layer) = fact;
        let write = format!("({form} (n:1 :{relation} {value} :in {}))", LAYERS[layer]);
        replica.write(&write).await?;
        written.push(write);
        let mut deduced = Deduced::new();
        for rule in rules {
            let held: Vec<usize> = (0..2)
                .filter(|value| rule.deduces(*value, &facts, &deduced))
                .collect();
            deduced.extend(held.into_iter().map(|value| (rule.head, value)));
        }
        for (relation, standing, held) in &mut kept {
            let expected: Vec<String> = deduced
                .iter()
                .filter(|(name, _)| name == relation)
                .map(|(_, value)| format!("(n:1 :{relation} {value})"))
                .collect();
            answered += expected.len();
            let said = format!("{relation}, after {written:?} over\n{text}");
            for within in READS {
                let select = format!("(select (?t :{relation} ?x{within}))");
                assert_eq!(replica.rows(&select).await?, expected, "{select}: {said}");
            }
            if let Some(rows) = standing.poll(&replica.operator).await? {
                *held = rows.iter().map(ToString::to_string).collect();
                held.sort();
            }
            assert_eq!(*held, expected, "kept: {said}");
        }
    }
    Ok(answered)
}

/// Generated definitions answer as the facts say ([`follows_the_facts`]).
#[dialog_common::test]
async fn it_answers_as_the_facts_say_over_generated_definitions() -> Result<()> {
    let mut random = Random(0x1298_0a5e);
    let mut answered = 0;
    for _ in 0..40 {
        let rules = generated(&mut random);
        let replica = Replica::open(&document(&rules)).await?;
        answered += follows_the_facts(replica, &rules, &mut random).await?;
    }
    assert!(answered > 200, "{answered} rows were compared");
    Ok(())
}

/// The same on the filesystem provider, over fewer programs; the volatile
/// case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_as_the_facts_say_on_the_filesystem() -> Result<()> {
    let mut random = Random(0x0012_98f5);
    let mut answered = 0;
    for _ in 0..20 {
        let rules = generated(&mut random);
        let root = tempfile::tempdir()?;
        let (operator, branch) = support::filesystem::branch(root.path()).await?;
        let replica = Replica::over(operator, branch, &document(&rules)).await?;
        answered += follows_the_facts(replica, &rules, &mut random).await?;
    }
    assert!(answered > 30, "{answered} rows were compared");
    Ok(())
}

/// A definition over two readings of the one before it, twelve deep, each
/// of a fact two layers hold: what a definition answers is kept to one row
/// for each binding, or its readers would multiply what it multiplied.
#[dialog_common::test]
async fn it_answers_a_deep_definition_two_layers_hold() -> Result<()> {
    const DEPTH: usize = 12;
    let mut text = String::from(
        "(concept :n/u :the app.n/u :as natural)\n(concept :d/c0 :the app.d/c0 :as {:x natural :y natural})
         (rule (deduce (?t :d/c0* {:x ?x :y ?y})) (?t :n/u* ?x :in _) (?t :n/u* ?y :in _))\n",
    );
    for at in 1..=DEPTH {
        let below = at - 1;
        text += &format!(
            "(concept :d/c{at} :the app.d/c{at} :as {{:x any :y any}})
             (rule (deduce (?t :d/c{at}* {{:x ?x :y ?y}})) (?t :d/c{below}* {{:x ?x :y ?y}} :in _) (?t :d/c{below}* {{:x ?y :y ?x}} :in _))\n"
        );
    }
    let mut replica = Replica::open(&text).await?;
    for layer in ["memory:a", "memory:b"] {
        replica
            .write(&format!("(assert (n:1 :n/u* 7 :in {layer}))"))
            .await?;
    }
    let select = format!("(select (?t :d/c{DEPTH}* {{:x ?x}}))");
    let row = format!("(n:1 :d/c{DEPTH}* {{:x 7 :y 7}})");
    assert_eq!(replica.rows(&select).await?, [row]);
    Ok(())
}

/// A number another read bound is found by a range of stored numbers, and a
/// cell found so is elected across every layer by a premise that elects, which
/// the primitive form writes: it answers once where the number it elects is the
/// one bound, as a read of the entity does.
#[dialog_common::test]
async fn it_reads_a_bound_number_across_every_layer() -> Result<()> {
    const ELECTED: &str = "(_ claim-one {:the :app.n/one :of ?t :is (natural ?v)})";
    let text = format!(
        "{CLAIMS}
(concept :n/raw :the app.n/one :as float)
(rule (deduce (?t :h/i* ?v)) (w:1 :n/w* ?v :in _) {ELECTED})
(rule (deduce (?t :h/j* ?v)) {ELECTED} (w:1 :n/w* ?v :in _))
(rule (deduce (?t :h/k* ?v)) {ELECTED})
(assert (w:1 :n/w* 1 :in memory:a))
(assert (w:1 :n/w* 1 :in memory:b))"
    );
    let mut replica = Replica::open("").await?;
    for form in text.lines() {
        replica.write(form).await?;
    }
    // Each cell's writes, two of one number and two of another, in turn.
    let (a, b) = ("memory:a", "memory:b");
    let cells: [(&str, &[(&str, &str)]); 7] = [
        ("n:1", &[("1.5", a), ("1.5", b)]),
        ("n:2", &[("1.0", a), ("1.5", b)]),
        ("n:3", &[("1.5", a), ("2.5", b)]),
        ("n:4", &[("2.5", a), ("1.5", b)]),
        ("n:5", &[("1.0", a), ("1.0", b)]),
        ("n:6", &[("1.5", b)]),
        ("n:7", &[("1.0", b), ("1.5", a)]),
    ];
    for (entity, writes) in cells {
        for (number, layer) in writes {
            let write = format!("(assert ({entity} :n/raw {number} :in {layer}))");
            replica.write(&write).await?;
        }
    }
    for relation in ["h/i*", "h/j*", "h/k*"] {
        let rows = replica
            .rows(&format!("(select (?t :{relation} ?x))"))
            .await?;
        let mut expected = Vec::new();
        for (entity, _) in cells {
            // The number the cell elects across the layers, as it is stored.
            let elected = replica
                .rows(&format!(
                    "(select (_ claim-one {{:the :app.n/one :of {entity} :is ?v}}))"
                ))
                .await?;
            assert_eq!(elected.len(), 1, "{entity}: {elected:?}");
            // `2.5` is read as the integer 2, which only `:h/k*` asks for.
            match (elected[0].contains("2.5"), relation) {
                (false, _) => expected.push(format!("({entity} :{relation} 1)")),
                (true, "h/k*") => expected.push(format!("({entity} :{relation} 2)")),
                (true, _) => {}
            }
        }
        assert_eq!(rows, expected, "{relation}");
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

/// A record of 16 and of 32 members, each read `:in _` and written alike into
/// three layers, answers once: asked anew, kept current as each layer comes
/// to hold it, and to an effect that reads it. A row for each choice of
/// layers would be `3^32`, and the read would not end.
#[dialog_common::test]
async fn it_answers_a_wide_record_several_layers_hold_once() -> Result<()> {
    let records = ["n:1", "n:2", "n:3"];
    let layers = [":memory", "memory:a", "memory:b"];
    for (star, optional) in [("", false), ("*", false), ("", true), ("*", true)] {
        for members in [16, 32] {
            let said = format!("{members} members {star:?}, optional {optional}");
            let (mut text, mut fields, mut body) = (String::new(), String::new(), String::new());
            let mut types = String::new();
            for at in 0..members {
                text += &format!("(concept :n/m{at} :the app.n/m{at} :as natural)\n");
                fields += &match optional && at > 0 {
                    true => format!(" :f{at} (option ?x{at})"),
                    false => format!(" :f{at} ?x{at}"),
                };
                types += &match optional && at > 0 {
                    true => format!(" :f{at} (option natural)"),
                    false => format!(" :f{at} natural"),
                };
                body += &match optional && at > 0 {
                    true => format!(" (?t :n/m{at}{star} (option ?x{at}) :in _)"),
                    false => format!(" (?t :n/m{at}{star} ?x{at} :in _)"),
                };
            }
            text += &format!(
                "(concept :k/card :the app.k/card :as {{{types}}})\n\
                 (rule (deduce (?t :k/card* {{{fields}}})){body})\n(concept :n/seen :the app.n/seen :as natural)\n\
                 (rule (?t :k/card* {{:f0 ?x}}) @name :app/seen (unless (?t :n/seen* ?x))
                   (assert (?t :n/seen* ?x)))"
            );
            let select = "(select (?t :k/card* {:f0 ?x}))";
            let mut replica = Replica::open(&text).await?;
            let mut kept = replica.keep(select)?;
            kept.poll(&replica.operator).await?;
            let mut held = Vec::new();
            for layer in layers {
                let mut written = String::new();
                for record in records {
                    for at in 0..members {
                        written +=
                            &format!("(assert ({record} :n/m{at}{star} {at} :in {layer}))\n");
                    }
                }
                replica.write(&written).await?;
                if let Some(rows) = kept.poll(&replica.operator).await? {
                    held = rows.iter().map(ToString::to_string).collect();
                    held.sort();
                }
                assert_eq!(held.len(), records.len(), "kept: {said}");
            }
            let rows = replica.rows(select).await?;
            assert_eq!(rows, held, "{said}");
            let seen = replica.rows("(select (?t :n/seen* ?x))").await?;
            assert_eq!(seen.len(), records.len(), "{said}: {seen:?}");
        }
    }
    Ok(())
}

/// A definition of `members` relations of many values, each read with a
/// blank in `within`, beside one value that it answers.
fn blanks(members: usize, within: &str) -> String {
    let mut text = String::from(
        "(concept :n/x :the app.n/x :as natural)\n(concept :k/full :the app.k/full :as natural)\n",
    );
    let mut body = String::new();
    for at in 0..members {
        text += &format!("(concept :n/b{at} :the app.n/b{at} :as natural)\n");
        body += &format!(" (?t :n/b{at}* _{within})");
    }
    format!("{text}(rule (deduce (?t :k/full* ?x)) (?t :n/x ?x{within}){body})")
}

/// Two values of each of `members` relations, and the one answered, of
/// `record` in `layer`.
fn filled(members: usize, record: &str, layer: &str) -> String {
    let mut text = format!("(assert ({record} :n/x 7 :in {layer}))\n");
    for at in 0..members {
        text += &format!(
            "(assert ({record} :n/b{at}* 1 :in {layer}))\n(assert ({record} :n/b{at}* 2 :in {layer}))\n"
        );
    }
    text
}

/// Blank members of two values each build rows in proportion to their
/// number, in one layer and in two: asked anew and kept current. A row for
/// each choice of values would be `2^32` (#1390).
#[dialog_common::test]
async fn it_builds_rows_by_member_for_blanks_of_several_values() -> Result<()> {
    let select = "(select (?t :k/full* ?x))";
    for (within, layers) in [
        ("", &[":memory"][..]),
        (" :in _", &[":memory"][..]),
        (" :in _", &[":memory", "memory:a"][..]),
    ] {
        for members in [16, 32] {
            let said = format!("{members} members{within} over {layers:?}");
            let mut replica = Replica::open(&blanks(members, within)).await?;
            let mut kept = replica.keep(select)?;
            kept.poll(&replica.operator).await?;
            let mut held = Vec::new();
            for layer in layers {
                replica.write(&filled(members, "n:1", layer)).await?;
                let before = rows_built();
                if let Some(rows) = kept.poll(&replica.operator).await? {
                    held = rows.iter().map(ToString::to_string).collect();
                }
                let built = rows_built() - before;
                assert!(built <= 32 * members, "a poll built {built}: {said}");
            }
            let before = rows_built();
            let rows = replica.rows(select).await?;
            let built = rows_built() - before;
            assert_eq!(rows, ["(n:1 :k/full* 7)"], "{said}");
            assert_eq!(held, rows, "kept: {said}");
            assert!(
                (members..=16 * members).contains(&built),
                "{built} built: {said}"
            );
            let counted = "(select {:x ?x} (n:1 :k/full* ?each) (?x = (count ?each)))";
            let count = replica.rows(counted).await?;
            assert_eq!(count, ["{:x 1}"], "{said}");
        }
    }
    Ok(())
}

/// Members of other kinds whose blank can meet several rows, over records
/// apart: optional ones, ones a rule derives, concepts, and ones whose entity
/// is a blank. A concept read by a pattern, `{:v _}`, and an entry read with
/// a blank key, `{_ _}`, are not among them: each binds what it meets to a
/// variable of the body, and still builds a row a choice of values.
#[dialog_common::test]
async fn it_builds_rows_by_member_for_blanks_of_other_kinds() -> Result<()> {
    let members = 24;
    for (declared, member) in [
        ("", "(?t :n/b{at}* (option _))"),
        (
            "(concept :d/r{at} :the app.d/r{at} :as natural) (rule (deduce (?t :d/r{at}* ?v)) (?t :n/b{at}* ?v))",
            "(?t :d/r{at}* _)",
        ),
        (
            "(concept :c/k{at} :the app.c/k{at} :as {:v natural})
             (rule (deduce (?t :c/k{at}* {:v ?v})) (?t :n/b{at}* ?v))",
            "(?t :c/k{at}* _)",
        ),
        // A blank entity, beside a blank and beside a constant.
        ("", "(_ :n/b{at}* _)"),
        ("", "(_ :n/b{at}* 1)"),
        (
            "(concept :n/o{at} :the app.n/o{at} :as natural)",
            "(_ :n/o{at} _)",
        ),
        (
            "(concept :c/k{at} :the app.c/k{at} :as {:v natural})
             (rule (deduce (?t :c/k{at}* {:v ?v})) (?t :n/b{at}* ?v))",
            "(_ :c/k{at}* _)",
        ),
    ] {
        let mut text = String::from(
            "(concept :n/x :the app.n/x :as natural)\n(concept :k/full :the app.k/full :as natural)\n",
        );
        let mut body = String::new();
        for at in 0..members {
            let at = at.to_string();
            text += &format!("(concept :n/b{at} :the app.n/b{at} :as natural)\n");
            text += &declared.replace("{at}", &at);
            body += &member.replace("{at}", &at);
        }
        let mut replica = Replica::open(&format!(
            "{text}(rule (deduce (?t :k/full* ?x)) (?t :n/x ?x) {body})"
        ))
        .await?;
        for record in ["n:1", "n:2", "n:3"] {
            let mut text = filled(members, record, ":memory");
            for at in 0..members {
                if declared.contains(":n/o") {
                    text += &format!("(assert ({record} :n/o{at} 1))\n");
                }
            }
            replica.write(&text).await?;
        }
        let before = rows_built();
        let rows = replica.rows("(select (?t :k/full* ?x))").await?;
        let built = rows_built() - before;
        assert_eq!(
            rows,
            ["(n:1 :k/full* 7)", "(n:2 :k/full* 7)", "(n:3 :k/full* 7)"],
            "{member}"
        );
        assert!(
            (members..=3 * 16 * members).contains(&built),
            "{built} built: {member}"
        );
    }
    Ok(())
}

/// The same in a commit whose effect reads the definition.
#[dialog_common::test]
async fn it_builds_rows_by_member_for_blanks_in_a_commit_with_an_effect() -> Result<()> {
    let members = 32;
    let mut replica = Replica::open(&format!(
        "{}
(concept :n/seen :the app.n/seen :as natural)
(rule (?t :k/full* ?x) @name :app/seen (unless (?t :n/seen* ?x)) (assert (?t :n/seen* ?x)))",
        blanks(members, "")
    ))
    .await?;
    let before = rows_built();
    replica.write(&filled(members, "n:1", ":memory")).await?;
    let built = rows_built() - before;
    assert!(built <= 64 * members, "{built} built");
    assert_eq!(
        replica.rows("(select (?t :n/seen* ?x))").await?,
        ["(n:1 :n/seen* 7)"]
    );
    Ok(())
}
