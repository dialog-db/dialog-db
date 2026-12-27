//! A read binding each layer answers what a definition deduces in every
//! layer it lies in, where its members are written `:in _`: a fact two
//! layers hold, or a value deduced in several ways, places the deduction
//! once for each, however many definitions it is read through (#1298). A
//! read naming no layer answers it once.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::rows_built;
use dialog_repository::{Branch, CommitError, Download, LayerDeclaration, LayerType, Stack};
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

    /// How many deductions `select` says it left out.
    async fn left_out(&self, select: &str) -> Result<usize> {
        let checked = check(&self.analyzer, select);
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        Ok(answers.forms.iter().map(|form| form.left_out.len()).sum())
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

const CLAIMS: &str = "(claim :n/u* :the app.n/u :as natural)
(claim :n/w* :the app.n/w :as natural)
(claim :n/one :the app.n/one :as natural)
(claim :n/key :the app.n.key :as {text natural})
(claim :h/i* :the demo.h/i :as natural)
(claim :h/j* :the demo.h/j :as natural)
(claim :h/k* :the demo.h/k :as natural)
(claim :h/one :the demo.h/one :as natural)
(claim :h/key :the demo.h.key :as {text natural})";

/// The relations a definition concludes, each read a row a layer by a
/// concept that says the layer.
const PLACED: &str = "(assert (?t :in/i* {:at ?l :x ?x}) (?t :h/i* ?x :in ?l))
(assert (?t :in/j* {:at ?l :x ?x}) (?t :h/j* ?x :in ?l))
(assert (?t :in/k* {:at ?l :x ?x}) (?t :h/k* ?x :in ?l))";

/// The read of `relation` that says each row's layer.
fn each(relation: &str) -> String {
    format!("(select (?t :{} ?r))", relation.replace("h/", "in/"))
}

/// The row `each` answers for `value` of `relation` in `layer`.
fn row(relation: &str, value: usize, layer: &str) -> String {
    let relation = relation.replace("h/", "in/");
    format!("(n:1 :{relation} {{:at {layer} :x {value}}})")
}

/// Over `rules` and `writes`, each of `relations` answers `7` in `layers`
/// and nowhere else, and once to a read of every layer and to one naming
/// none.
async fn answers_in(
    rules: &str,
    writes: &[&str],
    relations: &[&str],
    layers: &[&str],
) -> Result<()> {
    let mut replica = Replica::open(&format!("{CLAIMS}\n{rules}\n{PLACED}")).await?;
    for write in writes {
        replica.write(write).await?;
    }
    for relation in relations {
        let expected: Vec<String> = layers.iter().map(|layer| row(relation, 7, layer)).collect();
        assert_eq!(
            replica.rows(&each(relation)).await?,
            expected,
            "{relation} over\n{rules}\n{writes:?}"
        );
        let direct = format!("(select (?t :{relation} ?x :in ?l))");
        assert_eq!(replica.rows(&direct).await?.len(), layers.len(), "{direct}");
        for within in ["", ":in _"] {
            let select = format!("(select (?t :{relation} ?x {within}))");
            let once = replica.rows(&select).await?;
            assert_eq!(
                once,
                [format!("(n:1 :{relation} 7)")],
                "{select} over\n{rules}\n{writes:?}"
            );
        }
    }
    Ok(())
}

const CHAIN: &str = "(assert (?t :h/j* ?x) (?t :h/i* ?x :in _))
(assert (?t :h/k* ?x) (?t :h/j* ?x :in _))";

/// The document of #1298: a value two rules deduce, each in a layer.
#[dialog_common::test]
async fn it_answers_a_value_in_each_layer_it_is_deduced_in() -> Result<()> {
    let rules = format!(
        "(assert (?t :h/i* ?x) (?t :n/u* ?x :in _))
(assert (?t :h/i* ?x) (?t :n/w* ?x :in _))
{CHAIN}"
    );
    let (u, w) = (
        "(assert (n:1 :n/u* 7 :in memory:a))",
        "(assert (n:1 :n/w* 7 :in memory:b))",
    );
    for writes in [[u, w], [w, u]] {
        let relations = ["h/i*", "h/j*", "h/k*"];
        answers_in(&rules, &writes, &relations, &["memory:a", "memory:b"]).await?;
    }
    Ok(())
}

/// One fact two layers hold, in either order, the primary one of them or
/// not: read as many values, as one, and as an entry.
#[dialog_common::test]
async fn it_answers_a_fact_in_each_layer_that_holds_it() -> Result<()> {
    let relations = ["h/i*", "h/j*", "h/k*"];
    for (member, fact) in [
        (":n/u* ?x", ":n/u* 7"),
        (":n/one ?x", ":n/one 7"),
        (":n/key {\"m\" ?x}", ":n/key {\"m\" 7}"),
    ] {
        let rules = format!("(assert (?t :h/i* ?x) (?t {member} :in _))\n{CHAIN}");
        let write = |layer: &str| format!("(assert (n:1 {fact} {layer}))");
        let (primary, a, b) = (write(""), write(":in memory:a"), write(":in memory:b"));
        for (writes, layers) in [
            ([&a, &b], ["memory:a", "memory:b"]),
            ([&b, &a], ["memory:a", "memory:b"]),
            ([&primary, &b], [":memory", "memory:b"]),
            ([&b, &primary], [":memory", "memory:b"]),
        ] {
            let writes = writes.map(String::as_str);
            answers_in(&rules, &writes, &relations, &layers).await?;
        }
    }
    Ok(())
}

/// Read through a head of one value and through an entry: the value kept is
/// the one elected across every layer, answered in each layer it lies in,
/// and the value it beat in none.
#[dialog_common::test]
async fn it_answers_an_elected_value_in_each_layer_it_lies_in() -> Result<()> {
    for head in [":h/one ?x", ":h/key {\"m\" ?x}"] {
        let rules = format!(
            "(assert (?t {head}) (?t :n/one ?x :in _))
(assert (?t :h/j* ?x) (?t {head} :in _))"
        );
        let writes = [
            "(assert (n:1 :n/one 3 :in memory:a))",
            "(assert (n:1 :n/one 7 :in memory:a))",
            "(assert (n:1 :n/one 7 :in memory:b))",
        ];
        answers_in(&rules, &writes, &["h/j*"], &["memory:a", "memory:b"]).await?;
    }
    Ok(())
}

/// Two members that each lie in both layers place the value in both, and
/// nothing is said of the two pairs that lie in neither. A value whose
/// every pair does is said to be left out.
#[dialog_common::test]
async fn it_says_only_a_value_no_layer_answers() -> Result<()> {
    let rules = "(assert (?t :h/i* ?x) (?t :n/u* ?x :in _) (?t :n/w* ?x :in _))";
    let mut replica = Replica::open(&format!("{CLAIMS}\n{rules}\n{CHAIN}")).await?;
    let held = [
        ("u*", "memory:a"),
        ("w*", "memory:b"),
        ("u*", "memory:b"),
        ("w*", "memory:a"),
    ];
    for (written, (rows, left_out)) in [(0, 0), (0, 1), (1, 0), (2, 0)].into_iter().enumerate() {
        let (relation, layer) = held[written];
        replica
            .write(&format!("(assert (n:1 :n/{relation} 7 :in {layer}))"))
            .await?;
        for relation in ["h/i*", "h/j*", "h/k*"] {
            let select = format!("(select (?t :{relation} ?x :in ?l))");
            assert_eq!(
                replica.rows(&select).await?.len(),
                rows,
                "{select} {written}"
            );
            assert_eq!(
                replica.left_out(&select).await?,
                left_out,
                "{select} {written}"
            );
        }
    }
    Ok(())
}

/// A fold over such a definition counts a value once, however many layers
/// it lies in.
#[dialog_common::test]
async fn it_folds_a_value_two_layers_hold_once() -> Result<()> {
    let mut replica = Replica::open(&format!(
        "{CLAIMS}
(claim :h/n :the demo.h/n :as natural)
(assert (?t :h/i* ?x) (?t :n/u* ?x :in _))
(assert (?t :h/n (count ?x)) (?t :h/i* ?x :in _))
(assert (?t :h/top {{:x (max ?x)}}) (?t :h/i* ?x :in _))"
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
        for within in ["", ":in _"] {
            let select = format!("(select (?t :{relation} ?x {within}))");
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

/// Where a deduction lies: the layers it was read from but the primary.
type Place = BTreeSet<usize>;

/// Each value of each relation, with every place it lies in.
type Model = BTreeMap<(&'static str, usize), BTreeSet<Place>>;

const LAYERS: [&str; 3] = [":memory", "memory:a", "memory:b"];

/// A rule: what it concludes, the members that give its value, and those
/// that only have to hold.
struct Rule {
    head: &'static str,
    value: Vec<&'static str>,
    beside: Vec<&'static str>,
}

impl Rule {
    fn text(&self) -> String {
        let valued = self
            .value
            .iter()
            .map(|relation| format!("(?t :{relation} ?x :in _)"));
        let beside = self
            .beside
            .iter()
            .map(|relation| format!("(?t :{relation} _ :in _)"));
        let body: Vec<String> = valued.chain(beside).collect();
        format!("(assert (?t :{} ?x) {})", self.head, body.join(" "))
    }

    /// Every place this rule deduces `value` in, over what `model` holds.
    fn places(&self, model: &Model, value: usize) -> BTreeSet<Place> {
        let mut places = BTreeSet::from([Place::new()]);
        let joined = |places: BTreeSet<Place>, held: BTreeSet<Place>| {
            places
                .iter()
                .flat_map(|place| held.iter().map(move |other| place | other))
                .collect()
        };
        for relation in &self.value {
            let held = model.get(&(relation, value)).cloned();
            places = joined(places, held.unwrap_or_default());
        }
        for relation in &self.beside {
            let held = model
                .iter()
                .filter(|((name, _), _)| name == relation)
                .flat_map(|(_, held)| held.clone());
            places = joined(places, held.collect());
        }
        places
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
            let mut some = |least: usize, more: usize| -> Vec<&'static str> {
                (0..least + random.below(more + 1))
                    .map(|_| read[random.below(read.len())])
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
    format!("{CLAIMS}\n{}\n{PLACED}", rules.join("\n"))
}

/// Facts written to and taken from three layers of `replica`, which holds
/// `rules`: after each, a definition answers a value in exactly the layers
/// the facts say it can be deduced in, asked anew and kept current. A
/// deduction read from two layers lies in neither. The rows compared.
async fn follows_the_facts<E: Writer>(
    mut replica: Replica<E>,
    rules: &[Rule],
    random: &mut Random,
) -> Result<usize> {
    let text = document(rules);
    let mut answered = 0;
    let mut kept = Vec::new();
    for relation in ["h/i*", "h/j*", "h/k*"] {
        let mut standing = replica.keep(&each(relation))?;
        standing.poll(&replica.operator).await?;
        kept.push((relation, standing, Vec::new()));
    }
    let mut facts: BTreeSet<(&str, usize, usize)> = BTreeSet::new();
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
        let mut model = Model::new();
        for (relation, value, layer) in &facts {
            let place: Place = Some(*layer)
                .filter(|layer| *layer > 0)
                .into_iter()
                .collect();
            model.entry((relation, *value)).or_default().insert(place);
        }
        for rule in rules {
            for value in 0..2 {
                let places = rule.places(&model, value);
                if !places.is_empty() {
                    model.entry((rule.head, value)).or_default().extend(places);
                }
            }
        }
        for (relation, standing, held) in &mut kept {
            let mut expected = Vec::new();
            for ((name, value), places) in &model {
                for place in places.iter().filter(|_| name == relation) {
                    match place.iter().collect::<Vec<_>>()[..] {
                        [] => expected.push(row(relation, *value, LAYERS[0])),
                        [layer] => expected.push(row(relation, *value, LAYERS[*layer])),
                        _ => {}
                    }
                }
            }
            expected.sort();
            answered += expected.len();
            let said = format!("{relation}, after {written:?} over\n{text}");
            assert_eq!(replica.rows(&each(relation)).await?, expected, "{said}");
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
    assert!(answered > 700, "{answered} rows were compared");
    Ok(())
}

/// The same on the filesystem provider, over fewer programs; the volatile
/// case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_as_the_facts_say_on_the_filesystem() -> Result<()> {
    let mut random = Random(0x0012_98f5);
    let mut answered = 0;
    for _ in 0..6 {
        let rules = generated(&mut random);
        let root = tempfile::tempdir()?;
        let (operator, branch) = support::filesystem::branch(root.path()).await?;
        let replica = Replica::over(operator, branch, &document(&rules)).await?;
        answered += follows_the_facts(replica, &rules, &mut random).await?;
    }
    assert!(answered > 60, "{answered} rows were compared");
    Ok(())
}

/// One recursion written four ways, `h/i0*` to `h/i3*`: its two rules, and
/// the members of the one that recurs, in either order. `h/j*` and `h/k*`,
/// each with the number, are definitions over it.
fn recursive() -> String {
    let mut text = format!("{CLAIMS}\n(claim :n/next* :the app.n/next :as entity)");
    for way in 0..4 {
        for kind in ["i", "j", "k"] {
            text += &format!("\n(claim :h/{kind}{way}* :the demo.h/{kind}{way} :as natural)");
        }
        let mut body = [
            "(?t :n/next* ?u :in _)",
            &format!("(?u :h/i{way}* ?x :in _)"),
        ];
        if way % 2 == 1 {
            body.reverse();
        }
        let mut rules = [
            format!("(assert (?t :h/i{way}* ?x) (?t :n/u* ?x :in _))"),
            format!("(assert (?t :h/i{way}* ?x) {})", body.join(" ")),
        ];
        if way >= 2 {
            rules.reverse();
        }
        text += &format!(
            "\n{}
(assert (?t :h/j{way}* ?x) (?t :h/i{way}* ?x :in _))
(assert (?t :h/k{way}* ?x) (?t :h/j{way}* ?x :in _))
(assert (?t :in/j{way}* {{:at ?l :x ?x}}) (?t :h/j{way}* ?x :in ?l))
(assert (?t :in/k{way}* {{:at ?l :x ?x}}) (?t :h/k{way}* ?x :in ?l))",
            rules.join("\n")
        );
    }
    text
}

/// What a definition over a relation derived on a cycle of rules answers
/// today (#1148): it is placed by one derivation of each row, though the
/// fact beneath lies in two layers. A read of either layer answers it, and
/// so does one of every layer, once. The layer it is placed in is the same
/// however the rules and their members are ordered, in a definition over
/// the definition, and in a read kept current. Which of the two it is, is
/// not pinned: the facts are of one edition, told apart by the hashes of
/// their versions.
///
/// This pins the gap, not a rule: once #1148 places such a row in each
/// layer it lies in, both layers are answered here.
async fn places_a_recursion_by_one_derivation<E: Writer>(
    mut replica: Replica<E>,
    order: [&str; 2],
) -> Result<()> {
    let mut kept = replica.keep(&each("h/j0*"))?;
    kept.poll(&replica.operator).await?;
    let mut held = Vec::new();
    for layer in order {
        replica
            .write(&format!("(assert (n:1 :n/u* 7 :in {layer}))"))
            .await?;
        if let Some(rows) = kept.poll(&replica.operator).await? {
            held = rows.iter().map(ToString::to_string).collect();
        }
    }
    assert_eq!(held, replica.rows(&each("h/j0*")).await?, "kept: {order:?}");
    let mut answers = BTreeSet::new();
    for way in 0..4 {
        for relation in [format!("h/j{way}*"), format!("h/k{way}*")] {
            for layer in ["", ":in _", ":in memory:a", ":in memory:b"] {
                let select = format!("(select (?t :{relation} ?x {layer}))");
                let rows = replica.rows(&select).await?;
                assert_eq!(rows, [format!("(n:1 :{relation} 7)")], "{layer}: {order:?}");
            }
            let rows = replica.rows(&each(&relation)).await?;
            let head = relation.replace("h/", "in/");
            answers.insert(
                rows.iter()
                    .map(|row| row.replace(&head, "read"))
                    .collect::<Vec<_>>(),
            );
        }
    }
    assert_eq!(answers.len(), 1, "{order:?}: {answers:?}");
    assert!(
        answers.iter().all(|rows| rows.len() == 1),
        "{order:?}: {answers:?}"
    );
    Ok(())
}

/// [`places_a_recursion_by_one_derivation`], whichever layer is written
/// first.
#[dialog_common::test]
async fn it_places_a_recursive_row_by_one_derivation_until_1148() -> Result<()> {
    for order in [["memory:a", "memory:b"], ["memory:b", "memory:a"]] {
        let replica = Replica::open(&recursive()).await?;
        places_a_recursion_by_one_derivation(replica, order).await?;
    }
    Ok(())
}

/// The same on the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_places_a_recursive_row_by_one_derivation_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    let replica = Replica::over(operator, branch, &recursive()).await?;
    places_a_recursion_by_one_derivation(replica, ["memory:a", "memory:b"]).await
}

/// A definition of `members` members, each `:in _`, the relation of each
/// written with `star`, and all but the first optional where `optional`
/// says.
struct Wide {
    members: usize,
    star: &'static str,
    optional: bool,
}

impl Wide {
    fn text(&self) -> String {
        let Wide { members, star, .. } = self;
        let mut text = String::new();
        let mut fields = String::new();
        let mut body = String::new();
        for at in 0..*members {
            text += &format!("(claim :n/m{at}{star} :the app.n/m{at} :as natural)\n");
            fields += &format!(" :f{at} ?x{at}");
            body += &match self.optional && at > 0 {
                true => format!(" (?t :n/m{at}{star} (option ?x{at}) :in _)"),
                false => format!(" (?t :n/m{at}{star} ?x{at} :in _)"),
            };
        }
        format!("{text}(concept (?t :k/card{star} {{{fields}}}){body})")
    }

    /// The write of the whole of `record` into `layer`.
    fn write(&self, record: &str, layer: &str) -> String {
        (0..self.members)
            .map(|at| {
                let star = self.star;
                format!("(assert ({record} :n/m{at}{star} {at} :in {layer}))\n")
            })
            .collect()
    }

    fn select(&self) -> String {
        format!("(select (?t :k/card{} {{:f0 ?x}} :in ?l))", self.star)
    }

    /// The row of `record`, which prints every field, by name.
    fn row(&self, record: &str) -> String {
        let mut fields: Vec<String> = (0..self.members).map(|at| format!(":f{at} {at}")).collect();
        fields.sort();
        format!("({record} :k/card{} {{{}}})", self.star, fields.join(" "))
    }

    /// The most rows joining the members may build for one record over
    /// `layers` layers: each member, the rows of the ones before it (one a
    /// layer, one of the primary, and one of several) in each layer.
    fn bound(&self, layers: usize) -> usize {
        self.members * (layers + 2) * layers
    }
}

/// A record held whole in each layer of `layers`, read `:in ?l` by a
/// definition of 16 and of 32 members: a row a layer, and no more rows
/// built than the members times what the layers allow, asked anew and at
/// each poll of a read kept current. A row for each choice of layers would
/// be `2^32`.
async fn builds_rows_by_member(layers: &[&str], star: &'static str, optional: bool) -> Result<()> {
    for members in [16, 32] {
        let wide = Wide {
            members,
            star,
            optional,
        };
        let said = format!("{members} members {star:?} over {layers:?}, optional {optional}");
        let mut replica = Replica::open(&wide.text()).await?;
        let mut kept = replica.keep(&wide.select())?;
        kept.poll(&replica.operator).await?;
        let mut held = Vec::new();
        for (at, layer) in layers.iter().enumerate() {
            replica.write(&wide.write("n:1", layer)).await?;
            let before = rows_built();
            if let Some(rows) = kept.poll(&replica.operator).await? {
                held = rows.iter().map(ToString::to_string).collect();
            }
            let built = rows_built() - before;
            assert!(
                built <= 2 * wide.bound(at + 1),
                "poll {at} built {built}: {said}"
            );
            assert_eq!(held, vec![wide.row("n:1"); at + 1], "kept: {said}");
        }
        let before = rows_built();
        let rows = replica.rows(&wide.select()).await?;
        let built = rows_built() - before;
        assert_eq!(rows, held, "{said}");
        assert!(
            (members..=wide.bound(layers.len())).contains(&built),
            "{built} built, {} allowed: {said}",
            wide.bound(layers.len())
        );
        assert_eq!(replica.left_out(&wide.select()).await?, 0, "{said}");
    }
    Ok(())
}

/// See [`builds_rows_by_member`]: stored members of one value and of many,
/// ones that may be missing, over two layers and four.
#[dialog_common::test]
async fn it_builds_rows_by_member_for_a_record_several_layers_hold() -> Result<()> {
    let two = [":memory", "memory:a"];
    let four = [":memory", "memory:a", "memory:b", ":session"];
    for layers in [&two[..], &four[..]] {
        for star in ["", "*"] {
            for optional in [false, true] {
                builds_rows_by_member(layers, star, optional).await?;
            }
        }
    }
    Ok(())
}

/// Several records are joined over all of them, each by its own rows.
#[dialog_common::test]
async fn it_builds_rows_by_member_for_each_of_several_records() -> Result<()> {
    let wide = Wide {
        members: 24,
        star: "",
        optional: false,
    };
    let mut replica = Replica::open(&wide.text()).await?;
    let records = ["n:1", "n:2", "n:3", "n:4", "n:5"];
    for layer in ["memory:a", "memory:b"] {
        let writes: String = records.iter().map(|each| wide.write(each, layer)).collect();
        replica.write(&writes).await?;
    }
    let before = rows_built();
    let rows = replica.rows(&wide.select()).await?;
    let built = rows_built() - before;
    let expected: Vec<String> = records
        .iter()
        .flat_map(|record| vec![wide.row(record); 2])
        .collect();
    assert_eq!(rows, expected);
    assert!(built <= records.len() * wide.bound(2), "{built} built");
    Ok(())
}

/// A commit whose effect reads a wide record two layers hold, `:in ?l`,
/// lands, and builds rows by member.
#[dialog_common::test]
async fn it_builds_rows_by_member_in_a_commit_with_an_effect() -> Result<()> {
    let wide = Wide {
        members: 32,
        star: "",
        optional: false,
    };
    let mut replica = Replica::open(&format!(
        "{}
(claim :n/seen* :the app.n/seen :as natural)
(effect (?t :k/card {{:f0 ?x}} :in ?l) @name :app/seen (assert (?t :n/seen* ?x)))",
        wide.text()
    ))
    .await?;
    for layer in [":memory", "memory:a"] {
        let before = rows_built();
        replica.write(&wide.write("n:1", layer)).await?;
        let built = rows_built() - before;
        assert!(built <= 8 * wide.bound(2), "{layer}: {built} built");
    }
    let seen = replica.rows("(select (?t :n/seen* ?x))").await?;
    assert_eq!(seen, ["(n:1 :n/seen* 0)"]);
    Ok(())
}

/// A peer copies a record this replica holds in the primary into two
/// layers: once pulled, the read answers it in each, and builds rows by
/// member. The peers are two branches of one repository.
#[dialog_common::test]
async fn it_builds_rows_by_member_for_a_record_a_peer_copies() -> Result<()> {
    let wide = Wide {
        members: 32,
        star: "",
        optional: false,
    };
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let ours = repo.branch("ours").open().perform(&operator).await?;
    let theirs = repo.branch("theirs").open().perform(&operator).await?;
    let mut mine = Replica::over(operator.clone(), ours.clone(), &wide.text()).await?;
    mine.write(&wide.write("n:1", ":memory")).await?;
    theirs.set_upstream(&ours).perform(&operator).await?;
    theirs
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let mut peer = Replica::over(operator.clone(), theirs.clone(), &wide.text()).await?;
    for layer in ["memory:a", "memory:b"] {
        peer.write(&wide.write("n:1", layer)).await?;
    }
    ours.set_upstream(&theirs).perform(&operator).await?;
    ours.pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    ours.refresh(&operator).await?;
    mine.stack = ours.stack().perform(&operator).await?;
    let before = rows_built();
    let rows = mine.rows(&wide.select()).await?;
    let built = rows_built() - before;
    assert_eq!(rows, vec![wide.row("n:1"); 3]);
    assert!(built <= wide.bound(3), "{built} built");
    Ok(())
}

/// A definition over two readings of the one before it, twelve deep, each
/// of a fact two layers hold: what a definition answers is kept to one row
/// for each place too, or its readers would multiply what it multiplied.
#[dialog_common::test]
async fn it_answers_a_deep_definition_two_layers_hold() -> Result<()> {
    const DEPTH: usize = 12;
    let mut text = String::from(
        "(claim :n/u* :the app.n/u :as natural)\n(assert (?t :d/c0* {:x ?x :y ?y}) (?t :n/u* ?x :in _) (?t :n/u* ?y :in _))\n",
    );
    for at in 1..=DEPTH {
        let below = at - 1;
        text += &format!(
            "(assert (?t :d/c{at}* {{:x ?x :y ?y}}) (?t :d/c{below}* {{:x ?x :y ?y}} :in _) (?t :d/c{below}* {{:x ?y :y ?x}} :in _))\n"
        );
    }
    let mut replica = Replica::open(&text).await?;
    for layer in ["memory:a", "memory:b"] {
        replica
            .write(&format!("(assert (n:1 :n/u* 7 :in {layer}))"))
            .await?;
    }
    let select = format!("(select (?t :d/c{DEPTH}* {{:x ?x}} :in ?l))");
    let row = format!("(n:1 :d/c{DEPTH}* {{:x 7 :y 7}})");
    assert_eq!(replica.rows(&select).await?, [row.clone(), row]);
    Ok(())
}

/// Pull what the other peer pushed, the layers' trees with it, and push.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
async fn synced(replica: &Replica) -> Result<()> {
    replica
        .stack
        .sync(Download::MinimalRanges)
        .perform(&replica.operator)
        .await?;
    Ok(())
}

/// Two peers, each with a store of its own, that have synced the same
/// layers answer alike, also where a definition over a
/// recursion answers in one of two layers (#1148): the version that breaks
/// the tie between two facts of one edition is stored with the fact, so
/// every replica breaks it alike. The facts are committed both by the first
/// peer, or one by each. The keys differ each time, so the tie falls either
/// way. The second peer is read again from its store opened afresh.
///
/// Native only, since its peers sync through a local S3 server; what one
/// replica answers is covered on the web by
/// `it_places_a_recursive_row_by_one_derivation_until_1148`.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[dialog_common::test]
async fn it_answers_alike_on_two_synced_peers(
    s3: dialog_remote_s3::helpers::S3Address,
) -> Result<()> {
    let text = recursive();
    for round in 0..12 {
        let (operator, branch, subject) = support::s3::joined(&s3, None).await?;
        let mut first = Replica::over(operator, branch, &text).await?;
        synced(&first).await?;
        let (operator, branch, _) = support::s3::joined(&s3, Some(subject)).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let mut second = Replica {
            stack: branch.stack().perform(&operator).await?,
            operator,
            branch,
            analyzer: first.analyzer.clone(),
        };
        synced(&second).await?;
        first.write("(assert (n:1 :n/u* 7 :in memory:a))").await?;
        let other = "(assert (n:1 :n/u* 7 :in memory:b))";
        if round % 2 == 0 {
            first.write(other).await?;
        } else {
            second.write(other).await?;
        }
        for _ in 0..2 {
            synced(&first).await?;
            synced(&second).await?;
        }
        let opened = Replica {
            stack: second.branch.stack().perform(&second.operator).await?,
            operator: second.operator.clone(),
            branch: second.branch.clone(),
            analyzer: second.analyzer.clone(),
        };
        let stored = "(select (?t :n/u* ?x :in ?l))";
        assert_eq!(first.rows(stored).await?.len(), 2);
        assert_eq!(second.rows(stored).await?.len(), 2);
        for way in 0..4 {
            for relation in [format!("h/j{way}*"), format!("h/k{way}*")] {
                let rows = first.rows(&each(&relation)).await?;
                assert_eq!(rows.len(), 1, "{round}: {rows:?}");
                assert_eq!(second.rows(&each(&relation)).await?, rows, "{round}");
                assert_eq!(
                    opened.rows(&each(&relation)).await?,
                    rows,
                    "{round}, afresh"
                );
            }
        }
    }
    Ok(())
}

/// A number another read bound is found by a range of stored numbers, and a
/// cell found so is elected across every layer: it answers once for each
/// layer that holds the number it elects, as a read of the entity does.
#[dialog_common::test]
async fn it_reads_a_bound_number_once_for_each_place() -> Result<()> {
    let text = format!(
        "{CLAIMS}
{PLACED}
(claim :n/raw :the app.n/one :as float)
(assert (?t :h/i* ?v) (w:1 :n/w* ?v :in _) (?t :n/one ?v :in _))
(assert (?t :h/j* ?v) (?t :n/one ?v :in _) (w:1 :n/w* ?v :in _))
(assert (?t :h/k* ?v) (?t :n/one ?v :in _))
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
        let rows = replica.rows(&each(relation)).await?;
        for (entity, writes) in cells {
            // The number the cell elects across the layers, as it is stored.
            let elected = replica
                .rows(&format!("(select ({entity} :n/raw ?v :in _))"))
                .await?;
            assert_eq!(elected.len(), 1, "{entity}: {elected:?}");
            let holds = |layer: &str| {
                writes.iter().any(|(number, at)| {
                    *at == layer && *number != "2.5" && elected[0].contains(number)
                })
            };
            for layer in [a, b] {
                let relation = relation.replace("h/", "in/");
                let row = format!("({entity} :{relation} {{:at {layer} :x 1}})");
                let found = rows.iter().filter(|found| **found == row).count();
                let expected = usize::from(holds(layer));
                assert_eq!(found, expected, "{relation} {entity} {layer}: {rows:?}");
            }
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
    #[cfg(feature = "integration-tests")]
    pub mod s3;
}

/// A definition of `members` relations of many values, each read with a
/// blank in `within`, beside one value that it answers.
fn blanks(members: usize, within: &str) -> String {
    let mut text = String::from(
        "(claim :n/x :the app.n/x :as natural)\n(claim :k/full* :the app.k/full :as natural)\n",
    );
    let mut body = String::new();
    for at in 0..members {
        text += &format!("(claim :n/b{at}* :the app.n/b{at} :as natural)\n");
        body += &format!(" (?t :n/b{at}* _{within})");
    }
    format!("{text}(assert (?t :k/full* ?x) (?t :n/x ?x{within}){body})")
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
            let count = replica.rows("(select (n:1 :k/full* (count ?x)))").await?;
            assert_eq!(count, ["(n:1 :k/full* 1)"], "{said}");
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
            "(claim :d/r{at}* :the app.d/r{at} :as natural) (assert (?t :d/r{at}* ?v) (?t :n/b{at}* ?v))",
            "(?t :d/r{at}* _)",
        ),
        (
            "(assert (?t :c/k{at}* {:v ?v}) (?t :n/b{at}* ?v))",
            "(?t :c/k{at}* _)",
        ),
        // A blank entity, beside a blank and beside a constant.
        ("", "(_ :n/b{at}* _)"),
        ("", "(_ :n/b{at}* 1)"),
        (
            "(claim :n/o{at} :the app.n/o{at} :as natural)",
            "(_ :n/o{at} _)",
        ),
        (
            "(assert (?t :c/k{at}* {:v ?v}) (?t :n/b{at}* ?v))",
            "(_ :c/k{at}* _)",
        ),
    ] {
        let mut text = String::from(
            "(claim :n/x :the app.n/x :as natural)\n(claim :k/full* :the app.k/full :as natural)\n",
        );
        let mut body = String::new();
        for at in 0..members {
            let at = at.to_string();
            text += &format!("(claim :n/b{at}* :the app.n/b{at} :as natural)\n");
            text += &declared.replace("{at}", &at);
            body += &member.replace("{at}", &at);
        }
        let mut replica = Replica::open(&format!(
            "{text}(assert (?t :k/full* ?x) (?t :n/x ?x) {body})"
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
(claim :n/seen* :the app.n/seen :as natural)
(effect (?t :k/full* ?x) @name :app/seen (assert (?t :n/seen* ?x)))",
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
