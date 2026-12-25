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
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let query = checked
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

const CLAIMS: &str = "(claim (:n/u* natural) :app.n/u)
(claim (:n/w* natural) :app.n/w)
(claim (:n/one natural) :app.n/one)
(claim (:n/key {text natural}) :app.n.key)
(claim (:h/i* natural) :demo.h/i)
(claim (:h/j* natural) :demo.h/j)
(claim (:h/k* natural) :demo.h/k)
(claim (:h/one natural) :demo.h/one)
(claim (:h/key {text natural}) :demo.h.key)";

/// The relations a definition concludes, each read a row a layer by a
/// concept that says the layer.
const PLACED: &str = "(concept (?t :in/i* {:at ?l :x ?x}) (?t :h/i* ?x :in ?l))
(concept (?t :in/j* {:at ?l :x ?x}) (?t :h/j* ?x :in ?l))
(concept (?t :in/k* {:at ?l :x ?x}) (?t :h/k* ?x :in ?l))";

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

const CHAIN: &str = "(deduce (?t :h/j* ?x) (?t :h/i* ?x :in _))
(deduce (?t :h/k* ?x) (?t :h/j* ?x :in _))";

/// The document of #1298: a value two rules deduce, each in a layer.
#[dialog_common::test]
async fn it_answers_a_value_in_each_layer_it_is_deduced_in() -> Result<()> {
    let rules = format!(
        "(deduce (?t :h/i* ?x) (?t :n/u* ?x :in _))
(deduce (?t :h/i* ?x) (?t :n/w* ?x :in _))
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
        let rules = format!("(deduce (?t :h/i* ?x) (?t {member} :in _))\n{CHAIN}");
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
            "(deduce (?t {head}) (?t :n/one ?x :in _))
(deduce (?t :h/j* ?x) (?t {head} :in _))"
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
    let rules = "(deduce (?t :h/i* ?x) (?t :n/u* ?x :in _) (?t :n/w* ?x :in _))";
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
(claim (:h/n natural) :demo.h/n)
(deduce (?t :h/i* ?x) (?t :n/u* ?x :in _))
(deduce (?t :h/n (count ?x)) (?t :h/i* ?x :in _))
(concept (?t :h/top {{:x (max ?x)}}) (?t :h/i* ?x :in _))"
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
        format!("(deduce (?t :{} ?x) {})", self.head, body.join(" "))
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
    let mut text = format!("{CLAIMS}\n(claim (:n/next* entity) :app.n/next)");
    for way in 0..4 {
        for kind in ["i", "j", "k"] {
            text += &format!("\n(claim (:h/{kind}{way}* natural) :demo.h/{kind}{way})");
        }
        let mut body = [
            "(?t :n/next* ?u :in _)",
            &format!("(?u :h/i{way}* ?x :in _)"),
        ];
        if way % 2 == 1 {
            body.reverse();
        }
        let mut rules = [
            format!("(deduce (?t :h/i{way}* ?x) (?t :n/u* ?x :in _))"),
            format!("(deduce (?t :h/i{way}* ?x) {})", body.join(" ")),
        ];
        if way >= 2 {
            rules.reverse();
        }
        text += &format!(
            "\n{}
(deduce (?t :h/j{way}* ?x) (?t :h/i{way}* ?x :in _))
(deduce (?t :h/k{way}* ?x) (?t :h/j{way}* ?x :in _))
(concept (?t :in/j{way}* {{:at ?l :x ?x}}) (?t :h/j{way}* ?x :in ?l))
(concept (?t :in/k{way}* {{:at ?l :x ?x}}) (?t :h/k{way}* ?x :in ?l))",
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
            text += &format!("(claim (:n/m{at}{star} natural) :app.n/m{at})\n");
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
(claim (:n/seen* natural) :app.n/seen)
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
        "(claim (:n/u* natural) :app.n/u)\n(concept (?t :d/c0* {:x ?x :y ?y}) (?t :n/u* ?x :in _) (?t :n/u* ?y :in _))\n",
    );
    for at in 1..=DEPTH {
        let below = at - 1;
        text += &format!(
            "(concept (?t :d/c{at}* {{:x ?x :y ?y}}) (?t :d/c{below}* {{:x ?x :y ?y}} :in _) (?t :d/c{below}* {{:x ?y :y ?x}} :in _))\n"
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
(claim (:n/raw float) :app.n/one)
(deduce (?t :h/i* ?v) (w:1 :n/w* ?v :in _) (?t :n/one ?v :in _))
(deduce (?t :h/j* ?v) (?t :n/one ?v :in _) (w:1 :n/w* ?v :in _))
(deduce (?t :h/k* ?v) (?t :n/one ?v :in _))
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
/// Every order of `parts`.
fn orders<'a>(parts: &[&'a str]) -> Vec<Vec<&'a str>> {
    if parts.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for at in 0..parts.len() {
        let mut rest = parts.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first);
            all.push(order);
        }
    }
    all
}

/// Definitions whose members are all written `:in _`, over a link in the
/// session, a natural in `memory:a`, one in the session and one in the
/// primary, beside facts that name a layer.
const PINNED: &str = "(claim (:g/link* entity) :app.g/link)
(claim (:g/a* natural) :app.g/a)
(claim (:g/s* natural) :app.g/s)
(claim (:g/f* natural) :app.g/f)
(claim (:g/m* natural) :app.g/m)
(claim (:g/pick entity) :app.g/pick)
(claim (:d/link* entity) :demo.d/link)
(claim (:d/s* natural) :demo.d/s)
(claim (:d/f* natural) :demo.d/f)
(claim (:d/m* natural) :demo.d/m)
(claim (:d/both* natural) :demo.d/both)
(deduce (?x :d/link* ?y) (?x :g/link* ?y :in _))
(deduce (?x :d/s* ?v) (?x :g/s* ?v :in _))
(deduce (?x :d/f* ?v) (?x :g/f* ?v :in _))
(deduce (?x :d/m* ?v) (?x :g/m* ?v :in _))
(deduce (?x :d/both* ?v) (?x :d/link* ?y) (?y :g/a* ?v))";

const PINNED_FACTS: &str = "(assert (e:4 :g/link* e:0 :in :session))
(assert (e:0 :g/a* 4))
(assert (e:4 :g/s* 5 :in :session))
(assert (e:4 :g/f* 9 :in memory:a))
(assert (e:4 :g/m* 6))
(assert (e:4 :g/pick :memory))";

/// A body, by its premises, that shares the layer `?l`: whether it answers a
/// row, asked as a select, as a concept and as a deduction, in every order of
/// its premises, live and anew.
async fn answers(parts: &[&str], rows: bool) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    for order in orders(parts) {
        let body = order.join(" ");
        let mut replica = Replica::open(&format!(
            "{PINNED}\n(claim (:o/seen* natural) :demo.o/seen)\n(concept (?x :o/held* {{:v ?v}}) {body})\n(deduce (?x :o/seen* ?v) {body})"
        ))
        .await?;
        let selects = [
            format!("(select {body})"),
            format!("(select {})", body.replace("(?x", "(e:4")),
            "(select (?x :o/held* {:v ?v}))".to_string(),
            "(select (?x :o/seen* ?v))".to_string(),
        ];
        let mut kept = Vec::new();
        for select in &selects {
            let mut standing = replica.keep(select)?;
            standing.poll(&replica.operator).await?;
            kept.push((standing, false));
        }
        for fact in PINNED_FACTS.lines() {
            replica.write(fact).await?;
            for (standing, held) in &mut kept {
                if let Some(rows) = standing.poll(&replica.operator).await? {
                    *held = !rows.is_empty();
                }
            }
        }
        for (select, (_, held)) in selects.iter().zip(&kept) {
            let anew = !replica.rows(select).await?.is_empty();
            for (how, answered) in [("anew", anew), ("live", *held)] {
                if answered != rows {
                    wrong.push(format!("{how}: {select} in {body}"));
                }
            }
        }
    }
    Ok(wrong)
}

/// A variable that another premise can bind to a layer is bound, for a
/// definition that reads every layer, whichever premise runs first: the
/// definition holds within the layer named (#1423).
#[dialog_common::test]
async fn it_answers_a_shared_layer_alike_however_a_read_is_written() -> Result<()> {
    let mut wrong = Vec::new();
    for (parts, rows) in [
        (&["(?x :g/pick ?l)", "(?x :d/f* ?v :in ?l)"][..], true),
        (&["(?x :d/link* ?y :in ?l)", "(?y :g/a* ?v :in ?l)"], true),
        (&["(?x :d/s* ?v :in ?l)", "(?x :g/f* ?w :in ?l)"], true),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/f* ?w :in ?l)",
                "(?y :g/a* ?v :in ?l)",
            ],
            true,
        ),
    ] {
        wrong.extend(answers(parts, rows).await?);
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A read that shares a layer, as the first a replica makes: it holds
/// nothing of the tree but the head, so whether the definition holds within
/// every layer is known only once its rules are fetched, which the plan
/// waits for.
///
/// Native only, since its peers sync through a local S3 server; the same
/// reads over a replica that holds its tree are covered on the web by
/// `it_answers_a_shared_layer_alike_however_a_read_is_written`.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[dialog_common::test]
async fn it_answers_a_shared_layer_on_a_replica_that_holds_no_rule(
    s3: dialog_remote_s3::helpers::S3Address,
) -> Result<()> {
    let (operator, branch, subject) = support::s3::joined(&s3, None).await?;
    let text = format!("{PINNED}\n(assert (e:4 :g/f* 9 :in memory:a))");
    let first = Replica::over(operator, branch, &text).await?;
    synced(&first).await?;
    for body in orders(&["(?x :g/f* ?w :in ?l)", "(?x :d/f* ?v :in ?l)"]) {
        let select = format!("(select {})", body.join(" "));
        for live in [false, true] {
            let (operator, branch, _) = support::s3::joined(&s3, Some(subject.clone())).await?;
            branch
                .pull(Download::QueriedRanges)
                .perform(&operator)
                .await?;
            let cold = Replica {
                stack: branch.stack().perform(&operator).await?,
                operator,
                branch,
                analyzer: first.analyzer.clone(),
            };
            cold.stack
                .sync(Download::QueriedRanges)
                .perform(&cold.operator)
                .await?;
            let rows = if live {
                let mut kept = cold.keep(&select)?;
                let rows = kept.poll(&cold.operator).await?.context("it answers")?;
                rows.len()
            } else {
                cold.rows(&select).await?.len()
            };
            assert_eq!(rows, 1, "{select}, live {live}");
        }
    }
    Ok(())
}

/// A standing read that shares a layer follows the rules of the relation it
/// reads: one that holds within every layer comes beside one that does not,
/// and goes again.
#[dialog_common::test]
async fn it_follows_the_rules_of_a_relation_read_in_a_shared_layer() -> Result<()> {
    let every = "(deduce (?x :d/f* ?v) (?x :g/f* ?v :in _))";
    let other = "(deduce (?x :d/f* ?v) (?x :g/m* ?v))";
    let mut replica = Replica::open(&PINNED.replace(every, other)).await?;
    let selects: Vec<String> = orders(&["(?x :g/f* ?w :in ?l)", "(?x :d/f* ?v :in ?l)"])
        .iter()
        .map(|body| format!("(select {})", body.join(" ")))
        .collect();
    let mut kept = Vec::new();
    for select in &selects {
        let mut standing = replica.keep(select)?;
        standing.poll(&replica.operator).await?;
        kept.push((standing, 0));
    }
    replica.write("(assert (e:4 :g/f* 9 :in memory:a))").await?;
    let rule = check(&replica.analyzer, every)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .context("a rule")?;
    for (write, rows) in [
        ("nothing", 0),
        ("the rule", 1),
        ("its end", 0),
        ("it again", 1),
    ] {
        match write {
            "nothing" => {}
            "its end" => {
                replica
                    .branch
                    .transact(|transaction| {
                        let staged = transaction.retract(rule.clone());
                        async move { Ok::<_, CommitError>(staged) }
                    })
                    .perform(&replica.operator)
                    .await?;
                replica.branch.refresh(&replica.operator).await?;
            }
            _ => replica.write(every).await?,
        }
        for (select, (standing, held)) in selects.iter().zip(&mut kept) {
            if let Some(rows) = standing.poll(&replica.operator).await? {
                *held = rows.len();
            }
            assert_eq!(*held, rows, "live, after {write}: {select}");
            assert_eq!(
                replica.rows(select).await?.len(),
                rows,
                "after {write}: {select}"
            );
        }
    }
    Ok(())
}

/// A member written `_` in a shared layer answers as it does in that layer
/// written out: a fact each where the select answers that member's facts,
/// and a row once, however many values it meets, where it does not.
#[dialog_common::test]
async fn it_answers_once_what_a_blank_meets_twice_in_a_shared_layer() -> Result<()> {
    let mut replica = Replica::open(PINNED).await?;
    for fact in [":g/f* 9", ":g/f* 10", ":g/m* 6"] {
        let write = format!("(assert (e:4 {fact} :in memory:a))");
        replica.write(&write).await?;
    }
    for parts in [
        ["(?x :g/m* ?w :in ?l)", "(?x :d/f* _ :in ?l)"],
        ["(?x :d/m* ?w :in ?l)", "(?x :g/f* _ :in ?l)"],
        ["(?x :d/m* ?w :in ?l)", "(?x :d/f* _ :in ?l)"],
    ] {
        for body in orders(&parts) {
            let select = format!("(select {})", body.join(" "));
            let named = replica
                .rows(&select.replace(":in ?l", ":in memory:a"))
                .await?;
            assert_eq!(replica.rows(&select).await?, named, "{select}");
            let facts = if body[0].contains('_') { 2 } else { 1 };
            assert_eq!(named.len(), facts, "{select}: {named:?}");
        }
    }
    Ok(())
}

/// Definitions that read every layer and share one nothing else binds are
/// placed by all the layers they were read from: in the one they have in
/// common, or left out (#1423, the maintainer to confirm).
#[dialog_common::test]
async fn it_places_definitions_that_share_a_layer_by_all_they_read() -> Result<()> {
    let mut wrong = Vec::new();
    for (parts, rows) in [
        (
            &["(?x :d/link* ?y :in ?l)", "(?x :d/s* ?v :in ?l)"][..],
            true,
        ),
        (&["(?x :d/link* ?y :in ?l)", "(?x :d/m* ?v :in ?l)"], true),
        (&["(?x :d/link* ?y :in ?l)", "(?x :d/f* ?v :in ?l)"], false),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/s* ?v :in ?l)",
                "(?x :d/m* ?w :in ?l)",
            ],
            true,
        ),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/s* ?v :in ?l)",
                "(?x :d/f* ?w :in ?l)",
            ],
            false,
        ),
    ] {
        wrong.extend(answers(parts, rows).await?);
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// The definition of #1423, its subject named and not, in a layer free and
/// named: it lies in the primary, where the fact beside the link does.
#[dialog_common::test]
async fn it_answers_a_definition_in_a_free_layer_its_subject_named_or_not() -> Result<()> {
    let mut replica = Replica::open(PINNED).await?;
    replica.write(PINNED_FACTS).await?;
    for subject in ["?x", "e:4"] {
        for (layer, rows) in [("?l", 1), (":memory", 1), ("_", 1), (":session", 0)] {
            let select = format!("(select ({subject} :d/both* ?v :in {layer}))");
            assert_eq!(replica.rows(&select).await?.len(), rows, "{select}");
        }
        let select = format!("(select ({subject} :d/link* ?y :in memory:none))");
        assert_eq!(replica.rows(&select).await?.len(), 1, "{select}");
    }
    Ok(())
}

/// Every order of a body that shares a layer answers alike where it also asks
/// about the layer under `unless` or as an optional field, where two of its
/// variables are made equal, and where a fact of a layer beats a definition
/// that holds in every one (#1423).
#[dialog_common::test]
async fn it_answers_alike_what_only_asks_about_a_shared_layer() -> Result<()> {
    let facts = format!(
        "{PINNED_FACTS}\n(assert (e:4 :g/no 1 :in memory:a))\n(assert (e:4 :g/yes 1 :in :session))\n(assert (e:4 :g/base 3 :in memory:a))\n(assert (e:4 :g/one 8 :in memory:a))"
    );
    let schema = format!(
        "{PINNED}\n(claim (:g/no natural) :app.g/no)\n(claim (:g/yes natural) :app.g/yes)\n(claim (:g/base natural) :app.g/base)\n(claim (:g/one natural) :app.g/one)\n(claim (:o/seen* natural) :demo.o/seen)\n(deduce (?x :g/one ?v) (?x :g/base ?v :in _))"
    );
    let mut wrong = Vec::new();
    for (parts, counted) in [
        // `memory:a` holds the fact and `:g/no`.
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :g/f* ?v :in ?l)",
                "(unless (?x :g/no _ :in ?l))",
            ][..],
            0,
        ),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :g/f* ?v :in ?l)",
                "(unless (?x :g/yes _ :in ?l))",
            ],
            1,
        ),
        // Placed by the session, where `:g/yes` is.
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/s* ?v :in ?l)",
                "(unless (?x :g/yes _ :in ?l))",
            ],
            0,
        ),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/s* ?v :in ?l)",
                "(unless (?x :g/no _ :in ?l))",
            ],
            1,
        ),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :g/f* ?v :in ?m)",
                "(?l = ?m)",
            ],
            1,
        ),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/s* ?v :in ?m)",
                "(?l = ?m)",
            ],
            1,
        ),
        (&["(?x :d/f* ?v :in ?l)", "(?l = :session)"], 1),
        (&["(?x :g/one ?v :in memory:a)", "(?v = 3)"], 0),
        (&["(?x :g/one ?v :in :session)", "(?v = 3)"], 1),
        // The fact 8 of `memory:a` beats the definition's 3 there, and
        // nowhere else.
        (
            &["(?x :g/f* ?w :in ?l)", "(?x :g/one ?v :in ?l)", "(?v = 3)"],
            0,
        ),
        (&["(?x :g/f* ?w :in ?l)", "(?x :g/one ?v :in ?l)"], 1),
        (
            &["(?x :g/s* ?w :in ?l)", "(?x :g/one ?v :in ?l)", "(?v = 3)"],
            1,
        ),
    ] {
        for order in orders(parts) {
            let body = order.join(" ");
            let mut replica =
                Replica::open(&format!("{schema}\n(deduce (?x :o/seen* ?v) {body})")).await?;
            let mut kept = Vec::new();
            let mut selects = vec![
                "(select (?x :o/seen* ?v))".to_string(),
                format!("(select (?x :o/seen* ?v) {body})"),
            ];
            // A select is of what its first form says.
            if order[0].starts_with("(?x") {
                selects.push(format!("(select {body})"));
            }
            for select in &selects {
                let mut standing = replica.keep(select)?;
                standing.poll(&replica.operator).await?;
                kept.push((standing, 0));
            }
            for fact in facts.lines() {
                replica.write(fact).await?;
                for (standing, held) in &mut kept {
                    if let Some(rows) = standing.poll(&replica.operator).await? {
                        *held = rows.len();
                    }
                }
            }
            for (select, (_, live)) in selects.iter().zip(&kept) {
                let anew = replica.rows(select).await?.len();
                if (anew, *live) != (counted, counted) {
                    wrong.push(format!("{anew} anew, {live} live, not {counted}: {select}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// What such a body left out is said, a fold over it takes a row once, and
/// the filesystem answers as memory does (#1423).
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_counts_and_reports_a_shared_layer_on_the_filesystem() -> Result<()> {
    let mut wrong = Vec::new();
    for (parts, count, left_out) in [
        (
            &["(?x :d/link* ?y :in ?l)", "(?x :d/s* ?v :in ?l)"][..],
            1,
            0,
        ),
        (&["(?x :d/link* ?y :in ?l)", "(?x :g/f* ?v :in ?l)"], 1, 0),
        (&["(?x :d/link* ?y :in ?l)", "(?x :d/f* ?v :in ?l)"], 0, 2),
        (
            &[
                "(?x :d/link* ?y :in ?l)",
                "(?x :d/f* ?v :in ?l)",
                "(?x :g/m* ?w :in ?l)",
            ],
            1,
            0,
        ),
        (
            &["(?x :d/twice* ?v :in ?l)", "(?x :d/link* ?y :in ?l)"],
            1,
            0,
        ),
        (&["(?x :d/twice* ?v :in ?l)", "(?x :g/s* ?w :in ?l)"], 1, 0),
    ] {
        for order in orders(parts) {
            let body = order.join(" ");
            let root = tempfile::tempdir()?;
            let (operator, branch) = support::filesystem::branch(root.path()).await?;
            let mut replica = Replica::over(
                operator,
                branch,
                &format!(
                    "{PINNED}
(claim (:d/twice* natural) :demo.d/twice)
(claim (:o/count natural) :demo.o/count)
(deduce (?x :d/twice* ?v) (?x :g/s* ?v :in _))
(deduce (?x :d/twice* ?v) (?x :d/s* ?v :in _))
(deduce (?x :o/count (count ?v)) {body})"
                ),
            )
            .await?;
            replica.write(PINNED_FACTS).await?;
            let rows = replica.rows(&format!("(select {body})")).await?;
            let said = replica.left_out(&format!("(select {body})")).await?;
            let counted = replica.rows("(select (e:4 :o/count ?n))").await?;
            let folded = match count {
                0 => Vec::new(),
                _ => vec![format!("(e:4 :o/count {count})")],
            };
            if (rows.len(), said, &counted) != (count, left_out, &folded) {
                wrong.push(format!("{} rows, {said} left out: {body}", rows.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An optional field asked in a shared layer holds what the layer settled
/// holds, or nothing, in every order (#1423).
#[dialog_common::test]
async fn it_reads_an_optional_field_in_a_shared_layer() -> Result<()> {
    let mut wrong = Vec::new();
    for (read, relation, held) in [
        ("(?x :g/f* ?w :in ?l)", ":g/no", true),
        ("(?x :g/f* ?w :in ?l)", ":g/yes", false),
        ("(?x :d/s* ?w :in ?l)", ":g/no", false),
        ("(?x :d/s* ?w :in ?l)", ":g/yes", true),
    ] {
        let field = format!("(?x {relation} (option ?v) :in ?l)");
        for order in orders(&["(?x :d/link* ?y :in ?l)", read, &field]) {
            let body = order.join(" ");
            let mut replica = Replica::open(&format!(
                "{PINNED}
(claim (:g/no natural) :app.g/no)
(claim (:g/yes natural) :app.g/yes)
(concept (?x :o/held* {{:w ?w :v (option ?v)}}) {body})"
            ))
            .await?;
            replica
                .write(&format!(
                    "{PINNED_FACTS}
(assert (e:4 :g/no 1 :in memory:a))
(assert (e:4 :g/yes 1 :in :session))"
                ))
                .await?;
            let rows = replica
                .rows("(select (?x :o/held* {:w ?w :v (option ?v)}))")
                .await?;
            if rows.len() != 1 || rows[0].contains(":v 1") != held {
                wrong.push(format!("{rows:?}, not {held}: {body}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A recursion whose rules share a layer between a definition that reads
/// every layer and a fact answers alike in every order, live and
/// anew, and as one over the facts themselves (#1423).
#[dialog_common::test]
async fn it_answers_a_recursion_that_shares_a_layer_in_every_order() -> Result<()> {
    let writes = [
        "(assert (e:1 :g/link* e:2 :in memory:a))",
        "(assert (e:2 :g/link* e:3 :in memory:a))",
        "(assert (e:2 :g/link* e:4 :in memory:b))",
        "(assert (e:3 :g/link* e:1 :in memory:a))",
        "(assert (e:3 :g/f* 7 :in memory:a))",
        "(assert (e:4 :g/f* 8 :in memory:b))",
        "(assert (e:4 :g/f* 9 :in memory:a))",
        "(retract (e:2 :g/link* e:3 :in memory:a))",
        "(assert (e:2 :g/link* e:3 :in memory:a))",
    ];
    let mut wrong = Vec::new();
    for base in orders(&["(?x :d/f* ?v :in ?l)", "(?x :g/link* _ :in ?l)"]) {
        for step in orders(&[
            "(?x :d/link* ?y :in ?l)",
            "(?x :g/link* ?y :in ?l)",
            "(?y :o/reach* ?v)",
        ]) {
            let mut replica = Replica::open(&format!(
                "{PINNED}
(claim (:o/reach* natural) :demo.o/reach)
(claim (:p/reach* natural) :demo.p/reach)
(deduce (?x :o/reach* ?v) {})
(deduce (?x :o/reach* ?v) {})
(deduce (?x :p/reach* ?v) (?x :g/f* ?v :in ?l) (?x :g/link* _ :in ?l))
(deduce (?x :p/reach* ?v) (?x :g/link* ?y) (?y :p/reach* ?v))",
                base.join(" "),
                step.join(" ")
            ))
            .await?;
            let select = "(select (?x :o/reach* ?v))";
            let mut standing = replica.keep(select)?;
            let mut live = 0;
            for write in writes {
                replica.write(write).await?;
                if let Some(rows) = standing.poll(&replica.operator).await? {
                    live = rows.len();
                }
                let anew = replica.rows(select).await?;
                let facts = replica
                    .rows("(select (?x :p/reach* ?v))")
                    .await?
                    .iter()
                    .map(|row| row.replace(":p/", ":o/"))
                    .collect::<Vec<_>>();
                if anew != facts || live != facts.len() {
                    wrong.push(format!(
                        "{anew:?}, {live} live, not {facts:?} after {write}: {base:?} {step:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

mod support {
    pub mod filesystem;
    #[cfg(feature = "integration-tests")]
    pub mod s3;
}

/// A definition of `members` relations of many values, each read with a
/// blank in `within`, beside one value that it answers.
fn blanks(members: usize, within: &str) -> String {
    let mut text =
        String::from("(claim (:n/x natural) :app.n/x)\n(claim (:k/full* natural) :app.k/full)\n");
    let mut body = String::new();
    for at in 0..members {
        text += &format!("(claim (:n/b{at}* natural) :app.n/b{at})\n");
        body += &format!(" (?t :n/b{at}* _{within})");
    }
    format!("{text}(deduce (?t :k/full* ?x) (?t :n/x ?x{within}){body})")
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
            "(claim (:d/r{at}* natural) :app.d/r{at}) (deduce (?t :d/r{at}* ?v) (?t :n/b{at}* ?v))",
            "(?t :d/r{at}* _)",
        ),
        (
            "(concept (?t :c/k{at}* {:v ?v}) (?t :n/b{at}* ?v))",
            "(?t :c/k{at}* _)",
        ),
        // A blank entity, beside a blank and beside a constant.
        ("", "(_ :n/b{at}* _)"),
        ("", "(_ :n/b{at}* 1)"),
        ("(claim (:n/o{at} natural) :app.n/o{at})", "(_ :n/o{at} _)"),
        (
            "(concept (?t :c/k{at}* {:v ?v}) (?t :n/b{at}* ?v))",
            "(_ :c/k{at}* _)",
        ),
    ] {
        let mut text = String::from(
            "(claim (:n/x natural) :app.n/x)\n(claim (:k/full* natural) :app.k/full)\n",
        );
        let mut body = String::new();
        for at in 0..members {
            let at = at.to_string();
            text += &format!("(claim (:n/b{at}* natural) :app.n/b{at})\n");
            text += &declared.replace("{at}", &at);
            body += &member.replace("{at}", &at);
        }
        let mut replica = Replica::open(&format!(
            "{text}(deduce (?t :k/full* ?x) (?t :n/x ?x) {body})"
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
(claim (:n/seen* natural) :app.n/seen)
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
