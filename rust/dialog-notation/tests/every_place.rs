//! A read binding each layer answers what a definition deduces in every
//! layer it lies in, where its members are written `:in _`: a fact two
//! layers hold, or a value deduced in several ways, places the deduction
//! once for each, however many definitions it is read through (#1298). A
//! read naming no layer answers it once.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A branch with the layers `memory:a` and `memory:b`, holding `text`.
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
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
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(self.stack.transaction(), &checked, &self.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&mut self.analyzer.clone(), select);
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
        let checked = check(&mut self.analyzer.clone(), select);
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        Ok(answers.forms.iter().map(|form| form.left_out.len()).sum())
    }

    /// `select`, kept current.
    fn keep(&self, select: &str) -> Result<Standing> {
        let query = check(&mut self.analyzer.clone(), select)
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

/// Generated definitions, each over those before it, with facts written to
/// and taken from three layers: each definition answers a value in exactly
/// the layers the facts say it can be deduced in, asked anew and kept
/// current. A deduction read from two layers lies in neither.
#[dialog_common::test]
async fn it_answers_as_the_facts_say_over_generated_definitions() -> Result<()> {
    let mut random = Random(0x1298_0a5e);
    let mut answered = 0;
    for program in 0..40 {
        let mut rules = Vec::new();
        for (head, read) in [
            ("h/i*", &["n/u*", "n/w*"][..]),
            ("h/j*", &["n/u*", "h/i*", "h/i*"][..]),
            ("h/k*", &["n/w*", "h/i*", "h/j*", "h/j*"][..]),
        ] {
            for _ in 0..1 + random.below(2) {
                let mut some = |least: usize| -> Vec<&'static str> {
                    (0..least + random.below(2))
                        .map(|_| read[random.below(read.len())])
                        .collect()
                };
                rules.push(Rule {
                    head,
                    value: some(1),
                    beside: some(0),
                });
            }
        }
        let text: Vec<String> = rules.iter().map(Rule::text).collect();
        let text = text.join("\n");
        let mut replica = Replica::open(&format!("{CLAIMS}\n{text}\n{PLACED}")).await?;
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
            for rule in &rules {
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
                let said = format!("{relation}, program {program}, after {written:?} over\n{text}");
                assert_eq!(replica.rows(&each(relation)).await?, expected, "{said}");
                if let Some(rows) = standing.poll(&replica.operator).await? {
                    *held = rows.iter().map(ToString::to_string).collect();
                    held.sort();
                }
                assert_eq!(*held, expected, "kept: {said}");
            }
        }
    }
    assert!(answered > 700, "{answered} rows were compared");
    Ok(())
}
