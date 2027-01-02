//! A read of one key of a collection, over every entity, elects for each
//! entity the value a read of the whole collection elects there: whatever
//! types the key holds, whichever layers and replicas they were written by,
//! and beside the rules that conclude entries (#1996). The first elects as
//! it scans, the second by a look-up of each row's cell.
//!
//! Under a number type the second drops or repeats an entity where a key
//! holds several numbers (#2114), so there the first is compared with a read
//! of the key by a relation of its name. What a rule concludes for an entry
//! is no fact of that relation, so only where no rule concludes one.

#[path = "support/row.rs"]
mod row;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_notation::syntax_rules::StoredRules;
use dialog_notation::{Analyzer, answer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Operator = Peer<VolatileSpace, Session>;

const CLAIMS: &str = "
(concept :m/f :the xyz.m.f :as {keyword any})
(concept :m/n :the xyz.m.f :as {keyword natural})
(concept :m/t :the xyz.m.f :as {keyword text})
(concept :m/w :the xyz.m.f :as {text any})
(concept :m/key :the xyz.m/key :as text)
(concept :m/from :the xyz.m/from :as any)
(concept :m/k0 :the xyz.m.f/k0 :as natural)
(concept :m/k1 :the xyz.m.f/k1 :as natural)
(concept :m/k2 :the xyz.m.f/k2 :as natural)
(concept :m/none :the xyz.m.f/none :as natural)
";

/// Rules that conclude entries: at a key written out, and at any key.
const RULES: &str = "
(deduce {:when #{(?x :m/from ?v)}
         :assert #{(?x :m/w {\"k1\" ?v})}})
(deduce {:when #{(?x :m/key ?k) (?x :m/from ?v)}
         :assert #{(?x :m/w {?k ?v})}})
";

const LAYERS: [&str; 3] = ["memory:", "memory:kept", "session:"];

/// The values a key may hold beside one another.
fn values() -> Vec<Value> {
    vec![
        Value::UnsignedInt(5),
        Value::UnsignedInt(160),
        Value::SignedInt(-5),
        Value::Float(5.0),
        Value::Float(5.9),
        Value::String("5".into()),
        Value::String("zebra".into()),
        Value::Boolean(true),
        Value::Entity("x:1".parse().expect("an entity")),
    ]
}

/// Numbers in an order each seed fixes.
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % bound
    }
}

/// Facts under a few keys of a few entities, several at one key as peers
/// leave them, in the layers `dice` picks.
fn facts(dice: &mut Dice, count: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    let values = values();
    for _ in 0..count {
        let the = match dice.below(7) {
            0 => "xyz.m/from".to_string(),
            1 => "xyz.m/key".to_string(),
            2..=4 => "xyz.m.f/k1".to_string(),
            _ => format!("xyz.m.f/k{}", dice.below(3)),
        };
        let is = match the.as_str() {
            "xyz.m/key" => Value::String(format!("k{}", dice.below(3))),
            _ => values[dice.below(values.len())].clone(),
        };
        let cardinality = [Cardinality::Many, Cardinality::One][dice.below(2)];
        changes.associate_in(
            LAYERS[dice.below(LAYERS.len())].parse()?,
            the.parse()?,
            format!("x:{}", dice.below(5)).parse()?,
            is,
            cardinality,
        );
    }
    Ok(changes)
}

/// The rows `read` answers.
async fn rows(
    stack: &Stack,
    analyzer: &Analyzer,
    read: &str,
    operator: &Operator,
) -> Result<Vec<String>> {
    let checked = check(analyzer, StoredRules::None, read, operator).await?;
    ensure!(checked.refusals().next().is_none(), "{read} is refused");
    let answers = answer(stack, &checked, operator).await;
    let form = answers.forms.into_iter().next().context("one form")?;
    let answered = form
        .answered
        .map_err(|error| anyhow::anyhow!("{read}: {error:?}"))?;
    let mut rows: Vec<String> = answered.iter().map(row::value).collect();
    rows.sort();
    Ok(rows)
}

async fn declared(branch: &Branch, operator: &Operator) -> Result<Stack> {
    let mut layers = Changes::new();
    LayerDeclaration::new(LAYERS[1].parse()?, LayerType::Branch).assert(&mut layers);
    branch
        .transact(async |transaction| {
            Ok::<_, dialog_repository::CommitError>(transaction.integrate(layers.clone()))
        })
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(branch.stack().perform(operator).await?)
}

#[dialog_common::test]
async fn it_elects_for_one_key_what_the_whole_collection_elects() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let mut differ = Vec::new();
    let mut read = 0;
    let mut joined = 0;
    let mut concluded = 0;
    for seed in 0..24 {
        let mut dice = Dice(seed * 7_919 + 1);
        let repository = test_repo(&operator, &peer).await;
        let upstream = repository.branch("up").open().perform(&operator).await?;
        let mut stacks = Vec::new();
        for name in ["theirs", "ours"] {
            let branch = repository.branch(name).open().perform(&operator).await?;
            branch.set_upstream(&upstream).perform(&operator).await?;
            let stack = declared(&branch, &operator).await?;
            stacks.push(stack);
        }
        let ruled = seed % 2 == 1;
        let mut author = Analyzer::new()?;
        let text = if ruled {
            format!("{CLAIMS}{RULES}")
        } else {
            CLAIMS.to_string()
        };
        let ours = stacks[1].primary();
        let checked = check(&author, ours, &text, &operator).await?;
        ensure!(
            checked.refusals().next().is_none(),
            "refused: {:?}",
            checked.refusals().next()
        );
        apply(&mut author, ours, &checked, &operator).await?;
        // Only the rules conclude entries of this one.
        let mut read_by_rules = Changes::new();
        for (the, of, is) in [
            ("xyz.m/from", "x:said", Value::UnsignedInt(160)),
            ("xyz.m/key", "x:said", Value::String("k2".into())),
        ] {
            read_by_rules.associate(the.parse()?, of.parse()?, is, Cardinality::One);
        }
        stacks[0].assert(read_by_rules).perform(&operator).await?;
        // The upstream is made by the first push to it.
        stacks[0].primary().push().perform(&operator).await?;
        // Two replicas write, and each takes what the other did.
        for _ in 0..2 {
            for stack in &stacks {
                for _ in 0..3 {
                    let facts = facts(&mut dice, 8)?;
                    stack.assert(facts).perform(&operator).await?;
                }
                stack
                    .sync(Download::MinimalRanges)
                    .perform(&operator)
                    .await?;
            }
        }
        for key in ["k1", "k2"] {
            let one = format!("(?x :m/f {{:{key} ?v}})");
            let one = rows(&stacks[1], &author, &one, &operator).await?;
            concluded += one.iter().filter(|row| row.contains("x:said")).count();
        }
        // Two entries joined are read side by side, each in the order of its
        // entities: one out of order would lose rows.
        for claim in ["f", "n", "w"] {
            for within in ["", " :in _"] {
                let keys = match claim {
                    "w" => ["\"k1\"", "\"k2\""],
                    _ => [":k1", ":k2"],
                };
                let mut held: Vec<BTreeMap<String, usize>> = Vec::new();
                for key in keys {
                    let one = format!("(?x :m/{claim} {{{key} ?v}}{within})");
                    let mut each = BTreeMap::new();
                    // Two layers that hold one value are one row of the two
                    // joined, and `5.0` is the number `5` is.
                    let told = rows(&stacks[1], &author, &one, &operator).await?;
                    let told: BTreeSet<String> =
                        told.iter().map(|row| row.replace("5.0", "5")).collect();
                    for row in told {
                        let of = row.split(' ').next().unwrap_or_default().to_string();
                        *each.entry(of).or_default() += 1;
                    }
                    held.push(each);
                }
                let both = held[0]
                    .iter()
                    .map(|(of, n)| n * held[1].get(of).unwrap_or(&0));
                let both: usize = both.sum();
                let [one, other] = keys;
                let join = format!(
                    "(query (deduce (my:row :my/row* [?x ?v ?w])) (?x :m/{claim} {{{one} ?v}}{within}) (?x :m/{claim} {{{other} ?w}}{within}))"
                );
                let found = rows(&stacks[1], &author, &join, &operator).await?.len();
                joined += found;
                if found != both {
                    differ.push(format!("seed {seed} {join}: {found} rows, expected {both}"));
                }
            }
        }
        for within in ["", " :in _", " :in memory:kept", " :in session:", " :in ?l"] {
            for claim in ["f", "n", "t", "w"] {
                let whole = format!("(?x :m/{claim} {{?k ?v}}{within})");
                let whole = rows(&stacks[1], &author, &whole, &operator).await?;
                for key in ["k0", "k1", "k2", "none"] {
                    // A text names an entry of its own, no keyword does.
                    let key = match claim {
                        "w" => format!("\"{key}\""),
                        _ => format!(":{key}"),
                    };
                    let one = format!("(?x :m/{claim} {{{key} ?v}}{within})");
                    let one = rows(&stacks[1], &author, &one, &operator).await?;
                    let name = key.trim_matches([':', '"']);
                    let of = if claim == "n" {
                        if ruled {
                            continue;
                        }
                        let named = format!("(?x :m/{name} ?v{within})");
                        let named = rows(&stacks[1], &author, &named, &operator).await?;
                        let (from, to) = (format!(":m/{name} "), format!(":m/n {{\"{name}\" "));
                        let entries = named.iter().map(|row| {
                            let row = row.replace(&from, &to);
                            format!("{}}})", row.trim_end_matches(')'))
                        });
                        // Equal in two layers, an entry asked for by its key is said
                        // once.
                        let mut entries: Vec<String> = entries.collect();
                        entries.dedup();
                        entries
                    } else {
                        // A row says its key as a text, however it was asked for.
                        let at = format!("{{\"{name}\" ");
                        let of = whole.iter().filter(|row| row.contains(&at));
                        of.cloned().collect::<Vec<_>>()
                    };
                    read += one.len();
                    if one != of {
                        differ.push(format!(
                            "seed {seed} {claim} {key}{within}: {one:?}, expected {of:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(differ.is_empty(), "{} differ: {differ:#?}", differ.len());
    assert_eq!(
        concluded,
        12 * 2,
        "the rules conclude entries the reads see"
    );
    assert!(read > 1_000, "{read} rows are read");
    assert!(joined > 200, "{joined} rows are joined");
    Ok(())
}
