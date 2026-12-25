//! Generated programs whose rules conclude and read a relation and the
//! entry under its name, compared with an evaluator of their own.
//!
//! The evaluator keeps one fact for the two names, so it cannot make the
//! mistake the engine could: it computes the well-founded model of the
//! rules the engine keeps, which for a program with no cycle through an
//! `unless` is the one meaning it has.

use std::collections::BTreeSet;

use super::*;

/// The keys of the collection `l`.
const KEYS: [&str; 2] = ["title", "note"];

/// What a rule concludes or reads. Each has its value in `v`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Named {
    /// A relation, by its own name.
    Relation(&'static str),
    /// The entry of `l` at a text key.
    Entry(&'static str),
    /// The entries of `l`, or of the stored `s`, the key in `k`.
    Entries(&'static str),
}

impl Named {
    /// The facts of `facts` it reads: the key bound, and the value.
    fn of<'f>(self, facts: &'f Facts) -> impl Iterator<Item = (Option<&'f str>, &'f str)> {
        facts.iter().filter_map(move |(the, is)| {
            let (domain, name) = the.split_once('/').expect("a relation");
            let read = match self {
                Named::Relation(relation) => (relation == the).then_some(None),
                Named::Entry(key) => (domain == "l" && key == name).then_some(None),
                Named::Entries(of) => (domain == of).then_some(Some(name)),
            };
            read.map(|key| (key, is.as_str()))
        })
    }

    /// It as an attribute premise.
    fn premise(self, value: Json) -> Json {
        match self {
            Named::Relation(the) => attribute(the, "many", value),
            Named::Entry(key) => entry("many", json!(key), value),
            Named::Entries(domain) => {
                let mut premise = entry("many", variable("k"), value);
                premise["assert"]["the"]["domain"] = json!(domain);
                premise
            }
        }
    }

    /// It as a concept premise.
    fn concept(self, value: Json) -> Json {
        let (field, key) = match self {
            Named::Relation(the) => (text(the, "many"), None),
            Named::Entry(key) => (entries("l", "dictionary", "many"), Some(json!(key))),
            Named::Entries(of) => (entries(of, "dictionary", "many"), Some(variable("k"))),
        };
        let mut terms = json!({ "this": variable("this"), "a": value });
        if let Some(key) = key {
            terms["a/key"] = key;
        }
        json!({ "assert": { "with": { "a": field } }, "where": terms })
    }
}

/// The facts of the one entity: a relation and a value.
type Facts = BTreeSet<(String, String)>;

#[derive(Clone, Debug)]
struct Rule {
    head: Named,
    when: Named,
    /// What must hold no fact of the value read.
    unless: Option<Named>,
    /// Whether its reads are of concepts, and not of attributes.
    concepts: bool,
}

impl Rule {
    fn compile(&self) -> Result<DeductiveRule> {
        let mut head = json!({
            "attribute": { "the": "y/w", "as": "text:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("v")
        });
        let collection = json!({ "domain": "l", "keyed": "dictionary" });
        match self.head {
            Named::Relation(the) => head["attribute"]["the"] = json!(the),
            Named::Entry(key) => {
                head["attribute"]["the"] = collection;
                head["key"] = json!({ "text:": key });
            }
            Named::Entries(_) => {
                head["attribute"]["the"] = collection;
                head["key"] = variable("k");
            }
        }
        let read = |named: Named| match self.concepts {
            true => named.concept(variable("v")),
            false => named.premise(variable("v")),
        };
        let mut body = json!({ "deduce": [head], "when": [read(self.when)] });
        if let Some(unless) = self.unless {
            // A read by key is no one premise, which an `unless` takes,
            // but by a concept.
            body["unless"] = json!([match unless {
                Named::Relation(_) => read(unless),
                _ => unless.concept(variable("v")),
            }]);
        }
        let descriptor: DeduceDescriptor = serde_json::from_value(body)?;
        Ok(descriptor.compile()?)
    }

    /// What it derives from `facts`, `absent` holding all that may be.
    fn derives(&self, facts: &Facts, absent: &Facts) -> Facts {
        let holds = |named: Named, value: &str, key: Option<&str>| {
            named.of(absent).any(|(at, is)| {
                // One key variable is shared by the two reads.
                is == value && (at.is_none() || key.is_none() || at == key)
            })
        };
        self.when
            .of(facts)
            .filter(|(key, value)| self.unless.is_none_or(|read| !holds(read, value, *key)))
            .map(|(key, value)| {
                let the = match self.head {
                    Named::Relation(the) => the.to_string(),
                    Named::Entry(key) => format!("l/{key}"),
                    Named::Entries(_) => format!("l/{}", key.expect("a key is read")),
                };
                (the, value.to_string())
            })
            .collect()
    }
}

/// The least model of `rules` over `stored`, what an `unless` tests being
/// held to `absent`.
fn least(rules: &[&Rule], stored: &Facts, absent: &Facts) -> Facts {
    let mut facts = stored.clone();
    loop {
        let before = facts.len();
        for rule in rules {
            facts.extend(rule.derives(&facts, absent));
        }
        if facts.len() == before {
            return facts;
        }
    }
}

/// The facts true and the facts not false in the well-founded model.
fn model(rules: &[&Rule], stored: &Facts) -> (Facts, Facts) {
    let mut holds = stored.clone();
    loop {
        let may = least(rules, stored, &holds);
        let next = least(rules, stored, &may);
        if next == holds {
            return (holds, may);
        }
        holds = next;
    }
}

/// A generator of its own, so that a program is named by its number.
struct Random(u64);

impl Random {
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        of[(self.0 >> 33) as usize % of.len()]
    }
}

fn program(seed: u64) -> Vec<Rule> {
    use Named::*;
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5851);
    let count = random.pick(&[2, 3, 3, 4]);
    (0..count)
        .map(|_| {
            let head = random.pick(&[
                Relation("l/title"),
                Relation("l/note"),
                Entry("title"),
                Entries("l"),
                Relation("y/w"),
            ]);
            let keyed = [Entries("l"), Entries("s")];
            let any = [
                Relation("l/title"),
                Relation("l/note"),
                Relation("y/w"),
                Relation("s/title"),
                Entry("title"),
                Entry("note"),
                Entries("l"),
                Entries("s"),
            ];
            let when = match head {
                Entries(_) => random.pick(&keyed),
                _ => random.pick(&any),
            };
            let unless = random
                .pick(&[false, false, true])
                .then(|| random.pick(&any));
            // A key read under `unless` alone is in no scope.
            let unless =
                unless.filter(|unless| !matches!(unless, Entries(_)) || matches!(when, Entries(_)));
            // One negating what it concludes, under the name it concludes
            // it by, does not compile; under the other name it does.
            let unless = unless.filter(|unless| match (head, unless) {
                (Relation(head), Relation(the)) => head != *the,
                (Entry(_) | Entries(_), Entry(_) | Entries("l")) => false,
                _ => true,
            });
            Rule {
                head,
                when,
                unless,
                concepts: random.pick(&[true, false]),
            }
        })
        .collect()
}

/// The rules `branch` says it sets aside.
pub(super) async fn quarantined<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeSet<Entity>> {
    let read = json!({ "assert": { "with": {
        "q": { "the": "dialog.rule/quarantined", "as": "entity:", "cardinality": "many" }
    } }, "where": { "this": variable("this"), "q": variable("q") } });
    let query = branch.query();
    let rows = query.select(selecting(&read)?);
    let rows = rows.perform(session).try_vec().await?;
    Ok(rows
        .iter()
        .filter_map(|row| match row.get("this") {
            Some(Value::Entity(rule)) => Some(rule.clone()),
            _ => None,
        })
        .collect())
}

/// Every generated program, arriving from a peer in two orders, answers
/// under each name what the evaluator says, and sets no rule aside but one
/// on a cycle through an `unless`.
pub(super) async fn answer_alike<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    seeds: std::ops::Range<u64>,
) -> Result<()> {
    let v = || variable("v");
    let mut reads: Vec<(String, Named, Json)> = Vec::new();
    for named in [
        Named::Relation("l/title"),
        Named::Relation("l/note"),
        Named::Relation("y/w"),
        Named::Entries("l"),
    ] {
        reads.push((format!("{named:?} by a concept"), named, named.concept(v())));
        if let Named::Relation(_) = named {
            reads.push((
                format!("{named:?} by an attribute"),
                named,
                named.premise(v()),
            ));
        }
    }
    for key in KEYS {
        let named = Named::Entry(key);
        reads.push((format!("{named:?} by a concept"), named, named.concept(v())));
    }

    let (mut wrong, mut kept_all, mut lost) = (Vec::new(), 0, 0);
    for seed in seeds {
        let rules = program(seed);
        let compiled = rules
            .iter()
            .map(Rule::compile)
            .collect::<Result<Vec<_>>>()?;
        let given = [
            ("s/title", "one"),
            ("s/note", "two"),
            ("l/note", "three"),
            ("y/w", "four"),
        ];
        let stored: Facts = given.map(|(the, is)| (the.into(), is.into())).into();
        for reversed in [false, true] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            for (the, is) in given {
                assert(&branch, session, &(the, Value::String(is.into()))).await?;
            }
            let mut order: Vec<usize> = (0..rules.len()).collect();
            if reversed {
                order.reverse();
            }
            for at in order {
                let mut changes = Changes::new();
                compiled[at].clone().assert(&mut changes);
                arrive(&branch, session, changes).await?;
            }
            let aside = quarantined(&branch, session).await?;
            let kept: Vec<&Rule> = rules
                .iter()
                .zip(&compiled)
                .filter(|(_, rule)| !aside.contains(&rule.this()))
                .map(|(rule, _)| rule)
                .collect();
            let (holds, may) = model(&kept, &stored);
            let name = format!(
                "{seed}{} {rules:#?}",
                if reversed { " reversed" } else { "" }
            );
            if holds != may {
                wrong.push(format!(
                    "{name}: a cycle through an unless is kept, {aside:?}"
                ));
                continue;
            }
            match aside.is_empty() {
                true => kept_all += 1,
                false => {
                    lost += 1;
                    if rules.iter().all(|rule| rule.unless.is_none()) {
                        wrong.push(format!("{name}: a rule that only adds is set aside"));
                    }
                }
            }
            for (what, named, premise) in &reads {
                let names = bound(premise);
                let query = branch.query();
                let rows = query.select(selecting(premise)?);
                let rows = rows.perform(session).try_vec().await;
                let answer = rows
                    .map(|rows| listed(&rows, &names))
                    .map_err(|e| e.to_string());
                let mut expected: Vec<String> = named
                    .of(&holds)
                    .map(|(key, is)| match key {
                        Some(key) => format!("{key} id:a {is}"),
                        None => format!("id:a {is}"),
                    })
                    .collect();
                expected.sort();
                if answer.as_ref() != Ok(&expected) {
                    wrong.push(format!("{name}: {what}: {answer:?}, expected {expected:?}"));
                }
            }
        }
    }
    assert!(
        kept_all > 0 && lost > 0,
        "{kept_all} kept whole, {lost} not"
    );
    assert!(
        wrong.is_empty(),
        "{} differ, of {kept_all} programs kept whole and {lost} not\n{}",
        wrong.len(),
        wrong.iter().take(6).cloned().collect::<Vec<_>>().join("\n")
    );
    Ok(())
}
