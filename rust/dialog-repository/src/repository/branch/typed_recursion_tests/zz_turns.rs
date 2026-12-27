use super::remote::Shared;
use super::*;
use crate::helpers::Counting;
use dialog_corpus::Cardinality;
use dialog_query::ZZ_TURNS;
use dialog_query::concept::query::growth::Limits;
use serde_json::{Value as Json, json};
use std::io::Write as _;
use std::sync::atomic::Ordering as At;

struct Dice(u64);
impl Dice {
    fn roll(&mut self, of: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        ((z ^ (z >> 31)) % of as u64) as usize
    }
    fn shuffle<T>(&mut self, of: &mut [T]) {
        for at in (1..of.len()).rev() {
            of.swap(at, self.roll(at + 1));
        }
    }
}

#[derive(Clone, Debug)]
enum Part {
    /// relation, of, is
    Link(usize, usize, usize),
    /// recursion's relation (false: n/count, true: the other), of
    Own(bool, usize),
    /// count of occurrence `at` below
    Below(usize, u128),
    /// a link to a thing named
    Named(usize, usize),
    /// no link
    Unless(usize, usize),
}

#[derive(Clone, Debug)]
struct Body {
    parts: Vec<Part>,
    owns: usize,
    other: bool,
    fan: Vec<usize>,
}

const RELATIONS: usize = 6;

fn body(dice: &mut Dice) -> Body {
    let owns = 1 + dice.roll(3);
    let links = 2 + dice.roll(4);
    let vars = 2 + dice.roll(4);
    let mut parts = Vec::new();
    let mut other = false;
    parts.push(Part::Own(false, 0));
    parts.push(Part::Below(0, 1 + dice.roll(3) as u128));
    // a tree over the variables, then more links
    for var in 1..=vars {
        let from = dice.roll(var);
        let the = dice.roll(RELATIONS - 1);
        parts.push(match dice.roll(3) {
            0 => Part::Link(the, var, from),
            _ => Part::Link(the, from, var),
        });
    }
    for _ in vars..links {
        parts.push(Part::Link(
            dice.roll(RELATIONS - 1),
            dice.roll(vars + 1),
            dice.roll(vars + 1),
        ));
    }
    for at in 1..owns {
        let own = dice.roll(2) == 0;
        other |= own;
        parts.push(Part::Own(own, dice.roll(vars + 1)));
        if dice.roll(2) == 0 {
            parts.push(Part::Below(at, 1 + dice.roll(2) as u128));
        }
    }
    if dice.roll(4) == 0 {
        parts.push(Part::Named(dice.roll(RELATIONS - 1), dice.roll(vars + 1)));
    }
    if dice.roll(4) == 0 {
        parts.push(Part::Unless(dice.roll(RELATIONS - 1), dice.roll(vars + 1)));
    }
    let fan = (0..RELATIONS).map(|_| [1, 1, 2, 4][dice.roll(4)]).collect();
    Body {
        parts,
        owns,
        other,
        fan,
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}
fn read(the: &str, of: Json, is: Json) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": of, "is": is } })
}

struct Names {
    relations: Vec<String>,
    other: String,
    vars: Vec<String>,
    counts: Vec<String>,
}

fn names(dice: &mut Dice) -> Names {
    let mut letters: Vec<String> = "abcdefgh"
        .chars()
        .map(|c| format!("{}/{c}", ["b", "n", "s"][c as usize % 3]))
        .collect();
    dice.shuffle(&mut letters);
    let mut vars: Vec<String> = "abcdefghijklmn".chars().map(String::from).collect();
    dice.shuffle(&mut vars);
    let counts = vars.split_off(9);
    Names {
        other: letters.pop().unwrap(),
        relations: letters,
        vars,
        counts,
    }
}

fn rule(head: &str, a: &str, n: &str, when: Vec<Json>, unless: Vec<Json>) -> Result<DeductiveRule> {
    let mut rule = json!({
        "deduce": [{ "attribute": { "the": head, "cardinality": "many" }, "of": var(a), "is": var(n) }],
        "when": when });
    if !unless.is_empty() {
        rule["unless"] = json!(unless);
    }
    let rule: DeduceDescriptor = serde_json::from_value(rule)?;
    Ok(rule.compile()?)
}

/// The rule of `body` as `names` call it, its premises shuffled.
fn written(body: &Body, names: &Names, dice: &mut Dice) -> Result<DeductiveRule> {
    let v = |at: usize| var(&names.vars[at]);
    let mut own = 0;
    let mut when = vec![json!({ "assert": "math/sum",
        "where": { "of": var(&names.counts[0]), "with": { "natural:": 1 }, "is": var("zz") } })];
    let mut unless = Vec::new();
    for part in &body.parts {
        match part {
            Part::Link(the, of, is) => when.push(read(&names.relations[*the], v(*of), v(*is))),
            Part::Own(other, of) => {
                let the = if *other {
                    names.other.as_str()
                } else {
                    "n/count"
                };
                when.push(read(the, v(*of), var(&names.counts[own])));
                own += 1;
            }
            Part::Below(at, most) => when.push(json!({ "assert": "<", "where": {
                "of": var(&names.counts[*at]), "with": { "natural:": most } } })),
            Part::Named(the, of) => when.push(read(
                &names.relations[*the],
                v(*of),
                json!({ "entity:": "e:1" }),
            )),
            Part::Unless(the, of) => unless.push(read(
                &names.relations[*the],
                v(*of),
                json!({ "entity:": "e:2" }),
            )),
        }
    }
    dice.shuffle(&mut when);
    rule("n/count", &names.vars[0], "zz", when, unless)
}

fn asking() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "x": { "the": "n/count", "cardinality": "many" } } }),
        )?,
        terms,
    })
}
fn told(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut rows: Vec<_> = rows
        .iter()
        .map(|row| format!("{} {:?}", row.entity(), row.source().value_of("x")))
        .collect();
    rows.sort();
    rows
}

fn env(name: &str, or: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|it| it.parse().ok())
        .unwrap_or(or)
}

/// ZZ_FROM, ZZ_TO: bodies. ZZ_NAMES each. ZZ_COLD: count trips on cold replicas.
/// ZZ_JOINED: limit. ZZ_OUT: file.
#[dialog_common::test]
async fn zz_random() -> Result<()> {
    let cold = env("ZZ_COLD", 0) == 1;
    let joined = env("ZZ_JOINED", 0) as usize;
    let _limits = (joined > 0).then(|| {
        Limits {
            joined,
            ..Limits::RELEASED
        }
        .set()
    });
    let filler = env("ZZ_FILLER", 0) as usize;
    let things = env("ZZ_THINGS", 12) as usize;
    let mut out = std::fs::File::create(std::env::var("ZZ_OUT")?)?;
    for at in env("ZZ_FROM", 0)..env("ZZ_TO", 10) {
        let mut dice = Dice(at * 7919 + 13);
        let body = body(&mut dice);
        // facts by number, the same under every naming
        let mut facts = Vec::new();
        for the in 0..RELATIONS {
            for of in 0..things {
                for _ in 0..dice.roll(body.fan[the] * 2 + 1) {
                    facts.push((the, format!("e:{of}"), format!("e:{}", dice.roll(things))));
                }
            }
            for of in 0..filler {
                facts.push((the, format!("f:{of}"), format!("f:{}", dice.roll(filler))));
            }
        }
        if env("ZZ_SAME", 0) == 1 {
            let one: Vec<_> = facts.iter().filter(|fact| fact.0 == 0).cloned().collect();
            facts = (0..RELATIONS)
                .flat_map(|the| {
                    one.iter()
                        .map(move |(_, of, is)| (the, of.clone(), is.clone()))
                })
                .collect();
        }
        let starts = 1 + dice.roll(3);
        for naming in 0..env("ZZ_NAMES", 6) {
            let mut names = names(&mut dice);
            // ZZ_VARY bits: 1 relations, 2 variables, 4 written order, 8 arrival
            let vary = env("ZZ_VARY", 15);
            let fixed = self::names(&mut Dice(at));
            if vary & 1 == 0 {
                names.relations = fixed.relations;
                names.other = fixed.other;
            }
            if vary & 2 == 0 {
                names.vars = fixed.vars;
                names.counts = fixed.counts;
            }
            let (session, peer) = test_session_with_peer().await;
            let mut early = Changes::new();
            let mut late = Changes::new();
            let mut arriving = Dice(if vary & 8 == 0 { at } else { dice.0 });
            if vary & 8 != 0 {
                dice.shuffle(&mut facts);
            }
            for (the, of, is) in &facts {
                let into = if arriving.roll(2) == 0 {
                    &mut early
                } else {
                    &mut late
                };
                into.associate(
                    names.relations[*the].parse()?,
                    of.parse()?,
                    Value::Entity(is.parse()?),
                    Cardinality::Many,
                );
            }
            for start in 0..starts {
                early.associate(
                    "n/start".parse()?,
                    format!("e:{start}").parse()?,
                    Value::UnsignedInt(0),
                    Cardinality::Many,
                );
            }
            rule(
                "n/count",
                "a",
                "n",
                vec![read("n/start", var("a"), var("n"))],
                vec![],
            )?
            .assert(&mut late);
            if body.other {
                rule(
                    &names.other,
                    "a",
                    "n",
                    vec![read("n/count", var("a"), var("n"))],
                    vec![],
                )?
                .assert(&mut late);
            }
            match written(
                &body,
                &names,
                &mut Dice(if vary & 4 == 0 { at } else { dice.0 }),
            ) {
                Ok(rule) => rule.assert(&mut late),
                Err(error) => {
                    writeln!(out, "{}", json!({"body": at, "refused": error.to_string()}))?;
                    break;
                }
            }
            let shared;
            let main = if cold {
                shared = Some(Shared::new(&session, &peer).await?);
                shared.as_ref().unwrap().main.clone()
            } else {
                shared = None;
                test_repo(&session, &peer)
                    .await
                    .branch("main")
                    .open()
                    .perform(&session)
                    .await?
            };
            arrive(&main, &session, early).await?;
            arrive(&main, &session, late).await?;
            main.refresh(&session).await?;
            if cold {
                main.push().perform(&session).await?;
            }
            let mut said = Vec::new();
            let modes: Vec<u8> = std::env::var("ZZ_MODES")
                .unwrap_or("0,1,3,4,5".into())
                .split(',')
                .map(|m| m.parse().unwrap())
                .collect();
            for turns in modes.iter().copied() {
                ZZ_TURNS.store(turns, At::Relaxed);
                if let Some(shared) = &shared {
                    let (operator, profile) = test_session_with_peer().await;
                    let branch = shared.replica(&session, &operator, &profile).await?;
                    branch
                        .pull(Download::MinimalRanges)
                        .perform(&operator)
                        .await?;
                    let counting = Counting::new(operator.clone());
                    if std::env::var_os("ZZ_ASK").is_some() { eprintln!("ZZ body {at} naming {naming} mode {turns}: {body:?} {:?}", names.relations); }
                    let (rows, rounds) = counting
                        .rounds(
                            crate::helpers::Order::Together,
                            branch.select(asking()?).perform(&counting).try_vec(),
                        )
                        .await;
                    let rows = rows?;
                    let blocks: usize = rounds.iter().sum();
                    said.push(json!({"trips": rounds.len(), "rounds": rounds, "blocks": blocks, "rows": told(&rows).len(), "told": told(&rows)}));
                } else {
                    let branch = main.refresh(&session).await.map(|_| &main)?;
                    let mut counting = branch.subscribe(asking()?).counting();
                    counting.poll(&session).await?;
                    said.push(
                        json!({"read": counting.rows_read(), "told": told(counting.results())}),
                    );
                }
            }
            let by: serde_json::Map<String, Json> = modes
                .iter()
                .zip(said)
                .map(|(m, s)| (format!("m{m}"), s))
                .collect();
            writeln!(
                out,
                "{}",
                json!({"body": at, "naming": naming, "by": by, "parts": format!("{:?}", body), "names": names.relations, "owns": body.owns})
            )?;
        }
    }
    ZZ_TURNS.store(1, At::Relaxed);
    Ok(())
}
