//! The check beside one that tries every pair: each time from the start, and
//! over all that is left after each premise, as the text of the check has it.
//! It is what the check did before it was made to cost less, and says which
//! rules are refused and in what words.

use std::rc::Rc;

use super::*;

/// Refuses `premises` as [`check`] does, trying every pair.
fn by_every_pair(premises: &[Premise]) -> Result<(), UnsettledError> {
    let mut left: Vec<Every<'_>> = premises.iter().map(Every::of).collect();
    let mut bound = Environment::new();
    loop {
        run(&mut left, &mut bound);
        let waiting: Vec<usize> = (0..left.len())
            .filter(|at| left[*at].needs.feasible(&bound).is_ok())
            .collect();
        if waiting.is_empty() {
            return Ok(());
        }
        if let Some(error) = undecided(&left, &waiting, &bound) {
            return Err(error);
        }
        for at in waiting.into_iter().rev() {
            let read = left.remove(at);
            if let Ok(binds) = read.needs.feasible(&bound) {
                bound.absorb(&binds);
            }
        }
    }
}

/// A premise that has not run.
#[derive(Clone)]
struct Every<'a> {
    premise: &'a Premise,
    needs: Rc<Needs>,
    asked: Rc<Vec<Asked<'a>>>,
}

impl<'a> Every<'a> {
    fn of(premise: &'a Premise) -> Self {
        Every {
            premise,
            needs: Rc::new(Needs::of(premise)),
            asked: Rc::new(asked(premise)),
        }
    }

    /// What it asks for that `bound` does not hold.
    fn open(&self, bound: &Environment) -> impl Iterator<Item = &Asked<'a>> {
        self.asked.iter().filter(|it| !bound.contains(it.name))
    }

    /// Whether it waits for one of `left`, itself at `at` among them, that
    /// names what it asks for. A negation runs once that is bound, and a read
    /// that asks for one thing twice waits for itself.
    fn waits(&self, at: usize, left: &[Every<'_>], bound: &Environment) -> bool {
        self.open(bound).any(|asked| {
            self.asked.iter().filter(|it| it.name == asked.name).count() > 1
                || left.iter().enumerate().any(|(index, other)| {
                    index != at
                        && !matches!(other.premise, Premise::Unless(_))
                        && other.needs.names().any(|name| name == asked.name)
                })
        })
    }
}

/// Runs each of `left` that can run and waits for no other, and adds what it
/// binds to `bound`.
fn run(left: &mut Vec<Every<'_>>, bound: &mut Environment) {
    while let Some((at, binds)) = left.iter().enumerate().find_map(|(at, it)| {
        let binds = it.needs.feasible(bound).ok()?;
        (!it.waits(at, left, bound)).then_some((at, binds))
    }) {
        left.remove(at);
        bound.absorb(&binds);
    }
}

/// What is bound once those of `left` at `first` have run, in that order, and
/// all that can run after them without those at `held`.
fn after(left: &[Every<'_>], first: &[usize], held: &[usize], bound: &Environment) -> Environment {
    let mut bound = bound.clone();
    for at in first {
        if let Ok(binds) = left[*at].needs.feasible(&bound) {
            bound.absorb(&binds);
        }
    }
    let kept = |at: &usize| !first.contains(at) && !held.contains(at);
    let mut rest: Vec<_> = (0..left.len())
        .filter(kept)
        .map(|at| left[at].clone())
        .collect();
    run(&mut rest, &mut bound);
    bound
}

/// Two of `left`, one of them of `waiting`, the reads that can run, of which
/// the one would bind what the other asks for, and the other can run without
/// it: the first such two by what they read, however the premises are ordered.
fn undecided(left: &[Every<'_>], waiting: &[usize], bound: &Environment) -> Option<UnsettledError> {
    let mut found: Vec<UnsettledError> = Vec::new();
    for one in waiting {
        let settled = after(left, &[*one], &[], bound);
        let others: Vec<usize> = waiting.iter().copied().filter(|at| at != one).collect();
        for (at, other) in left.iter().enumerate() {
            let twice = |asked: &Asked<'_>| {
                let same = |it: &&Asked<'_>| it.name == asked.name;
                other.asked.iter().filter(same).count() > 1
            };
            for asked in other.open(bound) {
                let decided = match at == *one {
                    true => twice(asked),
                    false => {
                        let without = after(left, &others, &[*one, at], bound);
                        settled.contains(asked.name) && other.needs.feasible(&without).is_ok()
                    }
                };
                if decided {
                    found.push(unsettled(left, &left[*one], asked, bound));
                }
            }
        }
    }
    found.into_iter().min_by(|a, b| {
        let by = |error: &UnsettledError| (error.first.clone(), error.second.clone());
        by(a).cmp(&by(b)).then_with(|| a.names.cmp(&b.names))
    })
}

/// The refusal of a read that asks for `asked`, which `one` would bind.
fn unsettled(
    left: &[Every<'_>],
    one: &Every<'_>,
    asked: &Asked<'_>,
    bound: &Environment,
) -> UnsettledError {
    // An equality ties a variable of the one to that of the other.
    let mut tied = bound.clone();
    tied.add(asked.name);
    let mut equalities: Vec<_> = left
        .iter()
        .filter(|it| {
            matches!(
                it.premise,
                Premise::Assert(Proposition::Constraint(Constraint::Equality(_)))
            )
        })
        .cloned()
        .collect();
    run(&mut equalities, &mut tied);
    let theirs = one.open(bound).filter(|it| tied.contains(it.name));
    let mut names: BTreeSet<&str> = theirs.map(|it| it.name).collect();
    names.insert(asked.name);
    // What the one reads: for a read that asks twice, the other of the two.
    let same = one
        .asked
        .iter()
        .find(|it| !ptr::eq(*it, asked) && tied.contains(it.name) && !bound.contains(it.name));
    let reads = same.or(one.asked.first());
    let mut the = [
        asked.the.clone(),
        reads.map(|it| it.the.clone()).unwrap_or_default(),
    ];
    the.sort();
    let [first, second] = the;
    UnsettledError {
        names: names.into_iter().map(String::from).collect(),
        first,
        second,
    }
}

/// What the check says of `premises`, and how often it asked one of them
/// whether it can run.
fn settled(premises: &[Premise]) -> (Result<(), UnsettledError>, usize) {
    let left: Vec<Left<'_>> = premises.iter().map(Left::of).collect();
    let mut search = Search::over(&left);
    (settle(&mut search), search.steps)
}

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

/// An optional read of `the` of `of` into `is`, in the layer `layer`.
fn may(the: &str, of: &str, is: &str, layer: &str) -> Premise {
    let the: Relation = the.parse().expect("a relation");
    let one = Some(Cardinality::One);
    OptionalAttributeQuery::new(the.into(), var(of), var(is), Term::blank(), one)
        .with_layer(var(layer))
        .into()
}

fn must(the: &str, of: &str, is: &str, layer: &str) -> AttributeQuery {
    let the: Relation = the.parse().expect("a relation");
    let one = Some(Cardinality::One);
    AttributeQuery::new(the.into(), var(of), var(is), Term::blank(), one).with_layer(var(layer))
}

fn made(source: &str, is: &str) -> Premise {
    let made = Coalesce::new(
        var(source),
        Term::from(entity("layer:other")).into(),
        var(is),
    );
    Premise::Assert(Proposition::Constraint(Constraint::Coalesce(made)))
}

fn equal(one: &str, other: &str) -> Premise {
    Pattern::from(var::<Any>(one)).is(var::<Any>(other))
}

/// Two optional fields of one concept, each in the layer it names.
fn both(of: &str, one: &str, other: &str) -> Premise {
    let field = |the: &str, layer: &str| {
        let layer = json!({ "?": { "name": layer } });
        json!({ "the": the, "as": "Text", "optional": true, "in": layer })
    };
    let concept = json!({ "with": {
        "name": { "the": "person/name", "as": "Text" },
        "nick": field("person/a", "at"),
        "email": field("person/b", "to")
    } });
    let mut terms = Parameters::new();
    for (cell, name) in [("this", of), ("name", "name"), ("at", one), ("to", other)] {
        terms.insert(cell.into(), var(name));
    }
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: serde_json::from_value(concept).expect("a concept"),
        terms,
    }))
}

/// Numbers that look random and are the same on every run.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, most: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % most
    }

    fn of<'a>(&mut self, some: &[&'a str]) -> &'a str {
        some[self.below(some.len())]
    }
}

/// The check and the one that tries every pair refuse the same rules, in the
/// same words.
#[dialog_common::test]
fn it_refuses_what_trying_every_pair_refuses() {
    const READ: [&str; 4] = ["person/a", "person/b", "person/c", "person/d"];
    const NAMES: [&str; 7] = ["this", "p", "q", "l", "m", "n", "o"];
    let mut numbers = Numbers(1963);
    let (mut refused, mut accepted) = (0, 0);
    for _ in 0..30_000 {
        let mut premises = vec![named()];
        for _ in 0..2 + numbers.below(8) {
            let [one, two, three] = [0; 3].map(|_| numbers.of(&NAMES));
            let the = numbers.of(&READ);
            premises.push(match numbers.below(12) {
                0 => must(the, one, two, three).into(),
                1 => {
                    let Premise::Assert(read) = Premise::from(must(the, one, two, three)) else {
                        panic!("a read");
                    };
                    Premise::Unless(Negation::not(read))
                }
                2 | 3 => equal(one, two),
                4 | 5 => made(one, two),
                6 => both(one, two, three),
                _ => may(the, one, two, three),
            });
        }
        let said = settled(&premises).0;
        let lines: Vec<String> = premises.iter().map(|it| it.to_string()).collect();
        assert_eq!(said, by_every_pair(&premises), "{lines:#?}");
        match said {
            Ok(()) => accepted += 1,
            Err(_) => refused += 1,
        }
    }
    assert!(refused > 3_000 && accepted > 3_000, "{refused}, {accepted}");
}

/// A long rule is looked at a few times for each of its premises, however its
/// reads share their layers and in however many rounds they run: a peer writes the rule, and this replica reads
/// it.
#[dialog_common::test]
fn it_asks_little_of_a_long_rule() {
    const LONG: usize = 400;
    let every = |premises: &dyn Fn(usize) -> Vec<Premise>| -> Vec<Premise> {
        let rest = (0..LONG).flat_map(premises);
        [named()].into_iter().chain(rest).collect()
    };
    let the = |at: usize| format!("person/r{at}");
    let is = |at: usize| format!("v{at}");
    let layer = |at: usize| format!("l{at}");
    let shapes = [
        (
            "one layer",
            true,
            every(&|at| vec![may(&the(at), "this", &is(at), "l")]),
        ),
        (
            "one layer and relation",
            true,
            every(&|at| vec![may("person/r", "this", &is(at), "l")]),
        ),
        (
            "pairs",
            true,
            every(&|at| vec![may(&the(at), "this", &is(at), &layer(at / 2))]),
        ),
        (
            "a ring",
            true,
            every(&|at| {
                let next = layer((at + 1) % LONG);
                vec![
                    may(&the(at), "this", &is(at), &layer(at)),
                    made(&is(at), &next),
                ]
            }),
        ),
        (
            "tied",
            true,
            every(&|at| {
                vec![
                    may(&the(at), "this", &is(at), &layer(at)),
                    equal(&layer(at), "l"),
                ]
            }),
        ),
        (
            "each found by the one before",
            false,
            every(&|at| {
                let (of, found, more) = (is(at), is(at + 1), format!("w{at}"));
                vec![
                    may(&the(at), &of, &found, &layer(at)),
                    may(&format!("person/s{at}"), &found, &more, &layer(at)),
                ]
            }),
        ),
        (
            "each of one entity, and one of what it finds",
            false,
            every(&|at| {
                vec![
                    may(&the(at), "this", &is(at), &layer(at)),
                    may(
                        &format!("person/s{at}"),
                        &is(at),
                        &format!("w{at}"),
                        &layer(at),
                    ),
                ]
            }),
        ),
        (
            "one relation in one layer, beside a lesser in another",
            true,
            every(&|at| {
                let first = may("person/a", "this", "first", "a");
                let read = may("person/r", "this", &is(at), "l");
                if at == 0 {
                    vec![first, read]
                } else {
                    vec![read]
                }
            }),
        ),
        (
            "one layer that says a chain, beside a lesser read",
            true,
            every(&|at| {
                let read = may(&the(at), "this", &is(at), "l");
                let next = made(&format!("m{at}"), &format!("m{}", at + 1));
                match at {
                    0 => vec![may("person/a", "this", "first", "a"), read, made("l", "m1")],
                    _ => vec![read, next],
                }
            }),
        ),
        (
            "a layer each",
            false,
            every(&|at| vec![may(&the(at), "this", &is(at), &layer(at))]),
        ),
        (
            "a chain",
            false,
            every(&|at| {
                let next = layer(at + 1);
                vec![
                    may(&the(at), "this", &is(at), &layer(at)),
                    made(&is(at), &next),
                ]
            }),
        ),
        (
            "each in a layer made of what it finds",
            false,
            every(&|at| {
                vec![
                    may(&the(at), "this", &is(at), &layer(at)),
                    made(&is(at), &layer(at)),
                ]
            }),
        ),
    ];
    for (shape, refused, premises) in shapes {
        for premises in [premises.clone(), premises.into_iter().rev().collect()] {
            let (said, steps) = settled(&premises);
            assert_eq!(said.is_err(), refused, "{shape}: {said:?}");
            assert!(steps < 30 * premises.len(), "{shape}: {steps}");
        }
    }
}
