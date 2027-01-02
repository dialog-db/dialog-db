//! Rules drawn at random, of reads, formulas chained on what others make,
//! and a premise that compares one of the numbers: each concludes what the
//! arithmetic done apart gives, in every order of its premises, whatever type
//! the field it concludes into is of (#1785).

use super::results::{rule_into, seen, stored};
use super::*;

/// How many rules are drawn.
const RULES: usize = 600;

/// The numbers things hold.
const NUMBERS: [f64; 14] = [
    0.0, 1.0, 2.0, 3.0, 0.5, 1.5, 2.5, -1.0, -3.0, -0.5, 200.0, 300.0, 4.5, -200.0,
];

/// A generator of its own, so that every run and target draws the same.
struct Draw(u64);

impl Draw {
    fn below(&mut self, count: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % count
    }

    fn of<T: Copy>(&mut self, list: &[T]) -> T {
        list[self.below(list.len())]
    }
}

/// A formula over the numbers the body has so far, by their places.
enum Step {
    /// `math/floor`, `math/round` or `math/truncate`.
    Round(usize, usize),
    /// A sum, a difference or a product, with a number or one written out.
    Compute(usize, usize, Result<usize, f64>),
}

impl Step {
    /// What this step makes of `numbers`.
    fn compute(&self, numbers: &[f64]) -> f64 {
        match self {
            Step::Round(0, of) => numbers[*of].floor(),
            Step::Round(1, of) => numbers[*of].round(),
            Step::Round(_, of) => numbers[*of].trunc(),
            Step::Compute(formula, of, with) => {
                let of = numbers[*of];
                let with = with.map_or_else(|written| written, |at| numbers[at]);
                match formula {
                    0 => of + with,
                    1 => of - with,
                    _ => of * with,
                }
            }
        }
    }

    /// This step as a premise over `names`, which makes `made`.
    fn premise(&self, names: &[String], made: &str) -> Json {
        match self {
            Step::Round(which, of) => formula(
                ["math/floor", "math/round", "math/truncate"][*which],
                json!({ "of": var(&names[*of]), "is": var(made) }),
            ),
            Step::Compute(which, of, with) => {
                let mut cells = json!({ "of": var(&names[*of]), "is": var(made) });
                cells[["with", "subtract", "times"][*which]] = match with {
                    Ok(at) => var(&names[*at]),
                    Err(written) if written.fract() == 0.0 => json!(*written as i64),
                    Err(written) => json!(written),
                };
                formula(
                    ["math/sum", "math/difference", "math/product"][*which],
                    cells,
                )
            }
        }
    }
}

/// What `m/o` is read for, beside the number at a place.
enum Beside {
    /// Nothing.
    Nothing,
    /// It is the number.
    Joined(usize),
    /// It is not the number.
    Not(usize),
    /// It is a variable an equality ties to the number.
    Tied(usize),
    /// It is not the number the last formula makes, and stands for it.
    Unmade,
}

#[dialog_common::test]
async fn it_concludes_what_the_arithmetic_gives_in_every_order() -> anyhow::Result<()> {
    let mut draw = Draw(1785);
    let values: Vec<[f64; 3]> = (0..260)
        .map(|_| {
            let (a, b) = (draw.of(&NUMBERS), draw.of(&NUMBERS));
            let o = match draw.below(4) {
                0 => a,
                1 => a.floor(),
                2 => draw.of(&NUMBERS),
                _ => a + 1.0,
            };
            [a, b, o]
        })
        .collect();
    let held: Vec<Vec<(&'static str, Value)>> = values
        .iter()
        .map(|[a, b, o]| vec![("a", stored(*a)), ("b", stored(*b)), ("o", stored(*o))])
        .collect();
    let (statements, _) = things(&held)?;
    let (mut accepted, mut answering) = (0, 0);
    over!(statements, answer, {
        for _ in 0..RULES {
            // Whole numbers, floats, or a sized type: what is of two of them
            // is not computed together.
            let family: &[&str] = [&["uint", "int"][..], &["float"], &["natural8"]][draw.below(3)];
            let kinds = [draw.of(family), draw.of(family)];
            let reads = 1 + draw.below(2);
            let mut names: Vec<String> =
                ["a", "b"][..reads].iter().map(|n| n.to_string()).collect();
            let mut whole = vec![family != ["float"]; reads];
            let mut when: Vec<Json> = (0..reads).map(|at| read(&names[at], kinds[at])).collect();
            let mut steps = Vec::new();
            for at in 0..1 + draw.below(3) {
                let of = draw.below(names.len());
                let step = match draw.below(3) {
                    0 => Step::Round(draw.below(3), of),
                    _ => {
                        let alike: Vec<usize> = (0..names.len())
                            .filter(|at| whole[*at] == whole[of])
                            .collect();
                        let written: &[f64] = match whole[of] {
                            true => &[0.0, 1.0, 2.0],
                            false => &[0.0, 1.0, 2.0, 0.5],
                        };
                        let with = match draw.below(2) {
                            0 => Ok(draw.of(&alike)),
                            _ => Err(draw.of(written)),
                        };
                        Step::Compute(draw.below(3), of, with)
                    }
                };
                let made = format!("m{at}");
                when.push(step.premise(&names, &made));
                whole.push(whole[of] || matches!(step, Step::Round(..)));
                names.push(made);
                steps.push(step);
            }

            let last = names.len() - 1;
            let at = match draw.below(3) {
                0 => draw.below(names.len()),
                _ => last,
            };
            let kind = draw.of(&["uint", "int", "float", "natural8", "any"]);
            let mut head = match draw.below(2) {
                0 => at,
                _ => draw.below(names.len()),
            };
            let beside = match draw.below(5) {
                0 => Beside::Nothing,
                1 => Beside::Joined(at),
                2 => Beside::Not(at),
                3 => Beside::Tied(at),
                _ => Beside::Unmade,
            };
            match beside {
                Beside::Nothing => {}
                Beside::Joined(at) => when.push(read_as("o", &names[at], kind)),
                Beside::Not(at) => {
                    when.push(json!({ "unless": read_as("o", &names[at], kind) }));
                }
                Beside::Tied(at) => {
                    when.push(read_as("o", "q", kind));
                    when.push(match draw.below(2) {
                        0 => equal("q", &names[at]),
                        _ => equal(&names[at], "q"),
                    });
                }
                Beside::Unmade => {
                    let made = when.pop().expect("a formula");
                    when.push(json!({ "unless": made }));
                    when.push(read_as("o", &names[last], kind));
                }
            }
            let mut concluded = names[head].clone();
            if matches!(beside, Beside::Tied(_)) && draw.below(2) == 0 {
                (head, concluded) = (at, "q".to_string());
            }
            let into = draw.of(&["any", "natural8", "integer8"]);

            let expected: Rows = values
                .iter()
                .enumerate()
                .filter_map(|(thing, held)| {
                    let mut numbers: Vec<f64> = (0..reads)
                        .map(|at| seen(kinds[at], held[at]))
                        .collect::<Option<_>>()?;
                    for step in &steps {
                        numbers.push(step.compute(&numbers));
                    }
                    let other = seen(kind, held[2]);
                    let holds = match beside {
                        Beside::Nothing => true,
                        Beside::Joined(at) | Beside::Tied(at) => other == Some(numbers[at]),
                        Beside::Not(at) => other != Some(numbers[at]),
                        Beside::Unmade => other.is_some_and(|other| other != numbers[last]),
                    };
                    if matches!(beside, Beside::Unmade) {
                        numbers[last] = other?;
                    }
                    // No row tells a float's 0 from its -0.
                    let out = seen(into, numbers[head]).filter(|_| holds)? + 0.0;
                    Some(row(thing, &Held::Number(out)))
                })
                .collect();
            let mut verdicts = BTreeSet::new();
            for _ in 0..3 {
                let rule = rule_into(&concluded, into, &when);
                verdicts.insert(rule.is_ok());
                assert_eq!(verdicts.len(), 1, "one verdict in every order: {when:?}");
                if let Ok(rule) = rule {
                    assert_eq!(
                        answer(rule).await?,
                        expected,
                        "{concluded} into {into}: {}",
                        Json::from(when.clone())
                    );
                }
                for at in (1..when.len()).rev() {
                    when.swap(at, draw.below(at + 1));
                }
            }
            accepted += usize::from(verdicts.contains(&true));
            answering += usize::from(!expected.is_empty());
        }
    });
    assert!(
        accepted > RULES * 9 / 10 && answering > RULES / 2,
        "the rules drawn say something: {accepted} accepted, {answering} answer"
    );
    Ok(())
}
