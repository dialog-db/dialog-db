//! A rule that derives nothing changes no answer (#2040).
//!
//! Each program is run twice, the second time beside rules that read what is
//! like a thing, of which nothing is, and so derive nothing. They put the
//! relations it reads on cycles of rules, which are evaluated another way.
//! What each relation answers is the same in both after every write, asked
//! anew and kept standing.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
(claim (:item/a natural) :demo.item/a)
(claim (:item/b natural) :demo.item/b)
(claim (:item/flag boolean) :demo.item/flag)
(claim (:item/next entity) :demo.item/next)
(claim (:item/in* entity) :demo.item/in)
(claim (:item/one natural) :demo.item/one)
(claim (:item/many* natural) :demo.item/many)
(claim (:item/last natural) :demo.item/last)
(claim (:item/like entity) :demo.item/like)";

/// The rules of each relation a program draws from, by what they read. The
/// first two derive a value in several ways, and the third reads what they
/// give.
const RULES: [(&str, &[(&str, &str)]); 3] = [
    (
        ":item/one",
        &[
            ("(?i :item/a ?n)", "?n"),
            ("(?i :item/a ?n) (?i :item/flag _)", "?n"),
            ("(?i :item/b ?n) (?i :item/flag _)", "?n"),
            ("(?i :item/b ?n) (?i :item/in* _)", "?n"),
            ("(?i :item/next ?x) (?x :item/a ?n)", "?n"),
            ("(?i :item/in* ?x)", "(count ?x)"),
        ],
    ),
    (
        ":item/many*",
        &[
            ("(?i :item/in* ?x) (?x :item/a ?n)", "?n"),
            ("(?i :item/in* ?x) (?x :item/b ?n)", "?n"),
            ("(?i :item/in* ?x) (?x :item/one ?n)", "?n"),
            ("(?i :item/a ?n) (?i :item/flag _)", "?n"),
        ],
    ),
    (
        ":item/last",
        &[
            ("(?i :item/many* (max ?n))", "?n"),
            ("(?i :item/many* (min ?n))", "?n"),
            ("(?i :item/one ?n) (?i :item/flag _)", "?n"),
            ("(?i :item/next ?x) (?x :item/one ?n)", "?n"),
            ("(?i :item/b ?n) (?i :item/many* _)", "?n"),
        ],
    ),
];

/// The relations written, whether each keeps every value, and whether a value
/// is an item.
const WRITTEN: [(&str, bool, bool); 8] = [
    (":item/a", false, false),
    (":item/b", false, false),
    (":item/next", false, true),
    (":item/in*", true, true),
    (":item/in*", true, true),
    (":item/one", false, false),
    (":item/many*", true, false),
    (":item/last", false, false),
];

/// A small deterministic generator (xorshift64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }
}

/// A program, and rules that derive nothing.
fn program(random: &mut Random) -> (String, String) {
    let mut program = CLAIMS.to_string();
    let mut inert = String::new();
    for (relation, rules) in RULES {
        for (when, says) in rules {
            if random.below(2) == 0 {
                program += &format!(
                    "\n(deduce {{:when #{{{when}}} :assert #{{(?i {relation} {says})}}}})"
                );
            }
        }
        inert += &format!(
            "\n(deduce {{:when #{{(?i :item/like ?x) (?x {relation} ?n)}} :assert #{{(?i {relation} ?n)}}}})"
        );
    }
    (program, inert)
}

/// A write, or one taken back that `held` says was made.
fn write(random: &mut Random, held: &mut Vec<String>) -> String {
    if random.below(5) == 0 {
        let item = random.below(3);
        return format!("(assert (item:{item} :item/flag {}))", random.below(2) == 0);
    }
    if !held.is_empty() && random.below(6) == 0 {
        let fact = held.swap_remove(random.below(held.len()));
        return format!("(retract {fact})");
    }
    let (relation, many, entity) = WRITTEN[random.below(WRITTEN.len())];
    let item = random.below(3);
    let value = match entity {
        true => format!("item:{}", random.below(3)),
        false => random.below(3).to_string(),
    };
    let fact = format!("(item:{item} {relation} {value})");
    if !many {
        held.retain(|held| !held.starts_with(&format!("(item:{item} {relation} ")));
    }
    held.push(fact.clone());
    format!("(assert {fact})")
}

#[dialog_common::test]
async fn it_changes_no_answer() -> Result<()> {
    for seed in 1..=20u64 {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (program, inert) = program(&mut random);
        let mut books = [Notebook::open().await?, Notebook::open().await?];
        books[0].submit(&program).await?;
        (books[1].submit(&format!("{program}{inert}")).await).context(program.clone())?;
        let mut kept = Vec::new();
        for book in &mut books {
            for (relation, _) in RULES {
                let query = book.select(&format!("(select (?i {relation} ?n))"))?;
                let standing = Live::new(book.branch.clone()).standing(query)?;
                kept.push((standing, Vec::new()));
            }
        }
        let (mut held, mut writes) = (Vec::new(), Vec::new());
        for _ in 0..12 {
            let write = write(&mut random, &mut held);
            writes.push(write.clone());
            let mut answers = Vec::new();
            for (at, book) in books.iter_mut().enumerate() {
                book.submit(&write).await?;
                let env = book.operator.clone();
                for (relation, (name, _)) in RULES.iter().enumerate() {
                    let rows = book.submit(&format!("(select (?i {name} ?n))")).await?.0;
                    let (standing, last) = &mut kept[at * RULES.len() + relation];
                    if let Some(answers) = standing.poll(&env).await? {
                        *last = answers.iter().map(ToString::to_string).collect();
                        last.sort();
                    }
                    assert_eq!(*last, rows, "{name} kept standing: {program}\n{writes:#?}");
                    answers.push(rows);
                }
            }
            let (without, with) = answers.split_at(RULES.len());
            assert_eq!(without, with, "seed {seed}: {program}\n{writes:#?}");
        }
    }
    Ok(())
}
