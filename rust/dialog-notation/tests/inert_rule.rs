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
(concept :item/a :the demo.item/a :as natural)
(concept :item/b :the demo.item/b :as natural)
(concept :item/c :the demo.item/c :as natural)
(concept :item/d :the demo.item/d :as natural)
(concept :item/f :the demo.item/f :as boolean)
(concept :item/g :the demo.item/g :as boolean)
(concept :item/h :the demo.item/h :as boolean)
(concept :item/in :the demo.item/in :as entity)
(concept :item/one :the demo.item/one :as natural)
(concept :item/many :the demo.item/many :as natural)
(concept :item/last :the demo.item/last :as natural)
(concept :item/like :the demo.item/like :as entity)";

/// What a value comes from, and what is read beside it.
///
/// A read goes wrong where one value comes from an older fact beside the
/// newest and from a newer fact beside an older one, and another value from a
/// fact between the two, beside the newest. That takes three sources: with
/// four, beside one of three facts, about one program in six meets it.
const SOURCES: [&str; 4] = ["a", "b", "c", "d"];
const BESIDE: [&str; 3] = ["f", "g", "h"];

/// The relations read, and the rules of the last two, each by what it reads
/// and what it says.
const READ: [&str; 3] = [":item/one", ":item/many*", ":item/last"];
const RULES: [(&str, &str, &str); 6] = [
    (":item/many*", "(?i :item/in* ?x) (?x :item/one ?n)", "?n"),
    (":item/many*", "(?i :item/in* ?x) (?x :item/a ?n)", "?n"),
    (
        ":item/last",
        "(?i :item/many* ?n-each) (?n = (max ?n-each))",
        "?n",
    ),
    (":item/last", "(?i :item/one ?n) (?i :item/f _)", "?n"),
    (":item/last", "(?i :item/b ?n) (?i :item/in* _)", "?n"),
    (
        ":item/last",
        "(?i :item/in* _) (?i :item/in* ?x)",
        "(count ?x)",
    ),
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
    let rule = |relation: &str, when: &str, says: &str| {
        format!("\n(deduce {{:when #{{{when}}} :assert #{{(?i {relation} {says})}}}})")
    };
    for source in SOURCES {
        for beside in BESIDE {
            if random.below(2) == 0 {
                let when = format!("(?i :item/{source} ?n) (?i :item/{beside} _)");
                program += &rule(":item/one", &when, "?n");
            }
        }
    }
    for (relation, when, says) in RULES {
        if random.below(2) == 0 {
            program += &rule(relation, when, says);
        }
    }
    let inert = READ.map(|relation| {
        let when = format!("(?i :item/like ?x) (?x {relation} ?n)");
        rule(relation, &when, "?n")
    });
    (program, inert.concat())
}

/// A write, or one taken back that `held` says was made. Most are of one
/// item, and of what the rules of `:item/one` read.
fn write(random: &mut Random, held: &mut Vec<String>) -> String {
    let item = usize::from(random.below(8) == 0);
    let value = random.below(2);
    let (relation, value) = match random.below(20) {
        0 if !held.is_empty() => {
            let fact = held.swap_remove(random.below(held.len()));
            return format!("(retract {fact})");
        }
        0..=7 => (BESIDE[random.below(3)], (value == 0).to_string()),
        8..=17 => (SOURCES[random.below(4)], value.to_string()),
        18 => ("in*", format!("item:{value}")),
        _ => ("one", value.to_string()),
    };
    let place = format!("(item:{item} :item/{relation} ");
    if relation != "in*" {
        held.retain(|held| !held.starts_with(&place));
    }
    held.push(format!("{place}{value})"));
    format!("(assert {place}{value}))")
}

#[dialog_common::test]
async fn it_changes_no_answer() -> Result<()> {
    for seed in 1..=30u64 {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (program, inert) = program(&mut random);
        let mut books = [Notebook::open().await?, Notebook::open().await?];
        books[0].submit(&program).await?;
        (books[1].submit(&format!("{program}{inert}")).await).context(program.clone())?;
        let mut kept = Vec::new();
        for book in &mut books {
            for relation in READ {
                let query = book.select(&format!("(select (?i {relation} ?n))"))?;
                let standing = Live::new(book.branch.clone()).standing(query)?;
                kept.push((standing, Vec::new()));
            }
        }
        let (mut held, mut writes) = (Vec::new(), Vec::new());
        for _ in 0..24 {
            let write = write(&mut random, &mut held);
            writes.push(write.clone());
            let mut answers = Vec::new();
            for (at, book) in books.iter_mut().enumerate() {
                book.submit(&write).await?;
                let env = book.operator.clone();
                for (relation, name) in READ.iter().enumerate() {
                    let rows = book.submit(&format!("(select (?i {name} ?n))")).await?.0;
                    let (standing, last) = &mut kept[at * READ.len() + relation];
                    if let Some(answers) = standing.poll(&env).await? {
                        *last = answers.iter().map(ToString::to_string).collect();
                        last.sort();
                    }
                    assert_eq!(*last, rows, "{name} kept standing: {program}\n{writes:#?}");
                    answers.push(rows);
                }
            }
            let (without, with) = answers.split_at(READ.len());
            assert_eq!(without, with, "seed {seed}: {program}\n{writes:#?}");
        }
    }
    Ok(())
}
