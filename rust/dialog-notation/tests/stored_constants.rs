//! A constant written in a stored rule beside values of other types: a
//! relation of `any` keeps a value of each type, and a constant is compared
//! with the value of its own type, whatever was written after it. A rule is
//! stored as its definition and read back to run, so each type of constant
//! has to come back as one of its type.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A constant of each type a value is written in, and another of its type.
/// Two that stand beside each other in a relation are of two types.
const CONSTANTS: [(&str, &str); 11] = [
    ("\"a\"", "\"b\""),
    ("'foo/bar", "'foo/baz"),
    ("'plain", "'other"),
    (":done", ":todo"),
    ("e:1", "e:2"),
    ("true", "false"),
    ("5", "6"),
    ("2.5", "3.5"),
    ("[1 'foo/bar]", "[2 'foo/bar]"),
    ("{:m 'foo/bar}", "{:m 'foo/baz}"),
    ("#{1 'foo/bar}", "#{2 'foo/bar}"),
];

/// The type each of `CONSTANTS` is of, as one value replaces another in a
/// relation: a keyword is an entity, one number another, and a tuple, a map
/// and a set are of one.
const KINDS: [usize; 11] = [0, 1, 1, 2, 2, 3, 4, 4, 5, 5, 5];

/// Where a rule has a constant. Each finds the things whose value of the
/// constant's type is the constant; the last, the things it is not of.
const PLACES: [(&str, &str, &str); 6] = [
    ("read", "(?t :c/go true) (?t :c/x C)", "true"),
    ("alone", "(?t :c/x C)", "true"),
    ("tied", "(?t :c/go true) (?t :c/x ?v) (?v = C)", "true"),
    ("concluded", "(?t :c/go true) (?t :c/x C)", "C"),
    (
        "asked again",
        "(?t :c/x C) (?t :c/x ?v) (?t :c/x C)",
        "true",
    ),
    ("denied", "(?t :c/go true) (unless (?t :c/x C))", "true"),
];

const CLAIMS: &str = "(concept :c/x :the xyz.c/x :as any)
    (concept :c/go :the xyz.c/go :as boolean)
    (concept :c/tick :the xyz.c/tick :as boolean)";

/// The things `asked` names, by the number after `t:`.
async fn things(notebook: &mut Notebook, asked: &str) -> Result<Vec<usize>> {
    let (rows, _) = notebook.submit(asked).await?;
    let mut found: Vec<usize> = rows
        .iter()
        .filter_map(|row| {
            let (_, after) = row.split_once("t:")?;
            let number: String = after.chars().take_while(char::is_ascii_digit).collect();
            number.parse().ok()
        })
        .collect();
    found.sort();
    found.dedup();
    Ok(found)
}

/// Each constant beside a later, and beside an earlier, value of each other
/// type, in every place a rule has one, in a rule that deduces and in one
/// that writes, finds the things whose value of its type it is. So do the
/// same premises in a select. A select of one fact alone is run by another
/// path, which reads a symbol among every value until #2811 is in, and is not
/// asked here.
#[dialog_common::test]
async fn it_compares_a_constant_with_the_value_of_its_type() -> Result<()> {
    let mut wrong = Vec::new();
    for (constant, other) in CONSTANTS {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        // What takes a value apart is refused under `unless`.
        let apart = constant.starts_with(['[', '{', '#']);
        let places = PLACES
            .iter()
            .filter(|place| !(apart && place.0 == "denied"));
        let places: Vec<_> = places.enumerate().collect();
        for (at, (_, premises, value)) in &places {
            let premises = premises.replace('C', constant);
            let value = value.replace('C', constant);
            notebook
                .submit(&format!(
                    "(concept :o/r{at} :the xyz.o/r{at} :as any)
                     (concept :o/w{at} :the xyz.o/w{at} :as any)
                     (rule (deduce (?t :o/r{at}* {value})) {premises})
                     (rule (?t :c/tick! ?k) {premises} (assert (?t :o/w{at} {value})))"
                ))
                .await
                .map_err(|error| error.context(format!("{constant} {premises}")))?;
        }
        // The thing of each number, and whether the constant is its value.
        let mut first = vec![format!("(assert (t:0 :c/x {constant}))")];
        let mut later = Vec::new();
        let mut holds = vec![true];
        let own = KINDS[CONSTANTS
            .iter()
            .position(|(one, _)| *one == constant)
            .unwrap_or(0)];
        for (beside, _) in CONSTANTS.iter().zip(KINDS).filter(|(_, kind)| *kind != own) {
            for (one, two, is) in [
                (constant, beside.0, true),
                (beside.0, constant, true),
                (other, beside.0, false),
            ] {
                first.push(format!("(assert (t:{} :c/x {one}))", holds.len()));
                later.push(format!("(assert (t:{} :c/x {two}))", holds.len()));
                holds.push(is);
            }
        }
        first.extend((0..holds.len()).map(|at| format!("(assert (t:{at} :c/go true))")));
        notebook.submit(&first.join(" ")).await?;
        notebook.submit(&later.join(" ")).await?;
        let ticks = (0..holds.len()).map(|at| format!("(assert (t:{at} :c/tick! true))"));
        notebook
            .submit(&ticks.collect::<Vec<_>>().join(" "))
            .await?;
        for (at, (place, premises, _)) in &places {
            let expected: Vec<usize> = (0..holds.len())
                .filter(|at| holds[*at] == (*place != "denied"))
                .collect();
            let select = format!(
                "(query (deduce (my:row :my/row* [?t])) {})",
                premises.replace('C', constant)
            );
            for (form, asked) in [
                ("select", select),
                ("deduce", format!("(?t :o/r{at}* ?v)")),
                ("write", format!("(?t :o/w{at} ?v)")),
            ] {
                if form == "select" && *place == "alone" {
                    continue;
                }
                let found = things(&mut notebook, &asked).await?;
                if found != expected {
                    wrong.push(format!(
                        "{constant} {place} {form}: {found:?}, not {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
