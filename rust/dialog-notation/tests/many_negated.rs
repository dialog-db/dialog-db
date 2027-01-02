//! An `unless` drops the rows it drops however many rows it is asked of.
//! Over many, the engine reads what the `unless` names once, for all of
//! them; over few, once for each. The layer a row is read in decides what
//! a read answers, so the one read is given it too, and a value a row has
//! absent is matched by nothing in either; one number is one number in
//! both, whatever type it is read as (#1437).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Things to answer: 15 are checked one by one, 16 and more by one read.
const COUNTS: [usize; 4] = [15, 16, 17, 60];

const CLAIMS: &str =
    "(concept :g/a :the xyz.g/a :as natural) (concept :g/mark :the xyz.g/mark :as text)
    (concept :g/next :the xyz.g/next :as entity) (concept :g/none :the xyz.g/none :as text)
    (concept :g/one :the xyz.g/one :as any) (concept :g/two :the xyz.g/two :as any)
    (concept :d/marked :the xyz.d/marked :as text) (concept :d/plain :the xyz.d/plain :as text)
    (concept :d/reach :the xyz.d/reach :as entity)";

/// The rows `select` answers over `rules`, of `count` things `e:0` on.
/// Each has its number under `:g/a`, in memory and in the session. In
/// turn, a thing is marked in the session, in both layers, or in neither;
/// one that is marked holds its number under `:g/two` too.
///
/// The read is kept from before the facts, and polled before the marks and
/// after them: it holds the rows a fresh read answers.
async fn answered(rules: &str, select: &str, count: usize) -> Result<BTreeSet<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(rules).await?;
    let (mut numbers, mut marks) = (String::new(), String::new());
    for at in 0..count {
        numbers += &format!("(assert (e:{at} :g/a {at})) (assert (e:{at} :g/a {at} :in :session))");
        numbers += &format!("(assert (e:{at} :g/one {at}))");
        if at % 3 != 2 {
            marks += &format!("(assert (e:{at} :g/two {at}))");
            marks += &format!(
                r#"(assert (e:{at} :g/mark "x" :in :session)) (assert (e:{at} :g/next* e:{at} :in :session))"#
            );
        }
        if at % 3 == 1 {
            marks += &format!(r#"(assert (e:{at} :g/mark "x"))"#);
        }
    }

    let query = notebook.select(select)?;
    let mut kept = Live::new(notebook.branch.clone()).standing(query)?;
    let mut held = BTreeSet::new();
    for facts in ["", &numbers, &marks] {
        notebook.submit(facts).await?;
        if let Some(rows) = kept.poll(&notebook.operator).await? {
            held = rows.iter().map(row::value).collect();
        }
    }
    let fresh: BTreeSet<String> = notebook.submit(select).await?.0.into_iter().collect();
    assert_eq!(held, fresh, "{select} of {count}, kept and fresh");
    Ok(fresh)
}

/// Asserts that `select` over `rules` answers `row` of each thing `kept`
/// keeps, by its number, however many things there are.
async fn answers(
    rules: &str,
    select: &str,
    row: impl Fn(usize) -> String,
    kept: impl Fn(usize) -> bool,
) -> Result<()> {
    for count in COUNTS {
        let expected: BTreeSet<String> = (0..count).filter(|at| kept(*at)).map(&row).collect();
        assert_eq!(
            answered(rules, select, count).await?,
            expected,
            "{rules} {select} of {count}"
        );
    }
    Ok(())
}

const MARKED: &str = r#"(rule (deduce (?x :d/marked* "x")) (?x :g/mark _ :in _))"#;

fn shown(at: usize) -> String {
    format!("(e:{at} :k/row* {{:v {at}}})")
}

fn numbered(at: usize) -> String {
    format!("[e:{at} {at}]")
}

/// What a rule deduces from a premise read in every layer, under the
/// `unless` of a concept that names no layer.
#[dialog_common::test]
async fn it_drops_what_a_rule_reading_every_layer_deduces() -> Result<()> {
    let rules = format!(
        "{MARKED} (concept :k/row :the demo.k/row :as {{:v natural}})
                  (rule (deduce (?x :k/row* {{:v ?v}})) (?x :g/a ?v) (unless (?x :d/marked* _)))"
    );
    answers(&rules, "(?x :k/row* ?r)", shown, |at| at % 3 == 2).await
}

/// Below a second `unless`, a row that is not dropped where it should be
/// drops another that should be kept.
#[dialog_common::test]
async fn it_keeps_what_an_unless_below_another_drops() -> Result<()> {
    let rules = format!(
        r#"{MARKED} (rule (deduce (?x :d/plain* "y")) (?x :g/a _) (unless (?x :d/marked* _)))
           (concept :k/row :the demo.k/row :as {{:v natural}})
           (rule (deduce (?x :k/row* {{:v ?v}})) (?x :g/a ?v) (unless (?x :d/plain* _)))"#
    );
    answers(&rules, "(?x :k/row* ?r)", shown, |at| at % 3 != 2).await
}

/// What a rule that reads itself reaches through every layer.
#[dialog_common::test]
async fn it_drops_what_a_recursive_rule_reaches() -> Result<()> {
    let rules = "(rule (deduce (?x :d/reach* ?y)) (?x :g/next* ?y :in _))
                 (rule (deduce (?x :d/reach* ?z)) (?x :d/reach* ?y) (?y :g/next* ?z :in _))
                 (concept :k/row :the demo.k/row :as {:v natural})
                 (rule (deduce (?x :k/row* {:v ?v})) (?x :g/a ?v) (unless (?x :d/reach* _)))";
    answers(rules, "(?x :k/row* ?r)", shown, |at| at % 3 == 2).await
}

/// An `unless` that reads in the layer each row was read in drops a row
/// only for what that layer answers, and for all it answers: a value two
/// layers hold drops the rows of both. What a rule deduces is in the primary,
/// so it drops the primary's rows alone. A row says no layer, so a thing is answered while either of
/// its rows is kept.
#[dialog_common::test]
async fn it_drops_in_the_layer_each_row_is_read_in() -> Result<()> {
    let stored = "(query (deduce (my:row :my/row* [?x ?v])) (?x :g/a ?v :in ?l) (unless (?x :g/mark _ :in ?l)))";
    answers("", stored, numbered, |at| at % 3 != 1).await?;
    let deduced = "(query (deduce (my:row :my/row* [?x ?v])) (?x :g/a ?v :in ?l) (unless (?x :d/marked* _ :in ?l)))";
    answers(MARKED, deduced, numbered, |_| true).await
}

/// A value that is absent is matched by nothing, also where it is absent
/// in every row: the `unless` drops no row for it.
#[dialog_common::test]
async fn it_drops_nothing_for_a_value_absent_in_every_row() -> Result<()> {
    let absent = "(query (deduce (my:row :my/row* [?x ?v])) (?x :g/a ?v) (?x :g/none (option ?o)) (unless (?x :g/mark ?o)))";
    answers("", absent, numbered, |_| true).await?;
    let absent = "(query (deduce (my:row :my/row* [?x ?v])) (?x :g/a ?v) (?x :g/none (option ?o)) (unless (?x :g/mark ?o :in :session)))";
    answers("", absent, numbered, |_| true).await
}

/// A number an `unless` reads by a type is the row's own number, held as
/// another type.
#[dialog_common::test]
async fn it_drops_a_number_read_as_another_type() -> Result<()> {
    let row = |at: usize| format!("[e:{at} {at}]");
    for kind in ["?v", "(natural ?v)", "(integer ?v)", "(float ?v)"] {
        let read = format!(
            "(query (deduce (my:row :my/row* [?x ?v])) (?x :g/one ?v) (unless (?x :g/two {kind})))"
        );
        answers("", &read, row, |at| at % 3 == 2).await?;
    }
    Ok(())
}

/// A type of number, and one of it, written, for a row.
type Held = (&'static str, fn(usize) -> String);

/// How the types a number is held as write the number `at`, or one that
/// only a coarser type reads as it.
const HELD: [Held; 11] = [
    ("natural", |at| format!("{at}")),
    ("integer", |at| format!("{at}")),
    ("integer", |at| format!("-{at}")),
    ("float", |at| format!("{at}.0")),
    ("float", |at| format!("{at}.3")),
    ("natural8", |at| format!("{at}")),
    ("natural16", |at| format!("{at}")),
    ("integer8", |at| format!("-{at}")),
    ("any", |at| format!("{at}")),
    ("any", |at| format!("-{at}")),
    ("any", |at| format!("{at}.3")),
];

/// What an `unless` drops of 15 things it drops of the same 15 beside a
/// sixteenth, for each two types a number is held as, one or many of it,
/// read as it is, by a type, or through a rule.
#[dialog_common::test]
async fn it_drops_the_same_of_every_two_number_types() -> Result<()> {
    const FEW: usize = 15;
    let mut dropped = 0;
    for (row, row_is) in HELD {
        for (named, named_is) in HELD {
            for many in ["", "*"] {
                let rules = format!(
                    "(concept :u/n :the xyz.u/n :as {row}) (concept :u/m :the xyz.u/m :as {named})
                     (concept :u/k :the xyz.u/k :as any) (concept :u/r :the xyz.u/r :as any)
                     (concept :u/s :the xyz.u/s :as any) (rule (deduce (?x :u/r* ?v)) (?x :u/m{many} ?v))
                     (rule (deduce (?x :u/s* ?v)) (?x :u/m{many} ?v) (?x :u/k* ?v))"
                );
                let reads = [
                    format!(":u/m{many} ?v"),
                    format!(":u/m{many} (natural ?v)"),
                    format!(":u/m{many} (integer ?v)"),
                    format!(":u/m{many} (float ?v)"),
                    ":u/r* ?v".to_string(),
                    ":u/s* ?v".to_string(),
                ];
                let mut answers: Vec<Vec<BTreeSet<String>>> = Vec::new();
                for count in [FEW, FEW + 1] {
                    let mut notebook = Notebook::open().await?;
                    notebook.submit(&rules).await?;
                    let mut facts = String::new();
                    for at in 1..=count {
                        facts += &format!("(assert (e:{at} :u/n{many} {}))", row_is(at));
                        if at % 3 != 0 {
                            facts += &format!("(assert (e:{at} :u/m{many} {}))", named_is(at));
                            facts += &format!("(assert (e:{at} :u/k* {at}.7))");
                        }
                    }
                    notebook.submit(&facts).await?;
                    let mut answered = Vec::new();
                    for read in &reads {
                        let select = format!(
                            "(query (deduce (my:row :my/row* [?x ?v])) (?x :u/n{many} ?v) (unless (?x {read})))"
                        );
                        // A type that reads none of what is held is refused.
                        let Ok((rows, ..)) = notebook.submit(&select).await else {
                            answered.push(BTreeSet::new());
                            continue;
                        };
                        let last = format!("[e:{} ", FEW + 1);
                        answered.push(
                            rows.into_iter()
                                .filter(|row| !row.starts_with(&last))
                                .collect(),
                        );
                    }
                    answers.push(answered);
                }
                for ((read, few), more) in reads.iter().zip(&answers[0]).zip(&answers[1]) {
                    assert_eq!(
                        few,
                        more,
                        "{row} {} unless {read} {named} {}",
                        row_is(1),
                        named_is(1)
                    );
                    dropped += usize::from(!few.is_empty() && few.len() < FEW);
                }
            }
        }
    }
    assert!(
        dropped > 100,
        "an `unless` drops rows in {dropped} of the reads"
    );
    Ok(())
}

/// A small deterministic generator (xorshift64).
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % bound
    }

    fn one<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

const RANDOM: &str = "(concept :h/n :the xyz.h/n :as any) (concept :h/w :the xyz.h/w :as any)
    (concept :h/m :the xyz.h/m :as any) (concept :h/o :the xyz.h/o :as any)
    (concept :h/p :the xyz.h/p :as any) (concept :h/q :the xyz.h/q :as any)
    (concept :h/d :the xyz.h/d :as any) (concept :h/e :the xyz.h/e :as any)
    (concept :h/log :the xyz.h.log :as {text any})
    (concept :h/pair :the xyz.h/pair :as {:a any :b any})
    (rule (deduce (?x :h/pair {:a ?a :b ?b})) (?x :h/p ?a) (?x :h/q ?b))
    (concept :h/part :the xyz.h/part :as {:a any :b (option any)})
    (rule (deduce (?x :h/part {:a ?a :b (option ?b)})) (?x :h/p ?a) (?x :h/q (option ?b)))
    (rule (deduce (?x :h/d* ?v)) (?x :h/m* ?v :in _))
    (rule (deduce (?x :h/e* ?v)) (?x :h/m* ?v) (unless (?x :h/w ?v)))";

/// The facts of up to 40 things: few numbers, held as several types, in
/// memory, in the session or in both, and each absent from some things.
/// `:h/o` is there for all, for half or for none.
fn random_facts(rng: &mut Rng, things: usize) -> String {
    const NUMBERS: [&str; 9] = ["1", "2", "3", "1.0", "2.0", "1.5", "-1", "-1.0", "3"];
    let numbers = match rng.below(4) {
        0 => &["3", "3.0", "3", "3.5"][..],
        _ => &NUMBERS[..],
    };
    let held = rng.below(3);
    let mut facts = String::new();
    for at in 0..things {
        for (name, of) in [
            ("n", 8),
            ("w", 5),
            ("m*", 5),
            ("m*", 3),
            ("o", 4 * held),
            ("p", 6),
            ("q", 6),
            ("log*", 5),
        ] {
            if rng.below(8) >= of {
                continue;
            }
            let mut is = rng.one(numbers).to_string();
            if name == "log*" {
                is = format!("{{\"{}\" {is}}}", rng.one(&["k", "j"]));
            }
            let layers = rng.one(&["m", "m", "s", "ms"]);
            if layers.contains('m') {
                facts += &format!("(assert (e:{at} :h/{name} {is}))");
            }
            if layers.contains('s') {
                facts += &format!("(assert (e:{at} :h/{name} {is} :in :session))");
            }
        }
    }
    facts
}

/// The premises of a program: those that hold, and one or two `unless`
/// asked of the rows they give, and what a concept over them shows. An
/// `unless` of a record or of a key is the `unless` of a rule that takes it
/// apart, which the last text defines: `apart` says whether to write them.
fn random_premises(rng: &mut Rng, apart: bool) -> (String, String, String, String) {
    let layer = rng.one(&["", "", " :in _", " :in ?l", " :in ?l", " :in :session"]);
    let layered = layer == " :in ?l";
    let mut premises = vec![format!("(?x :h/n ?v{layer})")];
    let mut shows = vec![":v ?v"];
    let mut terms = vec![
        "?v",
        "?v",
        "_",
        "3",
        "(natural ?v)",
        "(float ?v)",
        "(integer ?v)",
    ];
    if layered {
        shows.push(":l ?l");
    }
    if rng.below(2) == 0 {
        premises.push("(?x :h/o (option ?o))".into());
        shows.push(":o (option ?o)");
        terms.extend(["?o"; 6]);
    }
    if rng.below(3) == 0 {
        premises.push("(?x :h/w ?w)".into());
        shows.push(":w ?w");
        terms.extend(["?w"; 3]);
    }
    if rng.below(5) == 0 {
        premises.push(format!("(?v = {})", rng.one(&["3", "3", "1.0", "-1"])));
    }
    let mut dropping = Vec::new();
    let mut rules = String::new();
    for _ in 0..1 + rng.below(2) {
        let (is, other) = (rng.one(&terms), rng.one(&terms));
        let layer = match layered {
            true => rng.one(&["", " :in ?l", " :in ?l", " :in _"]),
            false => rng.one(&["", "", " :in _", " :in :session"]),
        };
        // Which value any layer holds is not asked under `unless`.
        let named = if layer == " :in _" && is != "_" {
            ""
        } else {
            layer
        };
        // What a rule concludes of it says one variable.
        let mut words = is.split([' ', '(', ')']);
        let said = words.find(|word| word.starts_with('?'));
        let other = match said {
            Some(_) if other.contains('?') => "_",
            _ => other,
        };
        let said = (said.or(other
            .split([' ', '(', ')'])
            .find(|word| word.starts_with('?'))))
        .into_iter();
        let said: Vec<&str> = ["?x"].into_iter().chain(said).collect();
        let read = match rng.below(if apart { 12 } else { 6 }) {
            0 | 1 => format!("(?x :h/m* {is}{layer})"),
            2 => format!("(?x :h/d* {is}{layer})"),
            3 => format!("(?x :h/e* {is})"),
            4 => format!("(_ :h/m* {is}{layer})"),
            5 => format!("(?x :h/p {is}{named})"),
            6 | 7 => format!("(?x :h/pair {{:a {is} :b {other}}})"),
            // A rule reads what may be missing as such, and says no variable of it.
            8 | 9 if other.contains('?') => format!("(?x :h/part {{:a {is}}})"),
            8 | 9 => format!("(?x :h/part {{:a {is} :b {other}}})"),
            _ => format!(
                "(?x :h/log* {{\"k\" {is}}}{})",
                if layer.contains('?') { "" } else { layer }
            ),
        };
        let said: Vec<&str> = said
            .into_iter()
            .filter(|name| read.contains(name))
            .collect();
        let (rule, unless) = asking::unless(&read, &said);
        if !rules.contains(&rule) {
            rules += &rule;
        }
        dropping.push(unless);
    }
    (
        premises.join(" "),
        dropping.join(" "),
        shows.join(" "),
        rules,
    )
}

/// Random programs over random facts: what the rows are asked together, the
/// one read deciding from 16 on, is what they are asked thing by thing.
#[dialog_common::test]
async fn it_drops_the_same_of_random_rows_asked_at_once_and_one_by_one() -> Result<()> {
    let mut dropping = 0;
    for seed in 1..=12u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let things = 1 + rng.below(40);
        let mut notebook = Notebook::open().await?;
        notebook.submit(RANDOM).await?;
        notebook.submit(&random_facts(&mut rng, things)).await?;
        for nth in 0..8 {
            let selects = nth % 2 == 0;
            let (premises, unless, shows, rules) = random_premises(&mut rng, selects);
            notebook.submit(&rules).await?;
            let mut ask = format!("{premises} {unless}");
            let mut all = premises.clone();
            if !selects {
                for (name, body) in [("row", &ask), ("all", &all)] {
                    let rule = format!(
                        "(concept :h/{name}{nth} :the xyz.h/{name}{nth} :as any)
                         (rule (deduce (?x :h/{name}{nth}* {{{shows}}})) {body})"
                    );
                    notebook.submit(&rule).await?;
                }
                let read = match rng.below(4) {
                    0 => format!("{{:v {}}}", rng.one(&["3", "1", "1.0", "-1"])),
                    _ => "?r".to_string(),
                };
                ask = format!("(?x :h/row{nth}* {read})");
                all = format!("(?x :h/all{nth}* {read})");
            }
            let all = notebook.submit(&asking(&all)).await?.0.len();
            let mut at_once = notebook.submit(&asking(&ask)).await?.0;
            let mut one_by_one = Vec::new();
            for at in 0..things {
                let one = ask.replace("?x", &format!("e:{at}"));
                one_by_one.extend(notebook.submit(&asking(&one)).await?.0);
            }
            at_once.sort();
            one_by_one.sort();
            assert_eq!(
                at_once, one_by_one,
                "seed {seed}, program {nth}, over {things} things: {ask}"
            );
            dropping += usize::from(all >= 16 && at_once.len() < all);
        }
    }
    assert!(
        dropping >= 12,
        "{dropping} programs drop some of 16 rows or more"
    );
    Ok(())
}

/// A row whose value is a number passes an `unless` that reads by an entity,
/// wherever it stands among rows the `unless` settles and rows it reads and
/// finds nothing for: every arrangement of the three over two rows and three,
/// of a stored relation, of what a rule gives and of what two do.
#[dialog_common::test]
async fn it_keeps_a_row_the_unless_cannot_be_read_by_beside_any_others() -> Result<()> {
    let mut document = "(concept :b/stored :the xyz.b/stored :as integer)
         (concept :b/other :the xyz.b/other :as integer)
         (concept :b/ruled :the xyz.b/ruled :as integer)
         (concept :b/twice :the xyz.b/twice :as integer)
         (rule (deduce (?q :b/ruled ?v)) (?q :b/stored ?v))
         (rule (deduce (?q :b/twice ?v)) (?q :b/stored ?v))
         (rule (deduce (?q :b/twice ?v)) (?q :b/other ?v))
         (assert (q:0 :b/stored 0)) (assert (q:0 :b/other 1))\n"
        .to_string();
    // A thing the `unless` finds, one it does not, and a number.
    let values = ["q:0", "q:1", "7"];
    let mut asked = Vec::new();
    for count in [2, 3] {
        for arranged in 0..values.len().pow(count) {
            let relation = format!(":a/v{count}x{arranged}");
            document += &format!("(concept {relation} :the xyz{relation} :as any)\n")
                .replace("xyz:", "xyz.");
            let mut kept = BTreeSet::new();
            for at in 0..count {
                let value = values[arranged / values.len().pow(at) % values.len()];
                document += &format!("(assert (p:{at} {relation} {value}))\n");
                if value != "q:0" {
                    kept.insert(format!("[p:{at} {value}]"));
                }
            }
            asked.push((relation, kept));
        }
    }
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&document).await?;
    assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
    let mut wrong = Vec::new();
    for (relation, kept) in &asked {
        for negated in [":b/stored", ":b/ruled", ":b/twice"] {
            let select = format!(
                "(query (deduce (my:row :my/row* [?p ?v])) (?p {relation} ?v) (unless (?v {negated} _)))"
            );
            let found: BTreeSet<String> = notebook.submit(&select).await?.0.into_iter().collect();
            if found != *kept {
                wrong.push(format!("{select}: {found:?}, not {kept:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{wrong:#?}", wrong.len());
    Ok(())
}
