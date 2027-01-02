//! A standing read of a recursive relation holds what the same read asked
//! anew answers, also where a rule of the recursion reads rows that rules
//! outside it derive: a change to what those are derived from moves the
//! recursion with them (#1317).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    /// Another line of the repository, which holds nothing until
    /// [`sibling`](Replica::sibling).
    other: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            other,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    /// The other line, which has pulled what this one holds.
    async fn sibling(&self) -> Result<Self> {
        self.other
            .pull(Download::MinimalRanges)
            .from(&self.branch)
            .perform(&self.operator)
            .await?;
        Ok(Replica {
            operator: self.operator.clone(),
            branch: self.other.clone(),
            other: self.branch.clone(),
            stack: self.other.stack().perform(&self.operator).await?,
            analyzer: self.analyzer.clone(),
        })
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// Pull what `other` holds into this line.
    async fn pull(&self, other: &Replica) -> Result<()> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&other.branch)
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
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

    /// `select`, kept current.
    fn keep(&self, select: &str) -> Result<Standing> {
        let query = check(&self.analyzer, select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }

    /// The rows `kept` holds, `held` when a poll moved nothing.
    async fn poll(&self, kept: &mut Standing, held: &mut Vec<String>) -> Result<()> {
        if let Some(rows) = kept.poll(&self.operator).await? {
            *held = rows.iter().map(ToString::to_string).collect();
            held.sort();
        }
        Ok(())
    }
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

const CLAIMS: &str = "(concept :n/w :the app.n/w :as natural)
(concept :n/u :the app.n/u :as natural)
(concept :n/v :the app.n/v :as natural)
(concept :n/s :the app.n/s :as text)
(concept :n/next :the app.n/next :as entity)
(concept :n/to :the app.n/to :as entity)
(concept :h/i :the demo.h/i :as natural)
(concept :h/j :the demo.h/j :as natural)
(concept :h/t :the demo.h/t :as text)
(concept :h/one :the demo.h/one :as natural)
(concept :h/r :the demo.h/r :as natural)
(concept :h/k :the demo.h/k :as natural)";

const READ: &str = "(select (?t :h/r* ?x))";

const STEP: &str = "(rule (deduce (?a :h/r* ?x)) (?a :n/next* ?b) (?b :h/r* ?x))";

/// Write each of `writes` in turn; after each, the read kept from the
/// start holds what is read anew. The number of rows held at the end.
async fn followed(rules: &str, writes: &[&str]) -> Result<usize> {
    let mut replica = Replica::open(&format!("{CLAIMS}\n{rules}\n{STEP}")).await?;
    let mut kept = replica.keep(READ)?;
    let mut held = Vec::new();
    replica.poll(&mut kept, &mut held).await?;
    for write in writes {
        replica.write(write).await?;
        replica.poll(&mut kept, &mut held).await?;
        assert_eq!(
            held,
            replica.rows(READ).await?,
            "after {write} of {writes:?}, over\n{rules}"
        );
    }
    Ok(held.len())
}

/// The program of #1317, in both orders of the writes, and the row gone
/// again when either fact is.
#[dialog_common::test]
async fn it_holds_a_row_a_derived_member_brings() -> Result<()> {
    let rules = "(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :h/i* _) (?a :n/w* ?x))";
    let (member, value) = ("(assert (n:2 :n/u* 1))", "(assert (n:2 :n/w* 1))");
    let next = "(assert (n:3 :n/next* n:2))";
    assert_eq!(followed(rules, &[value, member]).await?, 1);
    assert_eq!(followed(rules, &[member, value]).await?, 1);
    assert_eq!(followed(rules, &[next, value, member]).await?, 2);
    for gone in ["(retract (n:2 :n/u* 1))", "(retract (n:2 :n/w* 1))"] {
        assert_eq!(followed(rules, &[next, value, member, gone]).await?, 0);
    }
    // A second fact the member rests on keeps the row.
    let other = "(assert (n:2 :n/u* 5))";
    let gone = "(retract (n:2 :n/u* 1))";
    assert_eq!(
        followed(rules, &[next, value, member, other, gone]).await?,
        2
    );
    Ok(())
}

/// A row that is gone is not kept: a member whose rule reads a fact of a
/// constant entity and concludes one of the value it holds, and a rule of
/// the recursion that reads its own conclusion.
#[dialog_common::test]
async fn it_drops_a_row_that_only_its_own_rule_would_keep() -> Result<()> {
    let rules = "(concept :n/f :the app.n/f :as entity)
(concept :h/q :the demo.h/q :as entity)
(concept :h/p :the demo.h/p :as entity)
(rule (deduce (?z :h/q* ?z)) (t:a :n/f* ?z))
(rule (deduce (?y :h/p* ?y)) (?z :h/q* ?y))
(rule (deduce (?w :h/p* ?w)) (?w :h/p* ?w))";
    let read = "(select (?t :h/p* ?x))";
    let mut replica = Replica::open(rules).await?;
    let mut kept = replica.keep(read)?;
    let mut held = Vec::new();
    for (write, rows) in [("assert", 1), ("retract", 0)] {
        replica.write(&format!("({write} (t:a :n/f* t:d))")).await?;
        replica.poll(&mut kept, &mut held).await?;
        assert_eq!(held.len(), rows, "{write}: {held:?}");
        assert_eq!(held, replica.rows(read).await?, "{write}");
    }
    Ok(())
}

/// Facts another line holds, pulled into this one: one at a time, and
/// several in one pull.
#[dialog_common::test]
async fn it_holds_a_row_a_pulled_member_brings() -> Result<()> {
    let text = format!(
        "{CLAIMS}
(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :h/i* _) (?a :n/w* ?x))
{STEP}"
    );
    let (next, value) = ("(assert (n:3 :n/next* n:2))", "(assert (n:2 :n/w* 1))");
    let (member, gone) = ("(assert (n:2 :n/u* 1))", "(retract (n:2 :n/u* 1))");
    for pulls in [
        vec![(vec![next, value], 0), (vec![member], 2), (vec![gone], 0)],
        vec![(vec![member, next], 0), (vec![value], 2)],
        vec![(vec![next, member, value], 2), (vec![gone], 0)],
    ] {
        let ours = Replica::open(&text).await?;
        let mut theirs = ours.sibling().await?;
        let mut kept = ours.keep(READ)?;
        let mut held = Vec::new();
        ours.poll(&mut kept, &mut held).await?;
        for (writes, rows) in pulls {
            for write in &writes {
                theirs.write(write).await?;
            }
            ours.pull(&theirs).await?;
            ours.poll(&mut kept, &mut held).await?;
            assert_eq!(held.len(), rows, "{writes:?}: {held:?}");
            assert_eq!(held, ours.rows(READ).await?, "{writes:?}");
        }
    }
    Ok(())
}

/// A text member, and one derived through a relation that is derived too.
#[dialog_common::test]
async fn it_follows_a_member_through_each_relation_it_is_derived_from() -> Result<()> {
    assert_eq!(
        followed(
            "(rule (deduce (?a :h/t* ?x)) (?a :n/s* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :h/t* \"on\") (?a :n/w* ?x))",
            &[
                "(assert (n:2 :n/w* 1))",
                "(assert (n:2 :n/s* \"on\"))",
                "(assert (n:2 :n/s* \"off\"))",
                "(retract (n:2 :n/s* \"off\"))",
            ],
        )
        .await?,
        1
    );
    // The member is another entity's, two relations away.
    let rules = "(rule (deduce (?a :h/j* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/i* ?x)) (?a :n/to* ?b) (?b :h/j* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :h/i* ?x))";
    let (to, base) = ("(assert (n:2 :n/to* n:4))", "(assert (n:4 :n/u* 1))");
    let next = "(assert (n:3 :n/next* n:2))";
    assert_eq!(followed(rules, &[next, to, base]).await?, 2);
    assert_eq!(followed(rules, &[base, to, next]).await?, 2);
    assert_eq!(
        followed(rules, &[next, to, base, "(retract (n:4 :n/u* 1))"]).await?,
        0
    );
    Ok(())
}

/// A member read under `unless` takes a row away as it comes, and gives
/// it back as it goes; one read as optional leaves the row.
#[dialog_common::test]
async fn it_follows_a_member_read_as_absent_or_optional() -> Result<()> {
    let value = "(assert (n:2 :n/w* 1))";
    let next = "(assert (n:3 :n/next* n:2))";
    let (member, gone) = ("(assert (n:2 :n/u* 1))", "(retract (n:2 :n/u* 1))");
    let absent = "(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (unless (?a :h/i* _)))";
    assert_eq!(followed(absent, &[next, value]).await?, 2);
    assert_eq!(followed(absent, &[next, value, member]).await?, 0);
    assert_eq!(followed(absent, &[next, value, member, gone]).await?, 2);
    let optional = "(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (?a :h/i* (option ?y)))";
    for writes in [&[next, value][..], &[next, value, member, gone][..]] {
        assert_eq!(followed(optional, writes).await?, 2);
    }
    Ok(())
}

/// A member of one value, derived: another value it takes replaces the
/// row the first led to, though nothing was retracted.
#[dialog_common::test]
async fn it_replaces_the_row_of_a_member_of_one_value() -> Result<()> {
    let rules = "(rule (deduce (?a :h/one ?x)) (?a :n/u* ?x-each) (?x = (max ?x-each)))
(rule (deduce (?a :h/r* ?x)) (?a :h/one ?x))";
    let next = "(assert (n:3 :n/next* n:2))";
    let (one, two) = ("(assert (n:2 :n/u* 1))", "(assert (n:2 :n/u* 2))");
    let gone = "(retract (n:2 :n/u* 2))";
    assert_eq!(followed(rules, &[next, one, two]).await?, 2);
    assert_eq!(followed(rules, &[next, one, two, gone]).await?, 2);
    Ok(())
}

const INHERITED: &str = "(concept :n/lo :the app.n/lo :as natural)
(concept :n/up :the app.n/up :as entity)
(concept :h/a :the demo.h/a :as natural)
(concept :rule/error :the dialog.rule/error :as text)";

const OWN: &str = "(rule (deduce (?a :h/a ?x)) (?a :n/lo ?x))";

const PARENTS: &str = "(rule (deduce (?a :h/a ?x)) (?a :n/up ?b) (?b :h/a ?x))";

/// A relation of one value that a thing takes from its parent (#1448),
/// kept live, holds what is read anew as values and parents come and go.
#[dialog_common::test]
async fn it_follows_a_value_taken_from_a_parent() -> Result<()> {
    let read = "(select (?a :h/a ?x))";
    let mut replica = Replica::open(&format!("{INHERITED}\n{OWN}\n{PARENTS}")).await?;
    let mut kept = replica.keep(read)?;
    let mut held = Vec::new();
    replica.poll(&mut kept, &mut held).await?;
    for (write, rows) in [
        ("(assert (n:2 :n/up n:1))", 0),
        ("(assert (n:3 :n/up n:2))", 0),
        ("(assert (n:1 :n/lo 3))", 3),
        ("(assert (n:2 :n/lo 7))", 3),
        ("(assert (n:1 :n/lo 5))", 3),
        ("(retract (n:2 :n/lo 7))", 3),
        ("(assert (n:1 :n/up n:3))", 3),
        ("(retract (n:2 :n/up n:1))", 1),
        ("(assert (n:2 :n/up n:3))", 1),
        ("(retract (n:1 :n/lo 5))", 0),
    ] {
        replica.write(write).await?;
        replica.poll(&mut kept, &mut held).await?;
        assert_eq!(held, replica.rows(read).await?, "after {write}");
        assert_eq!(held.len(), rows, "after {write}: {held:?}");
    }
    Ok(())
}

/// Two replicas save one of the two rules each: once each has the other's,
/// both answer, with nothing set aside, and so does a read kept live.
#[dialog_common::test]
async fn it_takes_a_value_from_a_parent_by_a_pulled_rule() -> Result<()> {
    let read = "(select (?a :h/a ?x))";
    let facts = "(assert (n:1 :n/lo 3)) (assert (n:2 :n/up n:1)) (assert (n:3 :n/up n:2))";
    for [ours_saves, theirs_saves] in [[OWN, PARENTS], [PARENTS, OWN]] {
        let mut ours = Replica::open(&format!("{INHERITED}\n{facts}")).await?;
        let mut theirs = ours.sibling().await?;
        ours.write(ours_saves).await?;
        theirs.write(theirs_saves).await?;
        let mut kept = ours.keep(read)?;
        let mut held = Vec::new();
        ours.poll(&mut kept, &mut held).await?;
        ours.pull(&theirs).await?;
        theirs.pull(&ours).await?;
        ours.poll(&mut kept, &mut held).await?;
        let rows = ["(n:1 :h/a 3)", "(n:2 :h/a 3)", "(n:3 :h/a 3)"];
        assert_eq!(held, rows, "kept, ours {ours_saves}");
        for replica in [&ours, &theirs] {
            assert_eq!(replica.rows(read).await?, rows, "ours {ours_saves}");
            let errors = replica.rows("(select (?r :rule/error ?why))").await?;
            assert!(errors.is_empty(), "ours {ours_saves}: {errors:?}");
        }
    }
    Ok(())
}

/// A member that is a recursion of its own.
#[dialog_common::test]
async fn it_follows_a_member_that_recurs_itself() -> Result<()> {
    let rules = "(rule (deduce (?a :h/k* ?x)) (?a :n/u* ?x))
(rule (deduce (?a :h/k* ?x)) (?a :n/to* ?b) (?b :h/k* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :h/k* ?x))";
    let (next, to) = ("(assert (n:3 :n/next* n:2))", "(assert (n:2 :n/to* n:4))");
    let (base, gone) = ("(assert (n:4 :n/u* 1))", "(retract (n:4 :n/u* 1))");
    assert_eq!(followed(rules, &[next, to, base]).await?, 3);
    assert_eq!(followed(rules, &[next, to, base, gone]).await?, 0);
    Ok(())
}

/// Over generated rules and writes: a recursion whose members are derived
/// in several shapes, read positively, under `unless` and as optional.
#[dialog_common::test]
async fn a_standing_recursion_over_derived_members_holds_what_is_read_anew() -> Result<()> {
    generated(CLAIMS, "n", &["1", "2"]).await
}

/// The same where the relations are declared of several number types, and the
/// facts hold numbers those read as others: an integer, a float of the same
/// value and fractions, written through claims of `any`.
#[dialog_common::test]
async fn a_standing_recursion_over_numbers_of_several_types_holds_what_is_read_anew() -> Result<()>
{
    let mut claims = format!(
        "{CLAIMS}
(concept :raw/w :the app.n/w :as any)
(concept :raw/u :the app.n/u :as any)
(concept :raw/v :the app.n/v :as any)"
    );
    for name in ["h/i", "h/r", "h/one"] {
        let as_type = |kind: &str| format!(":{name} :the demo.{name} :as {kind})");
        let (natural, integer) = (as_type("natural"), as_type("integer"));
        assert!(claims.contains(&natural), "{name}");
        claims = claims.replace(&natural, &integer);
    }
    generated(&claims, "raw", &["1", "1.0", "1.5", "1.25", "2", "-1"]).await
}

/// Run generated programs over `claims`, whose facts are written through the
/// numbers' claims under `space` and hold `numbers`.
async fn generated(claims: &str, space: &str, numbers: &[&str]) -> Result<()> {
    let mut random = Random(0x5eed_1317);
    let mut stale = Vec::new();
    let mut held_rows = 0;
    for program in 0..PROGRAMS {
        let mut rules = vec![STEP.to_string()];
        let members = [
            "(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/to* ?b) (?b :n/u* ?x))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/to* ?b) (?b :h/j* ?x))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/u* ?x) (unless (?a :n/v* ?x)))",
            "(rule (deduce (?a :h/j* ?x)) (?a :n/v* ?x))",
            "(rule (deduce (?a :h/j* ?x)) (?a :n/v* ?x) (unless (?a :n/to* _)))",
            "(rule (deduce (?a :h/one ?x)) (?a :n/u* ?x-each) (?x = (max ?x-each)))",
            "(rule (deduce (?a :h/one ?x)) (?a :h/j* ?x-each) (?x = (min ?x-each)))",
            "(rule (deduce (?a :h/k* ?x)) (?a :n/v* ?x))",
            "(rule (deduce (?a :h/k* ?x)) (?a :n/to* ?b) (?b :h/k* ?x))",
        ];
        let heads = [
            "(rule (deduce (?a :h/r* ?x)) (?a :h/i* _) (?a :n/w* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/i* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/next* ?b) (?b :h/i* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (unless (?a :h/i* ?x)))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (unless (?a :h/j* _)))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (?a :h/j* (option ?y)))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/one ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/one _) (?a :n/w* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/k* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/next* ?b) (?b :h/r* ?x) (?b :h/j* _))",
        ];
        for _ in 0..2 + random.below(4) {
            rules.push(members[random.below(members.len())].to_string());
        }
        for _ in 0..1 + random.below(3) {
            rules.push(heads[random.below(heads.len())].to_string());
        }
        for at in (1..rules.len()).rev() {
            rules.swap(at, random.below(at + 1));
        }
        rules.dedup();
        let text = format!("{claims}\n{}", rules.join("\n"));
        let mut replica = Replica::open(&text).await?;
        let mut kept = replica.keep(READ)?;
        let mut held = Vec::new();
        replica.poll(&mut kept, &mut held).await?;
        let mut facts: Vec<String> = Vec::new();
        for step in 0..14 {
            let write = if !facts.is_empty() && random.below(5) < 2 {
                format!("(retract {})", facts.swap_remove(random.below(facts.len())))
            } else {
                let subject = 1 + random.below(4);
                let fact = match random.below(6) {
                    0 | 1 => {
                        let edge = ["n/next", "n/to"][random.below(2)];
                        format!("(n:{subject} :{edge}* n:{})", 1 + random.below(4))
                    }
                    _ => {
                        let name = ["w", "u", "v"][random.below(3)];
                        let number = numbers[random.below(numbers.len())];
                        format!("(n:{subject} :{space}/{name}* {number})")
                    }
                };
                if !facts.contains(&fact) {
                    facts.push(fact.clone());
                }
                format!("(assert {fact})")
            };
            replica.write(&write).await?;
            replica.poll(&mut kept, &mut held).await?;
            let anew = replica.rows(READ).await?;
            held_rows += anew.len();
            if held != anew {
                stale.push(format!(
                    "program {program}, step {step}, {write}: holds {held:?}, anew {anew:?}, over\n{text}\nwith {facts:?}"
                ));
                break;
            }
        }
    }
    assert!(held_rows > PROGRAMS, "the programs answer something");
    assert!(
        stale.is_empty(),
        "{} of {PROGRAMS} programs: {}",
        stale.len(),
        stale
            .iter()
            .take(4)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
    Ok(())
}

const PROGRAMS: usize = 400;

/// A record that a rule concludes of itself, over a value of one that is
/// stored and derived both: the kept read holds what is read anew, in
/// either order of the writes, whichever value is the greater.
#[dialog_common::test]
async fn it_follows_a_record_concluded_of_itself() -> Result<()> {
    let base = "(concept :n/m :the app.n/m :as text)
(concept :n/s :the app.n/s :as natural)
(concept :h/m :the demo.h/m :as text)
(concept :h/v :the demo.h/v :as natural)
(concept :c/k :the demo.c/k :as {:mark text :value natural})
(rule (deduce (?t :c/k* {:mark ?m :value ?v})) (?t :h/m ?m) (?t :h/v ?v))
(rule (deduce (?t :c/k* {:mark ?m :value ?v})) (?t :c/k* {:mark ?m :value ?v}))";
    let read = "(select (?t :c/k* {:mark ?m :value ?v}))";
    for rule in [
        "(rule (deduce (?t :c/k* {:mark ?m :value ?v})) (?t :n/m ?m) (?t :n/s ?v))",
        "(rule (deduce (?t :h/v ?v)) (?t :n/s ?v))",
    ] {
        for (stored, derived) in [(1, 2), (2, 1)] {
            let stored = format!("(assert (n:1 :h/v {stored}))\n(assert (n:1 :h/m \"a\"))");
            let derived = format!("(assert (n:1 :n/s {derived}))\n(assert (n:1 :n/m \"a\"))");
            for writes in [[&stored, &derived], [&derived, &stored]] {
                let mut replica = Replica::open(&format!("{base}\n{rule}")).await?;
                let mut kept = replica.keep(read)?;
                let mut held = Vec::new();
                replica.poll(&mut kept, &mut held).await?;
                for write in writes {
                    replica.write(write).await?;
                    replica.poll(&mut kept, &mut held).await?;
                    let anew = replica.rows(read).await?;
                    assert_eq!(held, anew, "after {write} of {writes:?}, over {rule}");
                }
                assert!(!held.is_empty(), "{writes:?}, over {rule}");
            }
        }
    }
    Ok(())
}

/// The rules of a link of one value that a derived member and the
/// recursion both follow.
const ELECTING: &str = "(concept :n/w :the app.n/w :as natural)
(concept :n/up :the app.n/up :as entity)
(concept :h/e :the demo.h/e :as entity)
(concept :h/r :the demo.h/r :as natural)
(rule (deduce (?a :h/e* ?b)) (?a :n/up ?b))
(rule (deduce (?a :h/r* ?x)) (?a :h/e* ?b) (?b :h/r* ?x))
(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x))
(assert (n:2 :n/w* 1))
(assert (n:4 :n/w* 4))";

/// A link of one value that two lines of the repository each claim: the
/// claim that is read moves as the other arrives, and moves back as it is
/// withdrawn, and the kept rows move with it.
#[dialog_common::test]
async fn it_follows_the_claim_a_pull_elects_under_a_derived_member() -> Result<()> {
    for (ours_to, theirs_to) in [("n:2", "n:4"), ("n:4", "n:2")] {
        for later in ["ours", "theirs"] {
            let mut ours = Replica::open(ELECTING).await?;
            let mut theirs = ours.sibling().await?;
            ours.write(&format!("(assert (n:3 :n/up {ours_to}))"))
                .await?;
            let mut kept = ours.keep(READ)?;
            let mut held = Vec::new();
            ours.poll(&mut kept, &mut held).await?;
            assert_eq!(held.len(), 3);
            // Another commit on a line makes its claim the later one.
            let ahead = if later == "ours" {
                &mut ours
            } else {
                &mut theirs
            };
            ahead.write("(assert (n:9 :n/w* 9))").await?;
            for write in ["assert", "retract"] {
                let write = format!("({write} (n:3 :n/up {theirs_to}))");
                theirs.write(&write).await?;
                ours.pull(&theirs).await?;
                ours.poll(&mut kept, &mut held).await?;
                assert_eq!(
                    held,
                    ours.rows(READ).await?,
                    "{write} over {ours_to}, {later}"
                );
                assert_eq!(held.iter().filter(|row| row.contains("n:3")).count(), 1);
            }
        }
    }
    Ok(())
}

/// The same link claimed in a layer over a stored one.
#[dialog_common::test]
async fn it_follows_the_claim_a_layer_elects_under_a_derived_member() -> Result<()> {
    let rules = ELECTING
        .replace(":n/up ?b)", ":n/up ?b :in _)")
        .replace(":n/w* ?x)", ":n/w* ?x :in _)");
    let mut replica = Replica::open(&rules).await?;
    replica.write("(assert (n:3 :n/up n:2))").await?;
    let mut kept = replica.keep(READ)?;
    let mut held = Vec::new();
    replica.poll(&mut kept, &mut held).await?;
    assert_eq!(held.len(), 3);
    for write in [
        "(assert (n:3 :n/up n:4 :in session:s))",
        "(retract (n:3 :n/up n:4 :in session:s))",
        "(assert (n:3 :n/up n:3 :in session:s))",
        "(retract (n:3 :n/up n:3 :in session:s))",
    ] {
        replica.write(write).await?;
        replica.poll(&mut kept, &mut held).await?;
        assert_eq!(held, replica.rows(READ).await?, "{write}");
    }
    assert_eq!(held.len(), 3);
    Ok(())
}

/// Over generated rules and writes on two lines, one pulling the other:
/// recursions whose members are derived from cells of one value that hold
/// a claim of each line.
#[dialog_common::test]
async fn a_standing_recursion_over_contested_cells_holds_what_is_read_anew() -> Result<()> {
    let mut random = Random(0x5eed_1422);
    let mut stale = Vec::new();
    let mut held_rows = 0;
    for program in 0..CONTESTED {
        let members = [
            "(rule (deduce (?a :h/e* ?b)) (?a :n/up ?b))",
            "(rule (deduce (?a :h/e* ?b)) (?a :n/up ?c) (?c :n/up ?b))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/one ?x))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/up ?b) (?b :n/one ?x))",
            "(rule (deduce (?a :h/i* ?x)) (?a :n/w* ?x) (unless (?a :n/one ?x)))",
            "(rule (deduce (?a :h/j* ?x)) (?a :h/i* ?x))",
        ];
        let heads = [
            "(rule (deduce (?a :h/r* ?x)) (?a :h/e* ?b) (?b :h/r* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/i* ?x))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (unless (?a :h/j* ?x)))",
            "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x) (unless (?a :h/e* _)))",
            "(rule (deduce (?a :h/r* ?x)) (?a :h/j* _) (?a :n/one ?x))",
        ];
        let mut rules = vec![STEP.to_string(), members[0].to_string()];
        for _ in 0..1 + random.below(3) {
            rules.push(members[random.below(members.len())].to_string());
        }
        for _ in 0..1 + random.below(3) {
            rules.push(heads[random.below(heads.len())].to_string());
        }
        for at in (1..rules.len()).rev() {
            rules.swap(at, random.below(at + 1));
        }
        rules.dedup();
        let text = format!(
            "{CLAIMS}\n(concept :n/up :the app.n/up :as entity)\n(concept :n/one :the app.n/one :as natural)\n(concept :h/e :the demo.h/e :as entity)\n{}",
            rules.join("\n")
        );
        let mut ours = Replica::open(&text).await?;
        let mut theirs = ours.sibling().await?;
        let mut kept = ours.keep(READ)?;
        let mut held = Vec::new();
        ours.poll(&mut kept, &mut held).await?;
        let mut facts: Vec<String> = Vec::new();
        let mut writes = Vec::new();
        for step in 0..14 {
            let write = if !facts.is_empty() && random.below(4) == 0 {
                format!("(retract {})", facts.swap_remove(random.below(facts.len())))
            } else {
                let subject = 1 + random.below(4);
                let fact = match random.below(6) {
                    0..=2 => format!("(n:{subject} :n/up n:{})", 1 + random.below(4)),
                    3 => format!("(n:{subject} :n/one {})", 1 + random.below(3)),
                    4 => format!("(n:{subject} :n/w* {})", 1 + random.below(3)),
                    _ => format!("(n:{subject} :n/next* n:{})", 1 + random.below(4)),
                };
                if !facts.contains(&fact) {
                    facts.push(fact.clone());
                }
                format!("(assert {fact})")
            };
            if random.below(2) == 0 {
                ours.write(&write).await?;
                writes.push(write);
            } else {
                theirs.write(&write).await?;
                writes.push(format!("theirs {write}"));
            }
            if random.below(2) == 0 {
                ours.pull(&theirs).await?;
                writes.push("pull".into());
            }
            ours.poll(&mut kept, &mut held).await?;
            let anew = ours.rows(READ).await?;
            held_rows += anew.len();
            if held != anew {
                stale.push(format!(
                    "program {program}, step {step}: holds {held:?}, anew {anew:?}, over\n{text}\nafter {writes:#?}"
                ));
                break;
            }
        }
    }
    assert!(held_rows > CONTESTED, "the programs answer something");
    assert!(
        stale.is_empty(),
        "{} of {CONTESTED} programs: {}",
        stale.len(),
        stale
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
    Ok(())
}

const CONTESTED: usize = 200;
