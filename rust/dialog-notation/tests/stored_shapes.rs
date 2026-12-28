//! A rule whose value is a record holding a count, a set or a list, stored
//! and read by a program that never saw its form: it answers what its
//! author's own program answers, asked once and kept live, and a rule reads
//! it as it reads any relation.

use anyhow::{Context, Result, bail};
use dialog_corpus::{Changes, Statement as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Checked, Error, Step, Syntax, answer, apply, check, phase};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::DeductiveRule;
use dialog_repository::Branch;
use dialog_repository::helpers::arrive;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :list/owner :the app.list/owner :as text)
(concept :item/list :the app.item/list :as entity)
(concept :item/title :the app.item/title :as text)
(concept :item/price :the app.item/price :as natural)
(concept :item/log :the app.item.log :as {text entity})
(concept :item/tag :the app.item/tag :as text)
(concept :item/part :the app.item/part :as entity)
(concept :item/rank :the app.item/rank :as any)
(concept :item/note :the app.item/note :as text)
(concept :list/shape :the app.list/shape :as any)
(concept :list/read :the app.list/read :as any)
"#;

const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries" :list/owner "Bob"))
(assert (l:2 :list/name "Hardware" :list/owner "Ann"))
(assert (l:3 :list/name "Empty" :list/owner "Bob"))
(assert (i:1 :item/list l:1 :item/title "Milk" :item/price 3))
(assert (i:2 :item/list l:1 :item/title "Eggs" :item/price 4))
(assert (i:3 :item/list l:2 :item/title "Nails" :item/price 3))
(assert (i:1 :item/note "fat"))
(assert (i:1 :item/tag* "cold"))
(assert (i:1 :item/tag* "white"))
(assert (i:2 :item/tag* "white"))
(assert (i:1 :item/part* i:3))
(assert (i:1 :item/part* i:2))
(assert (i:3 :item/part* i:1))
(assert (r:1 :item/list l:1 :item/rank 12))
(assert (r:2 :item/list l:1 :item/rank -4))
(assert (r:3 :item/list l:1 :item/rank "last"))
(assert (r:4 :item/list l:1 :item/rank 2.5))
(assert (r:5 :item/list l:1 :item/rank "by far"))
(assert (r:6 :item/list l:1 :item/rank 3))
"#;

/// What is written after the first answers, one document at a time: a row
/// changes, comes, goes and moves, and a list gains its first.
const CHANGES: [&str; 8] = [
    r#"(assert (i:1 :item/title "Oat milk"))"#,
    r#"(assert (i:4 :item/list l:3 :item/title "Salt" :item/price 1))"#,
    r#"(assert (i:3 :item/tag* "sharp"))"#,
    r#"(retract (i:1 :item/tag* "white"))"#,
    r#"(assert (i:2 :item/list l:2))"#,
    r#"(assert (l:1 :list/name "Food"))"#,
    r#"(assert (i:2 :item/note "free range"))"#,
    r#"(retract (i:1 :item/note "fat"))"#,
];

/// The premises every shape reads.
const ITEMS: &str = "(?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t)";

/// The shapes, each a head and its premises.
fn shapes() -> Vec<String> {
    let of = |value: &str, premises: &str| {
        format!("(rule (deduce (?l :list/shape {value})) {premises})")
    };
    vec![
        of("{:name ?n :many (count ?i)}", ITEMS),
        of("{:name ?n :titles (distinct ?t)}", ITEMS),
        of("{:name ?n :items [... (distinct ?t)]}", ITEMS),
        of("{:name ?n :items [... (distinct {:title ?t})]}", ITEMS),
        of(
            "{:name ?n :items [... (distinct {:title ?t :tags (count ?g)})]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:name ?n :items [... (distinct {:title ?t :tags [... (distinct ?g)]})]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:name ?n :items [... (distinct ?t)] :tags (distinct ?g)}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        // Rows in the order of a value: texts as texts stand, of any length,
        // and numbers as numbers do.
        of("{:items [... {?t {:title ?t}}]}", ITEMS),
        of(
            "{:items [... {?p {:title ?t}}]}",
            &format!("{ITEMS} (?i :item/price ?p)"),
        ),
        of(
            "{:items [... {?r {:rank ?r}}]}",
            "(?l :list/name _) (?i :item/list ?l) (?i :item/rank ?r)",
        ),
        // Rows that share nothing with what they stand under.
        of(
            "{:all [... (distinct ?a)]}",
            "(?l :list/name _) (?m :list/name ?a)",
        ),
        "(rule (deduce (all:lists :list/shape {:many (count ?l)})) (?l :list/name _))".into(),
        "(rule (deduce (all:lists :list/shape {:names [... (distinct ?n)]})) (?l :list/name ?n))"
            .into(),
        // Items grouped by what they share, with what those of a group have
        // inside: the item tells no group apart.
        of(
            "{:groups [... (distinct {:tag ?g :titles [... (distinct ?t)]})]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:groups [... (distinct {:tag ?g :many (count ?i)})]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:groups [... (distinct {:tag ?g :titles [... {?p {:item ?i :title ?t}}]})]}",
            &format!("{ITEMS} (?i :item/tag* ?g) (?i :item/price ?p)"),
        ),
        of(
            "{:groups [... (distinct {:tag ?g :items [... (distinct {:title ?t :notes [... \
             (distinct ?o)]})]})]}",
            &format!("{ITEMS} (?i :item/tag* ?g) (?i :item/note ?o)"),
        ),
        // Rows that share two values with what they stand under.
        of("{:name ?n :items [... (distinct [?n ?t])]}", ITEMS),
        // A count beside rows that show the item it reads the titles of.
        of("{:many (count ?t) :items [... (distinct [?t ?i])]}", ITEMS),
        // A count and rows of every item, beside rows of the notes there are.
        of(
            "{:many (count ?i) :all [... (distinct ?t)] :noted [... (distinct ?o)]}",
            &format!("{ITEMS} (?i :item/note (option ?o))"),
        ),
    ]
}

/// What a failure of the pinned rules asks for.
const FORMAT: &str = "how a shape becomes rules is a stored format: a view stored before is drawn \
                      only while its form comes to these. Do not write the new rules here. Keep \
                      the old way beside the new one and give the new one a version \
                      (`src/view/stored.rs`)";

/// `text` with each of its variables under another name, which stands in
/// another order among the others.
fn renamed(text: &str, name: impl Fn(char) -> String) -> String {
    let mut parts = text.split('?');
    let mut renamed = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let mut rest = part.chars();
        renamed.push('?');
        renamed.extend(rest.next().map(&name));
        renamed.push_str(rest.as_str());
    }
    renamed
}

/// A shape an earlier release took, whose rows are tuples with a part that may
/// be missing, and what it stored it as.
const PAIRED: (&str, [&str; 4]) = (
    "(rule (deduce (?l :list/shape {:many (count ?i) :all [... (distinct ?t)] \
     :noted [... (distinct [?i ?o])]})) \
     (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t) (?i :item/note (option ?o)))",
    [
        "rule:3iBsecxCHfLmqAEgUdoAfVer9yS4zGXVAPYjCqkFDDqu",
        "rule:EborWS4VopW96NDo1NJdmmwRck8Ycczri8ZaQDQGCkCo",
        "rule:BNNCRNTSJ2FszG9bepfny97g4rNHNHo22P8zBzDLUY57",
        "rule:DpGk388yZSkZi4pNwYyYqqoUD6iVLLzpbcs52pRe2rfc",
    ],
);

/// What each of [`shapes`] is stored as, the author's rule last. A form
/// another program stored is drawn only where it still compiles to the very
/// rule it stands beside, so a change here leaves what every branch holds
/// undrawn, and is one to what a replica stores.
const STORED: &[&[&str]] = &[
    &[
        "rule:BNNCRNTSJ2FszG9bepfny97g4rNHNHo22P8zBzDLUY57",
        "rule:5qk2mukNmrfTfc3JQgany9NCsc27kUWKxJDzsyZPpmZW",
    ],
    &[
        "rule:DYRgm6R7a4xaafwx2qzerf77t8xbehLh3ygSYNqZxhz4",
        "rule:HgGG6XNyJwg7K5uaZ16vbWoexCqXeGLojTyVW8Nr8q3J",
    ],
    &[
        "rule:EborWS4VopW96NDo1NJdmmwRck8Ycczri8ZaQDQGCkCo",
        "rule:FDaK5VimC184TuAdgP5qKW5cZZG1MJLTKXe8g5tWCxbr",
    ],
    &[
        "rule:9jC2Xhi8NuAsUBNFS7HJvhzGzcUAMssUF4kdPuDgaEcK",
        "rule:69wA7tKE1qRMGumB3i83pX7V1FxMCiPuWVXZXM4cj8T3",
    ],
    &[
        "rule:6N12B6meR6Rwey2ZvAgECsuRscAPhG375dqUVisPE5Ys",
        "rule:Dc14C4kvA6ftWvuHB8dRQruJ7duUonTPsJzbhjePqWp2",
        "rule:2NVdxiT2bFNnw5tpw8tkMbLPop8jKugoWQiqGGATLK7m",
    ],
    &[
        "rule:3pfMJ7taN5zgprdt4MqqqdHdZ58RHgYcNDQWpAQgiuE6",
        "rule:Eb3kJR58VuYLSgwAnYaCobBWxfJWjjVPgVd48Swo9aVT",
        "rule:AZWitx5P7MvFDMN6EWtntoaHerRZt3jMGB4x5vCC4zhU",
    ],
    &[
        "rule:5e411LWypN8MaGALP11fgedp98TZ9oDAnwdvQ5Hp8ah2",
        "rule:joFLYttc3M64tGb3u7zzjmdamKVsJoDJQZkxJReoaqB",
        "rule:85qsSRWp6jxsR3kgFmE6b4PrKSX7y7zed7miPz18oVyi",
    ],
    &[
        "rule:5Eci24d5yahSDnDEyJ5UVFFGTmJ92EVWhhL4EtEnmTMY",
        "rule:5juFnZ7c7ZYt83Hyg5xDNNEXhDV9TmUN18VdvFABnoS8",
    ],
    &[
        "rule:5cZaea7e8eeESvkTnSM6MMpZEWcRfq1PWi7sp33xVMgu",
        "rule:A9uanyT7FpXnCUQqeJapTFNGLXxn19qaxXw67AWfkWWi",
    ],
    &[
        "rule:4BYvJU4vtFw2ovSi1dEobK2dayihyXuKfTZteFMKxw3y",
        "rule:Ah9YkyAvwUMd1vavZWJpp71rpQgkwwDHmRhKT3gHcYnx",
    ],
    &[
        "rule:A6MbraDXr2hQvyTy2L1Hsd8MxpBYpL32iDDJBgLf5Xgi",
        "rule:3o9rsCZS4SJ52ctXGrtoGvpCymhqEc8dRqXdftWYaM9i",
    ],
    &[
        "rule:Fdgpy8u1tpcRzSujAvPVgeSwoePpSwKZ87dnoQnx2GMT",
        "rule:3yUR48aQkTdrZd9AiymJ9qtYQgM6uxpkBw5soPvU3aDY",
    ],
    &[
        "rule:A6MbraDXr2hQvyTy2L1Hsd8MxpBYpL32iDDJBgLf5Xgi",
        "rule:3qFCiZHvDrMwvKdRbdHUQWTpwVJyfyCnXQBXZR1ruRpZ",
    ],
    &[
        "rule:CuvDaCXCYQQnwrANcT92zC7SLD85xtq5NwUjLJX2zFbB",
        "rule:EiCEkfYCMBZqhLHWC2JjsBP7K2HvfmBqTRnyswBmQzUr",
        "rule:3e3V4geQpKmcGp3HkhG5PqxhDw8eQ1AXTdR9mCcyDEwp",
    ],
    &[
        "rule:CcDVi88zUHSyRCtbnzVpD5io89rbbQstdh2sfdo7DGg7",
        "rule:6ALSkiqKy1JrPSDfewKHUEadvb1Vf9CyPCYCm8vhpgDz",
        "rule:2sWJ1C7NxADeztmpN5wsWM4h2PsmScqfttaffSkHPLeP",
    ],
    &[
        "rule:CYAu7RUQC85V9Yu9eVWbLFhCqTAczfnXQiXkVCrusXUF",
        "rule:Hm1hJqkGfw65JdYrKPteEMJKAidVKFEwtSzvGS2kNtmY",
        "rule:GLg9kJ2zJ5neeTemFKmZGNru2HgRv8A17kf7iLGLgWr5",
    ],
    &[
        "rule:9K3EzocJnTGWAoVuWd65RMmGq1nTa9KZsNiKHdzWRSsP",
        "rule:4nMAxkCVCUJCzEWAbraZPQWCc6CBoxaRn67yetSj9ECJ",
        "rule:2Zt2TLTTa9dktKAW1x74STYqGoxUY9PWrRHvUXTaciDu",
        "rule:2WCedSUkRNP8DcS3JeYCkvJUjQ7kDZoGNmuKTP7VV3UU",
    ],
    &[
        "rule:8rPHj5kxLdNMrWcnn3Ud7zsEUoievWiaLEEdrwSCkUxa",
        "rule:GQezNnK4ktkJ2S1Dv2zNEsmiPvVEPb6kKbTJ8qQ9Kjwx",
    ],
    &[
        "rule:HizciP398Na38x6dMtgN6uHLm3Zmuy6MXWGkde69fLvV",
        "rule:HsQ53iZXSFMhM3ThJLyL8F6f4o3iuU3cdxsG8LMUDBSw",
        "rule:6T7q3AJkRsbRGnGLbef8bH7hGYNAC7yuraNorFjbPZ49",
    ],
    &[
        "rule:45MDpiFfLr7xsuA7BR3EG2V3M8CHYmHF2SAYonXyBBnb",
        "rule:ApwB5bvF9iYRTuHhtVxKQu912xbWP5GzrUVunNgs2Rh8",
        "rule:72vbL5pjSwg2fudben58KSboZaTDhzLyFEVtF5iyccCJ",
        "rule:8QZnpKeZ9jZRZTkdZU5Mpuxts1hK1JvYjnB5rfaB59wY",
    ],
];

struct Program<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?,
            env,
        };
        program.write(CLAIMS).await?;
        Ok(program)
    }

    async fn check(&self, text: &str) -> Result<Checked> {
        let checked = check(&self.analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        Ok(checked)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = self.check(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env)
            .await
            .with_context(|| text.to_string())?;
        Ok(())
    }

    async fn rows(&self, text: &str) -> Result<Vec<Syntax>> {
        let checked = self.check(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?);
        }
        Ok(rows)
    }

    async fn ask(&self, text: &str) -> Result<Vec<Value>> {
        values(&self.rows(text).await?)
    }

    /// `text`, a select of what is stored, kept live.
    async fn keep(&self, text: &str) -> Result<Standing> {
        let checked = self.check(text).await?;
        let [Step::Query(query)] = checked.steps() else {
            bail!("{text}: no select of what is stored");
        };
        Ok(Live::from(self.branch).standing(&**query)?)
    }
}

/// The values `rows` are, in one order: a record's fields are in none.
fn values(rows: &[Syntax]) -> Result<Vec<Value>> {
    let mut values = rows
        .iter()
        .map(Syntax::value)
        .collect::<Result<Vec<_>, _>>()?;
    values.sort_by_key(|value| value.reference().as_bytes().to_vec());
    Ok(values)
}

#[dialog_common::test]
fn it_stores_each_shape_as_it_did() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let told = dialog_notation::compiler::check(&analyzer, CLAIMS);
    analyzer.applied(&told);
    let mut stored = Vec::new();
    for shape in shapes() {
        let checked = dialog_notation::compiler::check(&analyzer, &shape);
        let rules = checked.steps().iter().find_map(|step| match step {
            Step::Shaped(shaped) => Some(&shaped.stored),
            _ => None,
        });
        let rules = rules.with_context(|| shape.clone())?;
        stored.push(
            rules
                .iter()
                .map(|rule| rule.this().to_string())
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(stored, STORED, "{FORMAT}");
    let (paired, expected) = PAIRED;
    let rules = unrefused(paired)?;
    let stored: Vec<String> = rules.iter().map(|rule| rule.this().to_string()).collect();
    assert_eq!(stored, expected, "{FORMAT}");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_stored_shape_as_its_author_does_asked_and_live() -> Result<()> {
    const SELECT: &str = "(select (?l :list/shape ?v))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, shape) in shapes().iter().enumerate() {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(shape).await?;
        author.write(FACTS).await?;

        let reader = Program::open(&branch, &env).await?;
        let mut live = reader.keep(SELECT).await?;
        let first = author.ask(SELECT).await?;
        assert!(!first.is_empty(), "{shape}");
        assert_eq!(reader.ask(SELECT).await?, first, "{shape}");
        let mut shown = live.poll(&env).await?.context("the first answers")?;
        assert_eq!(values(&shown)?, first, "{shape}");
        for change in CHANGES {
            author.write(change).await?;
            let now = author.ask(SELECT).await?;
            assert_eq!(reader.ask(SELECT).await?, now, "{shape} after {change}");
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
            assert_eq!(values(&shown)?, now, "{shape} kept live after {change}");
        }
    }
    Ok(())
}

/// A shape nested deeper than a replica reads back is refused where it is
/// written, not by the commit, and nothing of it is kept.
#[dialog_common::test]
async fn it_refuses_a_shape_no_replica_reads_back() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("deep").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let nested = |deep: usize| {
        let (open, close) = ("{:in ".repeat(deep), "}".repeat(deep));
        format!("(rule (deduce (?l :list/shape {{:n (count ?i) :in {open} ?n {close}}})) {ITEMS})")
    };
    let head = branch.revision();
    let checked = check(&author.analyzer, &branch, &nested(58), &env).await?;
    let refused: Vec<_> = checked.refusals().map(|said| &*said.message).collect();
    assert!(
        matches!(refused[..], [said] if said.contains("nested too deep")),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), head);
    author.write(&nested(30)).await?;
    author.write(FACTS).await?;
    let select = "(select (?l :list/shape ?v))";
    let reader = Program::open(&branch, &env).await?;
    assert_eq!(reader.ask(select).await?, author.ask(select).await?);
    Ok(())
}

/// A rule of the reader's own, over a shape it never saw: a count to
/// compare, a list to be rid of and a whole record, each live.
#[dialog_common::test]
async fn it_reads_a_stored_shape_in_a_rule_of_its_own() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let shapes = shapes();
    for (at, (shape, rule, first, then)) in [
        (
            &shapes[0],
            "(rule (deduce (?l :list/read* ?n)) (?l :list/shape {:name ?n :many ?m}) (?m > 1))",
            vec!["Groceries"],
            vec!["Hardware"],
        ),
        (
            &shapes[2],
            r#"(rule (deduce (?l :list/read* ?n)) (?l :list/shape {:name ?n :items ?all}) (unless (?all = [])))"#,
            vec!["Groceries", "Hardware"],
            vec!["Empty", "Groceries", "Hardware"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(shape).await?;
        author.write(FACTS).await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(rule).await?;
        let mut live = reader.keep("(select (?l :list/read* ?n))").await?;
        let names = |rows: &[Syntax]| {
            let mut said: Vec<String> = rows.iter().map(ToString::to_string).collect();
            said.sort_by_key(|row| row.split('"').nth(1).map(str::to_string));
            said
        };
        let holds = |rows: &[String], expected: &[&str]| {
            rows.len() == expected.len()
                && rows.iter().zip(expected).all(|(row, name)| row.contains(name))
        };
        let mut shown = live.poll(&env).await?.context("the first answers")?;
        assert!(holds(&names(&shown), &first), "{rule}: {shown:?}");
        for change in &CHANGES[..5] {
            author.write(change).await?;
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
        }
        assert!(holds(&names(&shown), &then), "{rule}: {shown:?}");
    }
    Ok(())
}

/// A count, a set and rows say of a list what they say alone, whatever rows
/// beside them show and whether an item has a value for it: only a row that
/// is a missing value is left out, and a record holds it absent.
#[dialog_common::test]
async fn it_says_beside_rows_of_a_missing_value_what_it_says_alone() -> Result<()> {
    let noted = format!("{ITEMS} (?i :item/note (option ?o))");
    let every = "(select (l:1 :list/shape {:x ?x}))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (field, expected)) in [
        ("(count ?i)", "2"),
        ("(distinct ?t)", "#{\"Eggs\" \"Milk\"}"),
        ("[... {?t ?t}]", "[\"Eggs\" \"Milk\"]"),
        ("[... {?t {:v ?o}}]", "[{} {:v \"fat\"}]"),
    ]
    .into_iter()
    .enumerate()
    {
        for (nth, rows) in [
            "[... (distinct ?o)]",
            "[... (distinct {:i ?i :o ?o})]",
            "[... (distinct [?t {:o ?o}])]",
        ]
        .into_iter()
        .enumerate()
        {
            let branch = repo.branch(format!("noted{at}-{nth}")).open();
            let branch = branch.perform(&env).await?;
            let mut author = Program::open(&branch, &env).await?;
            author.write(FACTS).await?;
            author
                .write(&format!(
                    "(rule (deduce (?l :list/shape {{:rows {rows} :x {field}}})) {noted})"
                ))
                .await?;
            // What is stored says it, to a program that never read the form.
            let reader = Program::open(&branch, &env).await?;
            let checked = reader.check(every).await?;
            let mut said = Vec::new();
            for form in answer(&branch, &checked, &env).await.forms {
                said.extend(form.answered?.iter().map(ToString::to_string));
            }
            // The rows too are what the program that wrote the rule answers.
            let whole = "(select (l:1 :list/shape ?value))";
            let written = author.ask(whole).await?;
            assert_eq!(written, reader.ask(whole).await?, "{field} beside {rows}");
            assert!(
                matches!(&said[..], [row] if row.contains(&format!(":x {expected}"))),
                "{field} beside {rows}: {said:?}"
            );
        }
    }
    Ok(())
}

/// What the author calls a variable is no part of what a shape is stored as.
#[dialog_common::test]
fn it_stores_a_shape_alike_whatever_its_variables_are_called() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let told = dialog_notation::compiler::check(&analyzer, CLAIMS);
    analyzer.applied(&told);
    let rules = |text: &str| -> Result<Vec<_>> {
        let checked = dialog_notation::compiler::check(&analyzer, text);
        match checked.steps() {
            [Step::Shaped(shaped)] => Ok(shaped.stored.iter().map(|rule| rule.this()).collect()),
            _ => bail!("{text}: {:?}", checked.diagnostics()),
        }
    };
    let turned = |by: u8| {
        move |name: char| {
            let at = (name as u8 - b'a' + by) % 26;
            format!("{}x", char::from(b'a' + at))
        }
    };
    let backwards = |name: char| format!("{}y", char::from(b'z' - (name as u8 - b'a')));
    // Two items of one title, told apart by how many tags are read of each,
    // or by which of them is counted.
    let tagged = "(?l :list/name _) (?a :item/list ?l) (?b :item/list ?l) (?a :item/title ?t) \
                  (?b :item/title ?t) (?b :item/tag* ?e)";
    let alike = [
        format!(
            "(rule (deduce (?l :list/shape {{:titles [... (distinct ?t)]}})) {tagged} \
             (?a :item/tag* ?c) (?a :item/tag* ?d))"
        ),
        format!(
            "(rule (deduce (?l :list/shape {{:titles [... (distinct {{:title ?t :many (count ?a)}})]}})) \
             {tagged} (?a :item/tag* ?c))"
        ),
        // Which of two entries comes first says which of two items does.
        "(rule (deduce (?l :list/shape {:keys [... {?k {:key ?k}}]})) (?l :list/name _) \
         (?p :item/list ?l) (?q :item/list ?l) (?p :item/log {?k ?a}) (?q :item/log {?k ?b}))"
            .to_string(),
    ];
    for shape in shapes().into_iter().chain(alike) {
        let stored = rules(&shape)?;
        for by in [5, 11, 17] {
            let other = renamed(&shape, turned(by));
            assert_eq!(rules(&other)?, stored, "{shape}\n{other}");
        }
        let other = renamed(&shape, backwards);
        assert_eq!(rules(&other)?, stored, "{shape}\n{other}");
    }
    Ok(())
}

/// What stands beside rows says what it says alone: a count, a set or rows of
/// a variable that the rows beside show with another, which ties both to the
/// list. Read without what ties them, it is of every list.
#[dialog_common::test]
async fn it_says_beside_rows_what_it_says_alone() -> Result<()> {
    let priced = format!("{ITEMS} (?i :item/price ?p)");
    let tagged = format!("{ITEMS} (?i :item/tag* ?g)");
    let parted = format!("{ITEMS} (?i :item/part* ?j) (?j :item/title ?u)");
    let cases = [
        ("(count ?t)", "[... (distinct [?t ?i])]", ITEMS),
        ("(count ?i)", "[... (distinct [?t ?i])]", ITEMS),
        ("(distinct ?t)", "[... (distinct [?t ?i])]", ITEMS),
        ("[... (distinct ?t)]", "[... (distinct [?t ?i])]", ITEMS),
        ("[... {?t {:title ?t}}]", "[... (distinct [?t ?i])]", ITEMS),
        // Of what the rows alone read too: both are of the items that have it.
        ("(count ?t)", "[... (distinct [?t ?p ?i])]", &*priced),
        ("(distinct ?p)", "[... (distinct [?t ?p ?i])]", &*priced),
        (
            "(count ?g)",
            "[... (distinct {:item ?i :tag ?g})]",
            &*tagged,
        ),
        // Of rows two levels down.
        (
            "(count ?t)",
            "[... (distinct {:item ?i :tags [... (distinct [?g ?t])]})]",
            &*tagged,
        ),
        // Of an item the rows beside read, and the rows in them.
        (
            "[... (distinct [?i ?t])]",
            "[... (distinct {:title ?t :parts [... (distinct ?u)]})]",
            &*parted,
        ),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let beside = "(select (?l :list/shape {:x ?x}))";
    let alone = "(select (?l :list/read {:x ?x}))";
    for (at, (field, rows, premises)) in cases.into_iter().enumerate() {
        let branch = repo.branch(format!("beside{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(FACTS).await?;
        for rule in [
            format!("(rule (deduce (?l :list/shape {{:rows {rows} :x {field}}})) {premises})"),
            format!("(rule (deduce (?l :list/read {{:x {field}}})) {premises})"),
        ] {
            author.write(&rule).await?;
        }
        let reader = Program::open(&branch, &env).await?;
        let mut live = reader.keep(beside).await?;
        let mut shown = Vec::new();
        for change in [""].into_iter().chain(CHANGES) {
            author.write(change).await?;
            let said = format!("{field} beside {rows} after {change}");
            let expected = each(&reader.rows(alone).await?);
            assert!(!expected.is_empty(), "{said}");
            assert_eq!(each(&reader.rows(beside).await?), expected, "{said}");
            assert_eq!(each(&author.rows(beside).await?), expected, "{said}");
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
            assert_eq!(each(&shown), expected, "{said}, kept live");
        }
    }
    Ok(())
}

/// The subject of each of `rows` and what its field `:x` holds, as text.
fn each(rows: &[Syntax]) -> Vec<String> {
    let mut each: Vec<_> = rows
        .iter()
        .map(|row| {
            let row = row.to_string();
            let subject = row.split(' ').next().unwrap_or_default();
            // `:x` is the last field written, whatever stands before it.
            let field = row.split_once(":x ").map_or("", |(_, field)| field);
            format!("{subject} {field}")
        })
        .collect();
    each.sort();
    each
}

/// Two members of a record that may be missing, and one that is always there.
const LINES: &str = "
(concept :list/lines :the app.list/lines
  :as {:text text :note (option text) :price (option natural)})
(concept :list/pair :the app.list/pair :as any)";

/// Reads a line of a list.
const LINE: &str = "(?l :list/name _)
  (?l :list/lines* {:text ?t :note (option ?n) :price (option ?p)})";

/// What a program that writes a rule answers of members that may be missing is
/// what one that reads it answers, with each of them there, missing and taken
/// back, asked once and live: a record leaves such a member out, and a list of
/// single values has no entry for it.
#[dialog_common::test]
async fn it_leaves_out_a_member_that_is_missing_as_its_author_does() -> Result<()> {
    const SELECT: &str = "(select (l:1 :list/shape ?v))";
    let line = |rest: &str| format!(r#"(l:1 :list/lines* {{:text "Milk"{rest}}})"#);
    let lines = [
        line(""),
        line(r#" :note "fat""#),
        line(" :price 3"),
        line(r#" :note "fat" :price 3"#),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (value, of_none, of_note)) in [
        (
            "[... (distinct {:text ?t :note ?n :price ?p})]",
            r#"[{:text "Milk"}]"#,
            r#"[{:text "Milk" :note "fat"}]"#,
        ),
        (
            "[... (distinct {:text ?t :notes [... (distinct ?n)]})]",
            r#"[{:text "Milk" :notes []}]"#,
            r#"[{:text "Milk" :notes ["fat"]}]"#,
        ),
        ("[... (distinct ?n)]", "[]", r#"["fat"]"#),
        (
            "[... (distinct [?t {:note ?n}])]",
            r#"[["Milk" {}]]"#,
            r#"[["Milk" {:note "fat"}]]"#,
        ),
        (
            "[... {?t [... (distinct {:note ?n :price ?p})]}]",
            "[[{}]]",
            r#"[[{:note "fat"}]]"#,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo
            .branch(format!("left{at}"))
            .open()
            .perform(&env)
            .await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(LINES).await?;
        author
            .write(&format!(
                "(rule (deduce (?l :list/shape {{:all {value}}})) {LINE})"
            ))
            .await
            .with_context(|| value.to_string())?;
        author
            .write(r#"(assert (l:1 :list/name "Groceries"))"#)
            .await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(LINES).await?;
        let mut live = reader.keep(SELECT).await?;
        let mut shown = live.poll(&env).await?.unwrap_or_default();
        // Each line alone, in turn, and then beside one another.
        let alone = lines
            .iter()
            .flat_map(|line| [format!("(assert {line})"), format!("(retract {line})")]);
        let beside = lines.iter().map(|line| format!("(assert {line})"));
        for (step, change) in alone.chain(beside).enumerate() {
            author.write(&change).await?;
            let now = author.rows(SELECT).await?;
            assert_eq!(
                reader.ask(SELECT).await?,
                values(&now)?,
                "{value} after {change}"
            );
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
            assert_eq!(
                values(&shown)?,
                values(&now)?,
                "{value} live after {change}"
            );
            let expected = match step {
                0 => of_none,
                2 => of_note,
                _ => continue,
            };
            let said: Vec<String> = now.iter().map(ToString::to_string).collect();
            let expected = format!("(l:1 :list/shape {{:all {expected}}})");
            assert_eq!(
                values(&now)?,
                values(&[Syntax::try_from(&dialog_notation::read(&expected)?[0])?])?,
                "{value}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A tuple cannot say that a part is missing, so one with a part that may be
/// is refused where it is written, wherever it stands, and nothing is kept of
/// it. What the refusal says to write is taken, and so is a part that another
/// premise needs. An element of a page is no such tuple.
#[dialog_common::test]
async fn it_refuses_a_tuple_with_a_part_that_may_be_missing() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("pairs").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(LINES).await?;
    let shape = |value: &str| format!("(rule (deduce (?l :list/shape {value})) {LINE})");
    let head = branch.revision();
    for (text, tuple, part) in [
        (shape("{:all [... (distinct [?n ?t])]}"), "[?n ?t]", "?n"),
        (shape("{:all [... {?t [?t ?p]}]}"), "[?t ?p]", "?p"),
        (
            shape("{:all [... (distinct {:in [?t [?n]]})]}"),
            "[?n]",
            "?n",
        ),
        (
            format!("(rule (deduce (?l :list/pair* [?t ?n])) {LINE})"),
            "[?t ?n]",
            "?n",
        ),
        (
            format!("(rule (deduce (?l :list/pair* [?t ?m])) {LINE} (?n = ?m))"),
            "[?t ?m]",
            "?m",
        ),
        (
            format!("(rule (deduce (?l :list/pair* {{:in [?n ?t]}})) {LINE})"),
            "[?n ?t]",
            "?n",
        ),
        (
            format!("(rule {LINE} (assert (?l :list/pair* [?t ?n])))"),
            "[?t ?n]",
            "?n",
        ),
    ] {
        let checked = check(&author.analyzer, &branch, &text, &env).await?;
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(&refused[..], [said] if matches!(&said.refusal,
                Some(Error::PartMissing(found, of, _)) if found == tuple && of == part)),
            "{text}: {refused:?}"
        );
        assert_eq!(branch.revision(), head, "{text}");
    }

    author.write(FACTS).await?;
    author
        .write(
            r#"(assert (l:1 :list/lines* {:text "Milk"}))
               (assert (l:1 :list/lines* {:text "Eggs" :note "free range"}))"#,
        )
        .await?;
    let coalesced = r#"({:source ?n :fallback "none"} coalesce ?value)"#;
    for (at, (value, more, expected)) in [
        (
            "{:all [... (distinct {:n (option ?n) :t ?t})]}",
            "",
            r#"{:all [{:t "Milk"} {:n "free range" :t "Eggs"}]}"#,
        ),
        (
            "{:all [... {?t [?value ?t]}]}",
            coalesced,
            r#"{:all [["free range" "Eggs"] ["none" "Milk"]]}"#,
        ),
        (
            "{:all [... (distinct [?n ?t])]}",
            "(text ?n)",
            r#"{:all [["free range" "Eggs"]]}"#,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        author
            .write(&format!(
                "(concept :to/shape{at} :the app.to/shape{at} :as any)
                 (rule (deduce (?l :to/shape{at} {value})) {LINE} {more})"
            ))
            .await?;
        let select = format!("(select (l:1 :to/shape{at} ?v))");
        let written = author.rows(&select).await?;
        let reader = Program::open(&branch, &env).await?;
        assert_eq!(reader.ask(&select).await?, values(&written)?);
        let said = |text: &str| {
            let mut letters: Vec<char> = text.chars().collect();
            letters.sort();
            letters
        };
        assert!(
            matches!(&written[..], [row] if said(&row.to_string())
                == said(&format!("(l:1 :to/shape{at} {expected})"))),
            "{value}: {written:?}"
        );
    }
    // The pairs alone, beside a count of all: a rule of their own.
    author
        .write(&format!(
            "(concept :item/noted :the app.item/noted :as any)
             (rule (deduce (?i :item/noted [?t ?o])) (?i :item/title ?t) (?i :item/note ?o))
             (rule (deduce (?l :list/shape {{:many (count ?i) :noted [... (distinct ?pair)]}}))
               {ITEMS} (?i :item/noted (option ?pair)))"
        ))
        .await?;
    let select = "(select (l:1 :list/shape {:many ?m :noted ?p}))";
    let written = author.rows(select).await?;
    let said: Vec<String> = written.iter().map(ToString::to_string).collect();
    assert!(
        matches!(&said[..], [row] if row.contains(":many 2")
            && row.contains(r#":noted [["Milk" "fat"]]"#)),
        "{said:?}"
    );
    let reader = Program::open(&branch, &env).await?;
    assert_eq!(reader.ask(select).await?, values(&written)?);
    author
        .write(&format!(
            "(view/html (?l :list/view [:ul ... (distinct [:li ?t [:b ?n]])]) {LINE})"
        ))
        .await
}

/// The rules `text` is stored as by a program that refuses no tuple.
fn unrefused(text: &str) -> Result<Vec<DeductiveRule>> {
    let mut relations = phase::Relations::new();
    let forms = phase::read(&format!("{CLAIMS}{LINES}{text}"))?;
    let refused = phase::declare(&forms, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let [form] = &phase::read(text)?[..] else {
        bail!("one rule: {text}");
    };
    let core = phase::expand(form).map_err(|(_, error)| error)?;
    let resolved = phase::resolve(&core.context("a core form")?, &relations);
    let primitive = resolved.map_err(|(_, error)| error)?.primitive;
    let mut stored = Vec::new();
    for step in phase::compile(&primitive)?.steps {
        match step {
            Step::Shaped(shaped) => stored.extend(shaped.stored.iter().cloned()),
            Step::Deduce(rule) => stored.push(*rule),
            _ => {}
        }
    }
    Ok(stored)
}

/// A rule a peer stored whose tuple has a part that may be missing is refused
/// nowhere: the tuple is there where its parts are, and what else the branch
/// holds answers as before.
#[dialog_common::test]
async fn it_answers_a_peers_tuple_with_a_part_that_may_be_missing() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (value, relation, expected)) in [
        (
            "{:all [... (distinct [?n ?t])]}",
            "shape",
            r#"(l:1 :list/shape {:all [["fat" "Milk"]]})"#,
        ),
        ("[?n ?t]", "pair*", r#"(l:1 :list/pair* ["fat" "Milk"])"#),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo
            .branch(format!("peer{at}"))
            .open()
            .perform(&env)
            .await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(LINES).await?;
        reader.write(FACTS).await?;
        reader
            .write(
                r#"(assert (l:1 :list/lines* {:text "Eggs"}))
                   (assert (l:1 :list/lines* {:text "Milk" :note "fat"}))"#,
            )
            .await?;
        let names = "(select (?l :list/name ?n))";
        let before = reader.ask(names).await?;
        let rules = unrefused(&format!(
            "(rule (deduce (?l :list/{relation} {value})) {LINE})"
        ))?;
        assert!(!rules.is_empty(), "{value}");
        let mut changes = Changes::new();
        for rule in rules {
            rule.assert(&mut changes);
        }
        arrive(&branch, &env, changes).await?;
        let select = format!("(select (l:1 :list/{relation} ?v))");
        for _ in 0..2 {
            let rows: Vec<String> = reader
                .rows(&select)
                .await?
                .iter()
                .map(ToString::to_string)
                .collect();
            assert_eq!(rows, [expected], "{value}");
            assert_eq!(reader.ask(names).await?, before, "{value}");
            // And in a program started after it arrived.
            reader = Program::open(&branch, &env).await?;
            reader.write(LINES).await?;
        }
    }
    Ok(())
}
