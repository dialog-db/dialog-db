//! A rule whose value is a record holding a count, a set or a list, stored
//! and read by a program that never saw its form: it answers what its
//! author's own program answers, asked once and kept live, and a rule reads
//! it as it reads any relation.

use anyhow::{Context, Result, bail};
use dialog_corpus::Value;
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Checked, Step, Syntax, answer, apply, check, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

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
        // A count and rows of every item, beside rows of those with a note.
        of(
            "{:many (count ?i) :all [... (distinct ?t)] :noted [... (distinct [?i (option ?o)])]}",
            &format!("{ITEMS} (?i :item/note (option ?o))"),
        ),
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
        // Titles in the order of a price, each item once however many tags it is
        // found by.
        of(
            "{:titles [... {?p ?t}]}",
            &format!("{ITEMS} (?i :item/tag* _) (?i :item/price ?p)"),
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

/// What each of [`shapes`] is stored as, one rule. A form
/// another program stored is drawn only where it still compiles to the very
/// rule it stands beside, so a change here leaves what every branch holds
/// undrawn, and is one to what a replica stores.
const STORED: &[&[&str]] = &[
    &[
        "deduce:1:94YbdpfuwDTgqp3YLvcpEn2td5iJmToBKhCS31chuQnG",
        "deduce:1:7JEXBMkDbwfLstGU7vJ33kpPTf2SCUe6AXgad3LtMT5y",
    ],
    &[
        "deduce:1:2ggJi3jJedtrNzB7wFvJFk6YeVDGWPsyVWxUjZza4KCd",
        "deduce:1:6yM8vbUVtMa3bBXunMKrZjSLS6vUy5pze3LhijwkQUcX",
    ],
    &[
        "deduce:1:HkXUgBYFiiXe4GRt8jwa8QXakpyaFUVfUK8GqfRfirbw",
        "deduce:1:3BTmGXp626sGw5Dmxzzpv6tBXndFHasxv3UeWvjEJWtS",
    ],
    &[
        "deduce:1:87coWhRnCZzcLQMFz5zTLxYwQ4mNcDSNfNmUrEokAUQX",
        "deduce:1:2ATuALHedpMWjPidTNozgDHUF2TQr7KzsqeDjQkKTUJf",
    ],
    &[
        "deduce:1:7sdT1qrrycoYxYSszmMrHYf1YHXd7YZTUd6YRydstBSk",
        "deduce:1:GqN6FD9gCzDoW8PerZYpmRJFtjbkJnzoCHfiX9NJDwpZ",
        "deduce:1:3YFGv5Pj51DoPL6KMkC9EsPs27oBa3o8Xwk1Xop81pFX",
    ],
    &[
        "deduce:1:HHGWj3NiZ2QG2LFwJHKBpcq73P1CD5wVvdanRa1peHoH",
        "deduce:1:3zKrtykid4WwTV4LECh7icYDvuncm8rSpNywWp4Fq6i9",
        "deduce:1:Fe4BcmFAtkK4cxYuP2vS6FNdBEhNJ71gLt2UUByTk9de",
    ],
    &[
        "deduce:1:HRFacwWDnrn4u55jf5LrRuWyvogf2Xxr1grnw3oSwzs9",
        "deduce:1:86xTxPLXoBmVScBn6z6RUg93qqt1gDJXTzL1HJkJ5FYx",
        "deduce:1:EbxquPgVZ6UptoXTpVJkiaxF7JPP8q8BFrQZ5DDnTtQj",
    ],
    &[
        "deduce:1:BZEBnqLzmnJ5tQruh96nFyChEx9kb8ebZeBkVdJK73aV",
        "deduce:1:Goe8jEP5rwb8Hbrm2e4tCQ2kddtCdWi9takHBvAyhgnq",
    ],
    &[
        "deduce:1:9KFegEo5yTusBckv38aV7rVeB6ZuoN4DdPj8CPafFqbV",
        "deduce:1:3byjbCECFLNA9vzcvRnVyAFdVshDfYNUY2AH5ZAin9gs",
    ],
    &[
        "deduce:1:EHTjRJthtA3oGfKeUyE2SGn5XQEak5PzGfVYEHSbSgrb",
        "deduce:1:8tdfNjyg7ME6n4KuyxjwZpLgd8KQWG5cmnkup4tc3AZS",
    ],
    &[
        "deduce:1:2SQJuxbexvvDe5ioXsCXPN3syeqRNtM39iEotsibNvEK",
        "deduce:1:HTC2STf6cRnwDRDVoRUsQjahdnGQ3gsuWEgX1EDt7iT7",
    ],
    &[
        "deduce:1:DHWd1rarf96VCzz9ePzGLesTxERSG2c8BWRcD41ibBxV",
        "deduce:1:Ki6HkNdZbKtDvsF6Fdnj7D84rhQgahHQrsY3AgYEFM4",
    ],
    &[
        "deduce:1:2SQJuxbexvvDe5ioXsCXPN3syeqRNtM39iEotsibNvEK",
        "deduce:1:DqeXtnFeEnaSwoUjHmUaMhUEoGRKnJQMnL7Yps1eY7Gy",
    ],
    &[
        "deduce:1:5hbZx9grK3L4Zz9KHrQiZMGejTTWcXRi7otRwvBWAqBp",
        "deduce:1:9dYyYWzg8zjWq1VkHze71RfYWUYbpQvgriqkS6oBw6Sh",
        "deduce:1:H6mKfo83EY2xyPDtVLN75GZe33GnacSHE2ychBqdRo7X",
        "deduce:1:83qqwQ2gMBLuhUYm9H6LLPDi4QGxSXra5Gy8AreJxqTP",
    ],
    &[
        "deduce:1:J7PoEVNNapk7T5caAKQftTpgWxjX9SAFcngh5osUQg1W",
        "deduce:1:CNinJv7myFsLx3Sv5kkL2oz1GrGFCLvdbz31xdUW8FfC",
        "deduce:1:FEvFjYKQVuf8HJfeVjuobMJDEXR946mGZcpLpLjrthQf",
    ],
    &[
        "deduce:1:5aNEzePwcHVeJk9rEDnuqNqvvALrHBEEyCzqg7iJCnZs",
        "deduce:1:E6tM7yFEjHu7ZK3GNapuWDf2AhSTvWCfgfuZGs9iSxSR",
        "deduce:1:7fXiP6BXVGrMp2w8MVUuDzYCTiyrGQvpin8wef5LfqzV",
    ],
    &[
        "deduce:1:2VD1BaWVTNdeTq3pegcR5mDLpMZ4o4rRmStsAaPeL6q4",
        "deduce:1:DDsDDwdUjQxD7E7hE1EuxF4fkZf4zKQNfpJRYtmqKvMu",
        "deduce:1:DPESix3MkE9TN5LuqHgV6NZEpfQeN9m4QZaZSnhzbkSe",
    ],
    &[
        "deduce:1:CQHN6dtLJXVLBJhfckHRJLd4JK419GTqybKsaiJgExff",
        "deduce:1:3P8rz95BtA2i4mbycfuf7g4ky5Pnej991fNnMVhJt2w3",
        "deduce:1:G5P9LUjagEqyZrr6ZqB9S8WG14MSHPRqh1sBffJmQFxb",
        "deduce:1:7RaVZkRGc62HRYyHuju8i7LFADTzFsG8iz1WnjmQZVx7",
    ],
    &[
        "deduce:1:G6nwMbfju1DcPhSJP8kek8AUd1UGsx35V3DfoBYdFGfJ",
        "deduce:1:ARQ7PYSJ6gbWDV59wrZFLQvtow9gi5fzBjcvWsJmLktt",
    ],
    &[
        "deduce:1:GWCth4u1CFjq5muaHwUau6XJ2UR89uUtD6E6PXM9VM5",
        "deduce:1:66j6vmy7TCBHGiL1nVT96xtEA5XFNDnUubDwoHaDTFER",
        "deduce:1:9ENDJBR1JDYSVypsLdVbvXU7AgpwGTiFSwZk5hsceusz",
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

/// The deepest shape a text may hold is stored and read back: what is nested
/// deeper is refused where it is written, and nothing of it is kept.
#[dialog_common::test]
async fn it_reads_back_the_deepest_shape_a_text_may_hold() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("deep").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let nested = |deep: usize| {
        let (open, close) = ("{:in ".repeat(deep), "}".repeat(deep));
        format!("(rule (deduce (?l :list/shape {{:n (count ?i) :in {open} ?n {close}}})) {ITEMS})")
    };
    let head = branch.revision();
    let mut taken = Vec::new();
    for deep in 40..=70 {
        let checked = check(&author.analyzer, &branch, &nested(deep), &env).await?;
        let refused: Vec<_> = checked.refusals().map(|said| &*said.message).collect();
        match refused[..] {
            [] => taken.push(deep),
            [said] => assert!(said.contains("nested"), "{deep}: {said}"),
            _ => panic!("{deep}: {refused:?}"),
        }
    }
    assert_eq!(branch.revision(), head);
    let deepest = *taken.last().context("one is taken")?;
    assert_eq!(taken, (40..=deepest).collect::<Vec<_>>());
    assert!((58..70).contains(&deepest), "{deepest}");
    author.write(&nested(deepest)).await?;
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
/// beside them show and whether an item has a value for it: a list ends before
/// a missing value, and a record holds it absent.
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
        ("[... {?t {:v (option ?o)}}]", "[{} {:v \"fat\"}]"),
    ]
    .into_iter()
    .enumerate()
    {
        for (nth, rows) in [
            "[... (distinct [(option ?o)])]",
            "[... (distinct [?i (option ?o)])]",
            "[... (distinct [?t (option ?o)])]",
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
/// list. Read without what ties them, it is of every list. What the rows alone
/// lead to is theirs, and an item without a tag is counted beside its tags.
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
        // Of an item the rows beside read, and the rows in them. What says
        // something of the item is asked of it, whoever shows what it leads to.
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
        let theirs = rows.contains(":tags");
        let own = if theirs { ITEMS } else { premises };
        for rule in [
            format!("(rule (deduce (?l :list/shape {{:rows {rows} :x {field}}})) {premises})"),
            format!("(rule (deduce (?l :list/read {{:x {field}}})) {own})"),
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

/// A list written `... (distinct ROW)` holds each row once, by what the row
/// shows and in the order of that, in the program that wrote it and in one
/// that reads the branch, asked and live: of two things that show the same one
/// may go and the row stays, and it goes with the last.
#[dialog_common::test]
async fn it_lists_each_equal_row_once() -> Result<()> {
    const SELECT: &str = "(select (l:1 :list/shape {:x ?x}))";
    const ITEM: &str =
        "(?l :list/name _) (?i :item/list ?l) (?i :item/title ?t) (?i :item/price ?p)";
    let facts = r#"
        (assert (l:1 :list/name "Corner" :list/owner "Bob"))
        (assert (l:2 :list/name "Corner" :list/owner "Ann"))
        (assert (l:3 :list/name "Market" :list/owner "Ann"))
        (assert (i:9 :item/list l:1 :item/title "Milk" :item/price 10))
        (assert (i:2 :item/list l:1 :item/title "Milk" :item/price 3))
        (assert (i:1 :item/list l:1 :item/title "Tea" :item/price 4))
        (assert (i:4 :item/list l:2 :item/title "Milk" :item/price 3))
        (assert (i:5 :item/list l:2 :item/title "Eggs" :item/price 3))"#;
    let changes = [
        // One of two of one title is called something else, and back.
        r#"(assert (i:9 :item/title "Oats"))"#,
        r#"(assert (i:9 :item/title "Milk"))"#,
        // One of them goes, and then the last.
        "(retract (i:9 :item/list l:1))",
        "(retract (i:2 :item/list l:1))",
    ];
    // Beside each value what it is first, and after each change.
    let cases = [
        (
            "[... (distinct ?t)]",
            ITEM,
            [
                r#"["Milk" "Tea"]"#,
                r#"["Milk" "Oats" "Tea"]"#,
                r#"["Milk" "Tea"]"#,
                r#"["Milk" "Tea"]"#,
                r#"["Tea"]"#,
            ],
        ),
        (
            "[... (distinct {:text ?t})]",
            ITEM,
            [
                r#"[{:text "Milk"} {:text "Tea"}]"#,
                r#"[{:text "Milk"} {:text "Oats"} {:text "Tea"}]"#,
                r#"[{:text "Milk"} {:text "Tea"}]"#,
                r#"[{:text "Milk"} {:text "Tea"}]"#,
                r#"[{:text "Tea"}]"#,
            ],
        ),
        // Numbers by how great they are.
        (
            "[... (distinct ?p)]",
            ITEM,
            ["[3 4 10]", "[3 4 10]", "[3 4 10]", "[3 4]", "[4]"],
        ),
        (
            "[... (distinct [?t ?p])]",
            ITEM,
            [
                r#"[["Milk" 3] ["Milk" 10] ["Tea" 4]]"#,
                r#"[["Milk" 3] ["Oats" 10] ["Tea" 4]]"#,
                r#"[["Milk" 3] ["Milk" 10] ["Tea" 4]]"#,
                r#"[["Milk" 3] ["Tea" 4]]"#,
                r#"[["Tea" 4]]"#,
            ],
        ),
        // A row that shows its item is one of the item.
        (
            "[... (distinct {:i ?i :text ?t})]",
            ITEM,
            [
                r#"[{:i i:1 :text "Tea"} {:i i:2 :text "Milk"} {:i i:9 :text "Milk"}]"#,
                r#"[{:i i:1 :text "Tea"} {:i i:2 :text "Milk"} {:i i:9 :text "Oats"}]"#,
                r#"[{:i i:1 :text "Tea"} {:i i:2 :text "Milk"} {:i i:9 :text "Milk"}]"#,
                r#"[{:i i:1 :text "Tea"} {:i i:2 :text "Milk"}]"#,
                r#"[{:i i:1 :text "Tea"}]"#,
            ],
        ),
        // As many as a count beside it says.
        (
            "[(count ?t) ... (distinct ?t)]",
            ITEM,
            [
                r#"[2 "Milk" "Tea"]"#,
                r#"[3 "Milk" "Oats" "Tea"]"#,
                r#"[2 "Milk" "Tea"]"#,
                r#"[2 "Milk" "Tea"]"#,
                r#"[1 "Tea"]"#,
            ],
        ),
        // Two shops of one name are one, with what either sells.
        (
            "[... (distinct {:shop ?n :by [... (distinct ?o)] :many (count ?i) :items [... (distinct ?t)]})]",
            "(?l :list/name _) (?s :list/name ?n) (?s :list/owner ?o) (?i :item/list ?s) (?i :item/title ?t)",
            [
                r#"[{:shop "Corner" :by ["Ann" "Bob"] :many 5 :items ["Eggs" "Milk" "Tea"]} {:shop "Market" :by ["Ann"] :many 0 :items []}]"#,
                r#"[{:shop "Corner" :by ["Ann" "Bob"] :many 5 :items ["Eggs" "Milk" "Oats" "Tea"]} {:shop "Market" :by ["Ann"] :many 0 :items []}]"#,
                r#"[{:shop "Corner" :by ["Ann" "Bob"] :many 5 :items ["Eggs" "Milk" "Tea"]} {:shop "Market" :by ["Ann"] :many 0 :items []}]"#,
                r#"[{:shop "Corner" :by ["Ann" "Bob"] :many 4 :items ["Eggs" "Milk" "Tea"]} {:shop "Market" :by ["Ann"] :many 0 :items []}]"#,
                // The other shop sells milk still.
                r#"[{:shop "Corner" :by ["Ann" "Bob"] :many 3 :items ["Eggs" "Milk" "Tea"]} {:shop "Market" :by ["Ann"] :many 0 :items []}]"#,
            ],
        ),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (value, premises, expected)) in cases.into_iter().enumerate() {
        let branch = repo
            .branch(format!("once{at}"))
            .open()
            .perform(&env)
            .await?;
        let mut author = Program::open(&branch, &env).await?;
        author
            .write(&format!(
                "(rule (deduce (l:1 :list/shape {{:x {value}}})) {})",
                premises.replace("?l", "l:1")
            ))
            .await?;
        author.write(facts).await?;
        let reader = Program::open(&branch, &env).await?;
        let mut live = reader.keep(SELECT).await?;
        let mut shown = Vec::new();
        let written = |value: &str| -> Result<Vec<Value>> {
            values(&parse(&format!("(l:1 :list/shape {{:x {value}}})"))?)
        };
        for (at, expected) in expected.iter().enumerate() {
            let after = match at {
                0 => "at first",
                _ => changes[at - 1],
            };
            if at > 0 {
                author.write(after).await?;
            }
            let expected = written(expected)?;
            assert_eq!(author.ask(SELECT).await?, expected, "{value} {after}");
            assert_eq!(reader.ask(SELECT).await?, expected, "{value} {after}");
            // A program started now, as after a restart.
            let started = Program::open(&branch, &env).await?;
            assert_eq!(started.ask(SELECT).await?, expected, "{value} {after}");
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
            assert_eq!(values(&shown)?, expected, "{value} live {after}");
        }
    }
    Ok(())
}

/// The rows of the one list `answers` holds, each as text, in one order.
fn listed(answers: &[Syntax]) -> Result<Vec<String>> {
    let [Syntax::Application(_, answer)] = answers else {
        bail!("one answer: {answers:?}");
    };
    let Some(Syntax::Map(fields)) = answer.items.last() else {
        bail!("a record: {answers:?}");
    };
    let [(_, Syntax::Tuple(rows))] = fields.as_slice() else {
        bail!("one list: {answers:?}");
    };
    let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
    rows.sort();
    Ok(rows)
}

/// A keyed list of one member of a record has a row for each value of it, the
/// same whether a list or a count of another member stands beside it or none
/// does, in the program that wrote the rule and in one that reads it.
#[dialog_common::test]
async fn it_lists_a_member_of_a_record_alike_whatever_stands_beside_it() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let records = [
        (
            "{:t text :n text :m text}",
            "(?p :s/full* {:t ?t :n ?n :m ?m})",
            ["?n", "?m"],
        ),
        (
            "{:t text :n (option text) :m (option text)}",
            "(?p :s/full* {:t ?t :n (option ?n) :m (option ?m)})",
            ["(option ?n)", "(option ?m)"],
        ),
    ];
    let shapes = [
        ("{:p [... {?t %n}]}", r#"{:p ["A" "A"]}"#),
        (
            "{:p [... {?t %n}] :q [... (distinct %m)]}",
            r#"{:p ["A" "A"] :q ["B" "D"]}"#,
        ),
        ("{:p [... {?t %n}] :q (count ?m)}", r#"{:p ["A" "A"] :q 2}"#),
    ];
    let cases = records
        .iter()
        .flat_map(|record| shapes.iter().map(move |shape| (record, shape)));
    for (at, ((record, premise, [n, m]), (shown, said))) in cases.enumerate() {
        // A row that may be missing says so.
        let shown = shown.replace("%n", n).replace("%m", m);
        let branch = repo.branch(format!("beside{at}")).open().perform(&env);
        let branch = branch.await?;
        let claims = format!(
            "(concept :s/full :the app.s/full :as {record})
             (concept :s/title :the app.s/title :as text)
             (concept :s/shown :the app.s/shown :as any)"
        );
        let mut author = Program::open(&branch, &env).await?;
        author.write(&claims).await?;
        author
            .write(
                r#"(assert (p:1 :s/title "P"))
                   (assert (p:1 :s/full* {:t "T" :n "A" :m "B"}))
                   (assert (p:1 :s/full* {:t "T" :n "A" :m "D"}))
                   (assert (p:1 :s/full* {:t "U" :n "A" :m "D"}))"#,
            )
            .await?;
        let rule = format!("(rule (deduce (?p :s/shown {shown})) (?p :s/title _) {premise})");
        author.write(&rule).await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(&claims).await?;
        for program in [&author, &reader] {
            let rows = program.rows("(select (p:1 :s/shown ?v))").await?;
            let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
            assert_eq!(rows, [format!("(p:1 :s/shown {said})")], "{rule}");
        }
    }
    Ok(())
}

/// What a record is of holds what the record shows, where the record names it
/// as a member too: two that show the same are two rows, alone and beside a
/// list or a count of another member.
#[dialog_common::test]
async fn it_keeps_a_row_for_each_thing_that_is_a_member_of_its_record() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let premise = "(?p :s/has* ?a) (?a :s/rec {:id ?a :n ?n :m ?m})";
    let shapes = [
        ("{:p [... {?n [:p ?n]}]}", r#"{:p [[:p "A"] [:p "A"]]}"#),
        ("{:p [... {?m [:p ?n]}]}", r#"{:p [[:p "A"] [:p "A"]]}"#),
        (
            "{:p [... {?n [:p ?n ?m]}]}",
            r#"{:p [[:p "A" "B"] [:p "A" "B"]]}"#,
        ),
        (
            "{:p [... {?n [:p ?n]}] :q [... (distinct ?m)]}",
            r#"{:p [[:p "A"] [:p "A"]] :q ["B"]}"#,
        ),
        (
            "{:p [... {?n [:p ?n]}] :q (count ?m)}",
            r#"{:p [[:p "A"] [:p "A"]] :q 1}"#,
        ),
    ];
    for (at, (shown, said)) in shapes.iter().enumerate() {
        let branch = repo.branch(format!("holds{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        author
            .write(
                "(concept :s/rec :the app.s/rec :as {:id entity :n text :m text})
                 (concept :s/has :the app.s/has :as entity)
                 (concept :s/title :the app.s/title :as text)
                 (concept :s/shown :the app.s/shown :as any)",
            )
            .await?;
        author
            .write(
                r#"(assert (p:1 :s/title "P"))
                   (assert (p:1 :s/has* e:1))
                   (assert (p:1 :s/has* e:2))
                   (assert (e:1 :s/rec {:id e:1 :n "A" :m "B"}))
                   (assert (e:2 :s/rec {:id e:2 :n "A" :m "B"}))"#,
            )
            .await?;
        let rule = format!("(rule (deduce (?p :s/shown {shown})) (?p :s/title _) {premise})");
        author.write(&rule).await?;
        let rows = author.rows("(select (p:1 :s/shown ?v))").await?;
        let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
        assert_eq!(rows, [format!("(p:1 :s/shown {said})")], "{rule}");
    }
    Ok(())
}

/// A set of what another rule concludes, `... (distinct ?r)`, holds each of
/// those values whole and once. Two shops of one name that sell other things
/// are two, each with its own, and two that are equal to the last item one, in
/// the program that wrote the rules as in any other, asked and live. So where
/// the other rule counts too, and where a third rule holds the whole.
#[dialog_common::test]
async fn it_lists_each_value_of_another_rule_whole_and_once() -> Result<()> {
    const FACTS: &str = r#"
        (assert (l:1 :list/name "Corner")) (assert (l:2 :list/name "Corner"))
        (assert (l:3 :list/name "Home")) (assert (l:4 :list/name "Home"))
        (assert (i:1 :item/list l:1 :item/title "Milk"))
        (assert (i:2 :item/list l:1 :item/title "Eggs"))
        (assert (i:3 :item/list l:2 :item/title "Air"))"#;
    // What is written, and then what stands beside each shop's name.
    let steps = [
        (
            "",
            vec![
                ("Corner", vec!["Air"]),
                ("Corner", vec!["Eggs", "Milk"]),
                ("Home", vec![]),
            ],
        ),
        // One of two equal ones gets an item, and loses it.
        (
            r#"(assert (i:4 :item/list l:4 :item/title "Tea"))"#,
            vec![
                ("Corner", vec!["Air"]),
                ("Corner", vec!["Eggs", "Milk"]),
                ("Home", vec![]),
                ("Home", vec!["Tea"]),
            ],
        ),
        (
            "(retract (i:4 :item/list l:4))",
            vec![
                ("Corner", vec!["Air"]),
                ("Corner", vec!["Eggs", "Milk"]),
                ("Home", vec![]),
            ],
        ),
        // The two others come to sell the same.
        (
            r#"(assert (i:1 :item/title "Air")) (retract (i:2 :item/list l:1))"#,
            vec![("Corner", vec!["Air"]), ("Home", vec![])],
        ),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, counts) in [false, true].into_iter().enumerate() {
        let branch = repo.branch(format!("whole{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        let holds = match counts {
            false => "[... (distinct ?t)]",
            true => "(count ?t)",
        };
        for rule in [
            "(concept :shop/shape :the app.shop/shape :as any)".to_string(),
            format!(
                "(rule (deduce (?l :shop/shape {{:items {holds} :shop ?n}}))
                   (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))"
            ),
            "(rule (deduce (all:shops :list/shape {:rows [... (distinct ?r)]}))
               (?l :shop/shape ?r))"
                .into(),
            "(rule (deduce (all:shops :list/read {:held ?v})) (all:shops :list/shape ?v))".into(),
            FACTS.into(),
        ] {
            author.write(&rule).await?;
        }
        let reader = Program::open(&branch, &env).await?;
        let select = "(select (all:shops :list/shape ?v))";
        let mut kept = [
            (author.keep(select).await?, vec![]),
            (reader.keep(select).await?, vec![]),
        ];
        for (change, shops) in &steps {
            author.write(change).await?;
            let mut expected: Vec<String> = shops
                .iter()
                .map(|(name, items)| {
                    let holds = match counts {
                        false => format!("{items:?}").replace(',', ""),
                        true => items.len().to_string(),
                    };
                    format!("{{:items {holds} :shop {name:?}}}")
                })
                .collect();
            expected.sort();
            // Two shops of one name and one item each are equal by their count.
            expected.dedup();
            let answered = author.rows(select).await?;
            assert_eq!(listed(&answered)?, expected, "{change}");
            assert_eq!(reader.rows(select).await?, answered, "{change}");
            for (live, shown) in &mut kept {
                if let Some(rows) = live.poll(&env).await? {
                    *shown = rows;
                }
                assert_eq!(*shown, answered, "{change}, kept live");
            }
            let held = "(select (all:shops :list/read ?v))";
            assert_eq!(author.ask(held).await?, reader.ask(held).await?, "{change}");
        }
    }
    Ok(())
}

/// A rule counts, collects or places what another rule concludes, a list, a
/// set or a count, and the program that wrote the other takes it as any
/// other program does, whichever rule is written first. Both answer alike,
/// asked and live, and so does one started again on the branch.
#[dialog_common::test]
async fn it_collects_and_counts_what_another_rule_collected() -> Result<()> {
    const FACTS: &str = r#"
        (assert (l:1 :list/name "Corner"))
        (assert (i:1 :item/list l:1 :item/title "Milk"))
        (assert (i:2 :item/list l:1 :item/title "Eggs"))"#;
    const SELECT: &str = "(select (l:1 :list/read ?v))";
    // What the first rule holds of the titles, what the second holds of that,
    // how it reads it, and the answer before and after a third item.
    let cases = [
        (
            "[... (distinct ?t)]",
            "[... (distinct ?v)]",
            "?v",
            r#"[{:r ["Eggs" "Milk"]}]"#,
            r#"[{:r ["Eggs" "Milk" "Tea"]}]"#,
        ),
        (
            "[... (distinct ?t)]",
            "(distinct ?v)",
            "?v",
            r#"#{{:r ["Eggs" "Milk"]}}"#,
            r#"#{{:r ["Eggs" "Milk" "Tea"]}}"#,
        ),
        ("[... (distinct ?t)]", "(count ?v)", "?v", "1", "1"),
        (
            "[... (distinct ?t)]",
            "[... (distinct ?v)]",
            "{:r ?v}",
            r#"[["Eggs" "Milk"]]"#,
            r#"[["Eggs" "Milk" "Tea"]]"#,
        ),
        (
            "[... (distinct ?t)]",
            "?v",
            "?v",
            r#"{:r ["Eggs" "Milk"]}"#,
            r#"{:r ["Eggs" "Milk" "Tea"]}"#,
        ),
        (
            "(distinct ?t)",
            "[... (distinct ?v)]",
            "?v",
            r#"[{:r #{"Eggs" "Milk"}}]"#,
            r#"[{:r #{"Eggs" "Milk" "Tea"}}]"#,
        ),
        (
            "(count ?t)",
            "[... (distinct ?v)]",
            "?v",
            "[{:r 2}]",
            "[{:r 3}]",
        ),
        ("(count ?t)", "(distinct ?v)", "{:r ?v}", "#{2}", "#{3}"),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (first, second, read, before, after)) in cases.into_iter().enumerate() {
        for swapped in [false, true] {
            let said = format!("{first}, {second} of {read}, swapped: {swapped}");
            let name = format!("collected{at}{swapped}");
            let branch = repo.branch(name).open().perform(&env).await?;
            let mut author = Program::open(&branch, &env).await?;
            let mut rules = [
                format!(
                    "(rule (deduce (?l :list/shape {{:r {first}}}))
                       (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))"
                ),
                format!(
                    "(rule (deduce (?l :list/read {{:got {second}}}))
                       (?l :list/name _) (?l :list/shape {read}))"
                ),
            ];
            if swapped {
                rules.reverse();
            }
            for rule in &rules {
                author.write(rule).await.context(said.clone())?;
            }
            author.write(FACTS).await?;
            // The other program writes the second rule too, to no effect.
            let mut reader = Program::open(&branch, &env).await?;
            reader
                .write(&rules[usize::from(!swapped)])
                .await
                .context(said.clone())?;
            let mut kept = [author.keep(SELECT).await?, reader.keep(SELECT).await?];
            let mut shown = [Vec::new(), Vec::new()];
            for (change, expected) in [
                ("", before),
                (r#"(assert (i:3 :item/list l:1 :item/title "Tea"))"#, after),
            ] {
                author.write(change).await?;
                let expected = values(&parse(&format!("(l:1 :list/read {{:got {expected}}})"))?)?;
                let started = Program::open(&branch, &env).await?;
                for program in [&author, &reader, &started] {
                    assert_eq!(program.ask(SELECT).await?, expected, "{said} {change}");
                }
                for (live, shown) in kept.iter_mut().zip(&mut shown) {
                    if let Some(rows) = live.poll(&env).await? {
                        *shown = rows;
                    }
                    assert_eq!(values(shown)?, expected, "{said} {change}, live");
                }
            }
        }
    }
    Ok(())
}

/// A rule that places another's value places what is stored under that name.
/// Something asserted there before the rule was written is what every program
/// places, the one that wrote the rule too.
#[dialog_common::test]
async fn it_places_what_is_asserted_under_the_name_of_a_rule() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, holds) in ["[... (distinct ?t)]", "(count ?t)"]
        .into_iter()
        .enumerate()
    {
        let branch = repo.branch(format!("asserted{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(FACTS).await?;
        author.write("(assert (l:1 :list/shape {:r 7}))").await?;
        author
            .write(&format!(
                "(rule (deduce (?l :list/shape {{:r {holds}}}))
                   (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))"
            ))
            .await?;
        author
            .write(
                "(rule (deduce (?l :list/read {:got ?v})) (?l :list/name _) (?l :list/shape ?v))",
            )
            .await?;
        let reader = Program::open(&branch, &env).await?;
        let select = "(select (l:1 :list/read ?v))";
        let expected = values(&parse("(l:1 :list/read {:got {:r 7}})")?)?;
        assert_eq!(author.ask(select).await?, expected, "{holds}");
        assert_eq!(reader.ask(select).await?, expected, "{holds}");
    }
    Ok(())
}
