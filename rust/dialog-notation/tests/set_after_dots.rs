//! A set after `...`: a tuple takes its members, and so does another set, where
//! the set was read, `?tags`, and where it is gathered, `(distinct ?t)`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const STORED: &str = r#"
    (concept :s/tag :the demo.s/tag :as text)
    (concept :s/set :the demo.s/set :as any)
    (concept :s/name :the demo.s/name :as text)
    (concept :o/a :the demo.o/a :as any)
    (assert (s:1 :s/name "one" :s/set #{2 1 "b"})) (assert (s:2 :s/name "two" :s/set #{}))
    (assert (s:1 :s/tag* "b")) (assert (s:1 :s/tag* "a"))"#;

async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(STORED).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(text).await.context(text.to_string())?;
    rows.sort();
    Ok(rows)
}

/// A set that was read, and one that is gathered, in a tuple and in a set: what
/// a rule concludes and what a select shows is the same, in the same order.
#[dialog_common::test]
async fn it_takes_the_members_of_a_set_wherever_dots_stand() -> Result<()> {
    for (value, premise, one, two) in [
        ("[9 ... ?set]", "(?s :s/set ?set)", r#"[9 "b" 1 2]"#, "[9]"),
        (
            "[9 ... ?set 8]",
            "(?s :s/set ?set)",
            r#"[9 "b" 1 2 8]"#,
            "[9 8]",
        ),
        (
            "[9 ... (distinct ?t)]",
            "(?s :s/tag* ?t)",
            r#"[9 "a" "b"]"#,
            "[9]",
        ),
        ("#{1 ... ?set}", "(?s :s/set ?set)", r#"#{"b" 1 2}"#, "#{1}"),
        (
            r#"#{"a" 9 ... (distinct ?t)}"#,
            "(?s :s/tag* ?t)",
            r#"#{"a" "b" 9}"#,
            r#"#{"a" 9}"#,
        ),
        (
            "{:in #{9 ... (distinct ?t)}}",
            "(?s :s/tag* ?t)",
            r#"{:in #{"a" "b" 9}}"#,
            "{:in #{9}}",
        ),
    ] {
        let mut notebook = open().await?;
        let rule = format!("(rule (deduce (?s :o/a {value})) (?s :s/name _) {premise})");
        answers(&mut notebook, &rule).await?;
        assert_eq!(
            answers(&mut notebook, "(?s :o/a ?v)").await?,
            [format!("(s:1 :o/a {one})"), format!("(s:2 :o/a {two})")],
            "{rule}"
        );
        // What is stored is shown as a rule that is the same one.
        let stored = "(?rule :syntax `(rule ... _))";
        let shown = answers(&mut notebook, stored).await?;
        let [rule] = shown.as_slice() else {
            anyhow::bail!("{shown:?}");
        };
        let form = (rule.split_once('\'')).context("no form")?.1;
        answers(&mut notebook, &form[..form.len() - 1]).await?;
        assert_eq!(answers(&mut notebook, stored).await?, shown, "{form}");

        let select = format!(
            "(query (deduce (my:row :my/row* {{:v {value}}})) (s:1 :s/name _) {})",
            premise.replace("?s ", "s:1 ")
        );
        assert_eq!(
            answers(&mut notebook, &select).await?,
            [format!("{{:v {one}}}")],
            "{select}"
        );
    }
    Ok(())
}

/// `[9 ... ?rest]` is one tuple of the tuple `["a" "b"]` and of the set `#{"a"
/// "b"}`, so a tuple that is read is equal to it whichever of them another
/// condition reads, in whatever order the conditions stand. Where none does,
/// `?rest` is the tuple.
#[dialog_common::test]
async fn it_compares_a_tuple_with_the_collection_read_beside_it() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/all :the demo.l/all :as any)
        (concept :l/rest :the demo.l/rest :as any)
        (assert (l:1 :l/all [9 "a" "b"])) (assert (l:2 :l/all [9 "b" "a"])) (assert (l:3 :l/all [9]))
        (assert (r:1 :l/rest ["a" "b"])) (assert (r:2 :l/rest #{"b" "a"}))
        (assert (r:3 :l/rest ["b" "a"])) (assert (r:4 :l/rest #{})) (assert (r:5 :l/rest []))"#;
    answers(&mut notebook, facts).await?;
    let pairs = [
        "[l:1 r:1]",
        "[l:1 r:2]",
        "[l:2 r:3]",
        "[l:3 r:4]",
        "[l:3 r:5]",
    ];
    for premises in [
        "(?l :l/all ?all) (?r :l/rest ?rest) (?all = [9 ... ?rest])",
        "(?r :l/rest ?rest) (?all = [9 ... ?rest]) (?l :l/all ?all)",
        "(?all = [9 ... ?rest]) (?l :l/all ?all) (?r :l/rest ?rest)",
        "(?l :l/all [9 ... ?rest]) (?r :l/rest ?rest)",
        "(?r :l/rest ?same) (?l :l/all ?all) (?all = [9 ... ?rest]) (?rest = ?same)",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l ?r])) {premises})");
        assert_eq!(answers(&mut notebook, &select).await?, pairs, "{select}");
    }
    // Read of the same entity, and of one that is named.
    answers(&mut notebook, r#"(assert (l:1 :l/rest #{"a" "b"}))"#).await?;
    for premises in [
        "(?l :l/rest ?rest) (?l :l/all ?all) (?all = [9 ... ?rest])",
        "(l:1 :l/rest ?rest) (?l :l/all ?all) (?all = [9 ... ?rest])",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l])) {premises})");
        assert_eq!(
            answers(&mut notebook, &select).await?,
            ["[l:1]"],
            "{select}"
        );
    }
    for premises in [
        "(?l :l/all ?all) (?all = [9 ... ?rest])",
        "(?l :l/all [9 ... ?rest])",
        "(?l :l/all ?all) (?all = [9 ... ?rest]) (?all = [?n ... ?other])",
        "(?l :l/all ?all) (?all = [9 ... ?rest]) (?rest = ?same)",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l ?rest])) {premises})");
        assert_eq!(
            answers(&mut notebook, &select).await?,
            [r#"[l:1 ["a" "b"]]"#, r#"[l:2 ["b" "a"]]"#, "[l:3 []]"],
            "{select}"
        );
    }
    Ok(())
}

/// `(?u = #{9 ... ?list})` is the set a head `#{9 ... ?list}` is, of a tuple as
/// of a set, in whatever order the conditions stand. Where only `?u` is read,
/// what `...` takes of it is a set.
#[dialog_common::test]
async fn it_makes_a_set_of_a_tuple_in_a_condition_as_in_a_head() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/part :the demo.l/part :as any)
        (concept :l/all :the demo.l/all :as any)
        (assert (l:1 :l/part ["b" "a" "b"])) (assert (l:2 :l/part #{"b" 9})) (assert (l:3 :l/part []))
        (assert (l:4 :l/part "a")) (assert (l:5 :l/part {:a 1}))
        (assert (u:1 :l/all #{9 "a" "b"})) (assert (u:2 :l/all #{9}))"#;
    answers(&mut notebook, facts).await?;
    let made = [r#"[l:1 #{"a" "b" 9}]"#, r#"[l:2 #{"b" 9}]"#, "[l:3 #{9}]"];
    for select in [
        "(query (deduce (my:row :my/row* [?l ?u])) (?l :l/part ?part) (?u = #{9 ... ?part}))",
        "(query (deduce (my:row :my/row* [?l ?u])) (#{9 ... ?part} = ?u) (?l :l/part ?part))",
        "(query (deduce (my:row :my/row* [?l ?u])) (?u = ?v) (?l :l/part ?part) (?v = #{9 ... ?part}))",
    ] {
        assert_eq!(answers(&mut notebook, select).await?, made, "{select}");
    }
    // Inside another value too.
    let inside = "(query (deduce (my:row :my/row* [?u])) (l:1 :l/part ?part) (?u = {:in [1 #{9 ... ?part}]}))";
    assert_eq!(
        answers(&mut notebook, inside).await?,
        [r#"[{:in [1 #{"a" "b" 9}]}]"#]
    );
    let taken =
        "(query (deduce (my:row :my/row* [?u ?part])) (?u :l/all ?all) (?all = #{9 ... ?part}))";
    assert_eq!(
        answers(&mut notebook, taken).await?,
        [r#"[u:1 #{"a" "b"}]"#, "[u:2 #{}]"]
    );
    // A rule with the set in its head and one with it in a condition, asked for
    // every one and for one set.
    for rule in [
        "(rule (deduce (?l :o/a #{9 ... ?part})) (?l :l/part ?part))",
        "(rule (deduce (?l :o/a ?u)) (?l :l/part ?part) (?u = #{9 ... ?part}))",
    ] {
        let mut notebook = open().await?;
        answers(&mut notebook, facts).await?;
        answers(&mut notebook, rule).await?;
        assert_eq!(
            answers(&mut notebook, "(?l :o/a ?u)").await?,
            [
                r#"(l:1 :o/a #{"a" "b" 9})"#,
                r#"(l:2 :o/a #{"b" 9})"#,
                "(l:3 :o/a #{9})",
            ]
        );
        assert_eq!(
            answers(&mut notebook, r#"(?l :o/a #{"a" "b" 9})"#).await?,
            [r#"(l:1 :o/a #{"a" "b" 9})"#]
        );
    }
    Ok(())
}

/// A condition that is true takes no row away: `(?all = #{9 ... ?part})` holds
/// of the tuple another condition reads as `?part`, whether or not one reads
/// `?all` too, written out, through a rule and under `unless`.
#[dialog_common::test]
async fn it_finds_a_tuple_in_a_set_that_is_read_too() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/part :the demo.l/part :as any)
        (concept :l/all :the demo.l/all :as any)
        (concept :l/in :the demo.l/in :as any)
        (concept :o/met :the demo.o/met :as entity)
        (assert (l:1 :l/part ["b" "a" "b"])) (assert (l:2 :l/part #{"b" "a"}))
        (assert (l:3 :l/part #{"b" 9})) (assert (l:4 :l/part ["c"])) (assert (l:5 :l/part "a"))
        (assert (u:1 :l/all #{9 "a" "b"})) (assert (u:2 :l/all #{9 "b"})) (assert (u:3 :l/all #{9}))
        (assert (u:1 :l/in {:to "x" :of #{9 "a" "b"}})) (assert (u:2 :l/in {:to "y" :of #{9 "b"}}))"#;
    answers(&mut notebook, facts).await?;
    let met = ["[u:1 l:1]", "[u:1 l:2]", "[u:2 l:3]"];
    for premises in [
        "(?u :l/all ?all) (?l :l/part ?part) (?all = #{9 ... ?part})",
        "(?all = #{9 ... ?part}) (?l :l/part ?part) (?u :l/all ?all)",
        "(?l :l/part ?part) (#{9 ... ?part} = ?all) (?u :l/all ?all)",
        "(?u :l/all #{9 ... ?part}) (?l :l/part ?part)",
        "(?u :l/all ?same) (?same = ?all) (?l :l/part ?part) (?all = #{9 ... ?part})",
        "(?u :l/in {:of #{9 ... ?part}}) (?l :l/part ?part)",
        "(?u :l/in {:to ?to :of #{9 ... ?part}}) (?l :l/part ?part) (?u :l/in {:to ?to})",
    ] {
        let select = format!("(select [?u ?l] {premises})");
        assert_eq!(answers(&mut notebook, &select).await?, met, "{select}");
    }
    // Where a tuple taken apart gives `?part`.
    let lists = r#"
        (concept :l/list :the demo.l/list :as any)
        (assert (t:1 :l/list [1 "b" "a"])) (assert (t:2 :l/list [1 "a" "b"])) (assert (t:3 :l/list [1 "c"]))"#;
    answers(&mut notebook, lists).await?;
    for premises in [
        "(?u :l/all ?all) (?l :l/list ?list) (?all = #{9 ... ?part}) (?list = [1 ... ?part])",
        "(?list = [1 ... ?part]) (?all = #{9 ... ?part}) (?l :l/list ?list) (?u :l/all ?all)",
        "(?l :l/list [1 ... ?part]) (?u :l/all #{9 ... ?part})",
    ] {
        let select = format!("(select [?u ?l] {premises})");
        assert_eq!(
            answers(&mut notebook, &select).await?,
            ["[u:1 t:1]", "[u:1 t:2]"],
            "{select}"
        );
    }
    // One of the two named.
    for (select, found) in [
        (
            "(select [?u] (?u :l/all ?all) (l:1 :l/part ?part) (?all = #{9 ... ?part}))",
            vec!["[u:1]"],
        ),
        (
            "(select [?l] (u:1 :l/all ?all) (?l :l/part ?part) (?all = #{9 ... ?part}))",
            vec!["[l:1]", "[l:2]"],
        ),
        (
            "(select [?l] (u:1 :l/all ?all) (?l :l/part ?part) (unless (?all = #{9 ... ?part})))",
            vec!["[l:3]", "[l:4]", "[l:5]"],
        ),
        (
            "(select [?l] (?l :l/part ?part) (unless (u:1 :l/all #{9 ... ?part})))",
            vec!["[l:3]", "[l:4]", "[l:5]"],
        ),
        (
            "(select [?l] (?l :l/part ?part) (unless (_ :l/all #{9 ... ?part})))",
            vec!["[l:4]", "[l:5]"],
        ),
    ] {
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    // The equality in a rule, with the other condition beside it and outside.
    for (rule, select) in [
        (
            "(rule (deduce (?l :o/a ?all)) (?l :l/part ?part) (?all = #{9 ... ?part}))",
            "(select [?u ?l] (?u :l/all ?all) (?l :o/a ?all))",
        ),
        (
            "(rule (deduce (?u :o/met* ?l)) (?u :l/all ?all) (?l :l/part ?part)
               (?all = #{9 ... ?part}))",
            "(select [?u ?l] (?u :o/met* ?l))",
        ),
    ] {
        answers(&mut notebook, rule).await?;
        assert_eq!(answers(&mut notebook, select).await?, met, "{rule}");
    }
    Ok(())
}

/// A set in a fact under `unless` leaves out the same rows however many there
/// are: a few are asked one by one, and many of the whole relation.
#[dialog_common::test]
async fn it_leaves_out_what_a_set_under_unless_finds_among_many() -> Result<()> {
    for many in [0, 40] {
        let mut notebook = open().await?;
        let facts = r#"
            (concept :l/part :the demo.l/part :as any)
            (concept :l/all :the demo.l/all :as any)
            (concept :l/in :the demo.l/in :as any)
            (assert (l:1 :l/part ["b" "a" "b"])) (assert (l:2 :l/part #{"b" "a"}))
            (assert (l:3 :l/part #{"b" 9})) (assert (l:4 :l/part ["c"])) (assert (l:5 :l/part "a"))
            (assert (l:6 :l/part #{})) (assert (l:7 :l/part [])) (assert (l:8 :l/part [2]))
            (assert (u:1 :l/all #{9 "a" "b"})) (assert (u:2 :l/all #{9 "b"})) (assert (u:3 :l/all #{9}))
            (assert (u:4 :l/all #{9 2.0}))
            (assert (u:1 :l/in {:to l:1 :of #{9 "a" "b"}})) (assert (u:2 :l/in {:to l:4 :of #{9 "b"}}))"#;
        answers(&mut notebook, facts).await?;
        for at in 0..many {
            let fact = format!(r#"(assert (m:{at} :l/part ["m" {at}]))"#);
            answers(&mut notebook, &fact).await?;
        }
        for (select, found) in [
            (
                "(select [?l] (?l :l/part ?part) (unless (_ :l/all #{9 ... ?part})))",
                vec!["[l:4]", "[l:5]"],
            ),
            (
                "(select [?l] (?l :l/part ?part) (unless (u:3 :l/all #{9 ... ?part})))",
                vec!["[l:1]", "[l:2]", "[l:3]", "[l:4]", "[l:5]", "[l:8]"],
            ),
            (
                "(select [?l] (?l :l/part ?part) (unless (_ :l/in {:to ?l :of #{9 ... ?part}})))",
                vec![
                    "[l:2]", "[l:3]", "[l:4]", "[l:5]", "[l:6]", "[l:7]", "[l:8]",
                ],
            ),
        ] {
            let rows = answers(&mut notebook, select).await?;
            let (more, rows): (Vec<_>, Vec<_>) =
                rows.into_iter().partition(|row| row.starts_with("[m:"));
            assert_eq!(more.len(), many, "{select}");
            assert_eq!(rows, found, "{select} beside {many}");
        }
    }
    Ok(())
}

/// A rule that reads itself finds the same: its premises are planned a few at a
/// time, and each way to write a condition still says what it says beside all
/// the others.
#[dialog_common::test]
async fn it_finds_a_tuple_in_a_set_in_a_rule_that_reads_itself() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/part :the demo.l/part :as any)
        (concept :l/all :the demo.l/all :as any)
        (concept :l/list :the demo.l/list :as any)
        (concept :l/other :the demo.l/other :as any)
        (concept :l/first :the demo.l/first :as boolean)
        (assert (l:1 :l/first true))
        (assert (l:1 :l/all #{9 "a" "b"})) (assert (l:1 :l/list [9 "a" "b"]))
        (assert (l:2 :l/part ["b" "a"])) (assert (l:2 :l/all #{9 8 "c"})) (assert (l:2 :l/list [9 "c"]))
        (assert (l:3 :l/part #{"a" "b"})) (assert (l:4 :l/part #{"c" 8})) (assert (l:5 :l/part ["c" 8 "c"]))
        (assert (l:6 :l/part #{"d"}))
        (assert (l:7 :l/other #{8 "a" "b"}))
        (assert (l:7 :l/all #{8 9 "c"})) (assert (l:8 :l/other #{8 9 "c"})) (assert (l:9 :l/other #{"c" 9}))"#;
    answers(&mut notebook, facts).await?;
    let sets = vec!["[l:1]", "[l:2]", "[l:3]", "[l:4]", "[l:5]"];
    for (at, (premises, found)) in [
        ("(?l :l/part ?part) (?m :l/all ?all) (?all = #{9 ... ?part})", sets.clone()),
        ("(?all = #{9 ... ?part}) (?m :l/all ?all) (?l :l/part ?part)", sets.clone()),
        ("(?m :l/all #{9 ... ?part}) (?l :l/part ?part)", sets),
        ("(?m :l/list ?all) (?all = [9 ... ?part]) (?l :l/part ?part)", vec!["[l:1]", "[l:3]"]),
        (
            "(?m :l/all ?all) (?l :l/other ?other) (?all = #{9 ... ?rest}) (?other = #{8 ... ?rest})",
            vec!["[l:1]", "[l:7]", "[l:8]"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let rules = format!(
            "(concept :o/r{at} :the demo.o/r{at} :as boolean)
             (rule (deduce (?l :o/r{at}* true)) (?l :l/first true))
             (rule (deduce (?l :o/r{at}* true)) (?m :o/r{at}* true) {premises})"
        );
        answers(&mut notebook, &rules).await?;
        let select = format!("(select [?l] (?l :o/r{at}* true))");
        assert_eq!(answers(&mut notebook, &select).await?, found, "{premises}");
    }
    Ok(())
}

/// A rule that writes finds the tuple too, where the command that runs it
/// names what is read and where it brings one of the two.
#[dialog_common::test]
async fn it_writes_of_a_tuple_in_a_set_that_is_read_too() -> Result<()> {
    let declared = r#"
        (concept :l/part :the demo.l/part :as any)
        (concept :l/all :the demo.l/all :as any)
        (concept :o/met :the demo.o/met :as entity)
        (concept :l/meet :the demo.l/meet :as {:to entity})
        (concept :l/all-of :the demo.l/all-of :as {:all any})
        (concept :l/part-of :the demo.l/part-of :as {:part any :to entity})
        (assert (l:1 :l/part ["b" "a" "b"])) (assert (l:2 :l/part ["c"]))
        (assert (u:1 :l/all #{9 "a" "b"})) (assert (u:2 :l/all #{9}))"#;
    for (rule, command) in [
        (
            "(rule (?c :l/meet! {:to ?u}) (?u :l/all ?all) (?l :l/part ?part)
               (?all = #{9 ... ?part}) (assert (?u :o/met* ?l)))",
            "(:l/meet! {:to u:1})",
        ),
        (
            "(rule (?c :l/all-of! {:all ?all}) (?u :l/all ?all) (?l :l/part ?part)
               (?all = #{9 ... ?part}) (assert (?u :o/met* ?l)))",
            r#"(:l/all-of! {:all #{9 "a" "b"}})"#,
        ),
        (
            "(rule (?c :l/part-of! {:part ?part :to ?l}) (?u :l/all ?all)
               (?all = #{9 ... ?part}) (assert (?u :o/met* ?l)))",
            r#"(:l/part-of! {:part ["b" "a"] :to l:1})"#,
        ),
    ] {
        let mut notebook = open().await?;
        answers(&mut notebook, declared).await?;
        answers(&mut notebook, rule).await?;
        answers(&mut notebook, command).await?;
        assert_eq!(
            answers(&mut notebook, "(select [?u ?l] (?u :o/met* ?l))").await?,
            ["[u:1 l:1]"],
            "{rule}"
        );
    }
    Ok(())
}

/// Two sets may leave one `?rest` though each holds what the other writes out.
/// What is read of `?rest` is then every member of it, and a set that is only
/// made is made of it.
#[dialog_common::test]
async fn it_finds_two_sets_that_share_what_is_left() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/one :the demo.l/one :as any)
        (concept :l/two :the demo.l/two :as any)
        (concept :o/rest :the demo.o/rest :as any)
        (assert (l:1 :l/one #{9 8 "a"})) (assert (l:1 :l/two #{9 8 "a"}))
        (assert (l:2 :l/one #{9 "a"})) (assert (l:2 :l/two #{8 "a"}))
        (assert (l:3 :l/one #{9 "a"})) (assert (l:3 :l/two #{8 "b"}))"#;
    answers(&mut notebook, facts).await?;
    let premises = "(?l :l/one #{9 ... ?rest}) (?l :l/two #{8 ... ?rest})";
    for (select, found) in [
        (
            format!("(select [?l ?rest] {premises})"),
            vec![r#"[l:1 #{"a" 8 9}]"#, r#"[l:2 #{"a"}]"#],
        ),
        (
            format!("(select [?l ?it] {premises} (?rest collection-member ?it))"),
            vec![r#"[l:1 "a"]"#, "[l:1 8]", "[l:1 9]", r#"[l:2 "a"]"#],
        ),
        (
            "(select [?l ?made] (?l :l/one #{9 ... ?rest}) (?made = #{8 ... ?rest}))".into(),
            vec![
                r#"[l:1 #{"a" 8}]"#,
                r#"[l:2 #{"a" 8}]"#,
                r#"[l:3 #{"a" 8}]"#,
            ],
        ),
        // `unless` asks of the `?rest` the conditions outside it give, which for
        // `l:1` is without the `9`.
        (
            "(select [?l] (?l :l/one #{9 ... ?rest}) (unless (?l :l/two #{8 ... ?rest})))".into(),
            vec!["[l:1]", "[l:3]"],
        ),
    ] {
        assert_eq!(answers(&mut notebook, &select).await?, found, "{select}");
    }
    let rule = format!("(rule (deduce (?l :o/rest ?rest)) {premises})");
    answers(&mut notebook, &rule).await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :o/rest ?rest))").await?,
        [r#"(l:1 :o/rest #{"a" 8 9})"#, r#"(l:2 :o/rest #{"a"})"#]
    );
    let asked = r#"(select (?l :o/rest #{9 8 "a"}))"#;
    assert_eq!(
        answers(&mut notebook, asked).await?,
        [r#"(l:1 :o/rest #{"a" 8 9})"#]
    );
    Ok(())
}
