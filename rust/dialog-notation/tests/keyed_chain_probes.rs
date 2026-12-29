//! Review probes for the keyed-read slice: chains of keyed reads, wide
//! bodies, chains mixing keyed reads with derived attributes and
//! concepts, chains through negation and options, and acyclic programs
//! deep enough for the missed-cycle check (`ReadsItself`) to look at
//! them: a helper concept read at every link, once or twice and over
//! many rows, recursions under a deep chain and through a collection.
//! Every program here is acyclic, or a positive recursion the analysis
//! sends to its fixpoint, so every read answers, and none is set aside.
//! Two deep reads polled together, on one task and on many threads,
//! answer what each answers alone.
//!
//! `PROBE_DEPTH` deepens a run: each chain answers at 1000 links.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The depth an exploratory run asks for, `default` unless
/// `PROBE_DEPTH` says otherwise.
fn depth(default: usize) -> usize {
    std::env::var("PROBE_DEPTH")
        .ok()
        .and_then(|depth| depth.parse().ok())
        .unwrap_or(default)
}

async fn submitted(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(answers)
}

/// `depth` keyed collections, `k0` written and each `kN` concluded by a
/// stored rule reading `k(N-1)` by a variable key.
fn keyed_chain(depth: usize) -> String {
    let mut text = String::new();
    for at in 0..depth {
        text.push_str(&format!(
            "(concept :k{at}/item :the xyz.k{at}.item :as {{text text}})\n"
        ));
    }
    text.push_str("(assert (list:a :k0/item* {\"x\" \"one\"}))\n");
    for at in 1..depth {
        text.push_str(&format!(
            "(rule (deduce (?l :k{at}/item* {{?k ?v}}))\n  (?l :k{}/item* {{?k ?v}}))\n",
            at - 1
        ));
    }
    text
}

/// A chain of keyed reads `depth` collections long answers at its end,
/// by a variable key and by a text key.
async fn a_keyed_chain_answers(depth: usize) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &keyed_chain(depth)).await?;
    let last = depth - 1;
    assert_eq!(
        answers(
            &mut notebook,
            &format!("(select (?l :k{last}/item* {{?k ?v}}))")
        )
        .await?,
        [format!(r#"(list:a :k{last}/item* {{"x" "one"}})"#)],
        "the chain's last collection, by a variable key"
    );
    submitted(
        &mut notebook,
        &format!(
            "(concept :probe/at :the demo.probe/at :as {{:v text}})
                  (rule (deduce (?l :probe/at* {{:v ?v}}))\n  (?l :k{last}/item* {{\"x\" ?v}}))"
        ),
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :probe/at* {:v ?v}))").await?,
        [r#"(list:a :probe/at* {:v "one"})"#],
        "the chain's last collection, by a text key"
    );
    Ok(())
}

/// Two hundred keyed reads deep, as criterion 13 names.
#[dialog_common::test]
async fn a_chain_of_two_hundred_keyed_reads_answers() -> Result<()> {
    a_keyed_chain_answers(depth(200)).await
}

/// A chain alternating a concept, a derived attribute and a keyed
/// collection, each reading the one before, `depth` links long.
fn mixed_chain(depth: usize) -> String {
    let mut text = String::from(
        "(concept :m/base :the xyz.m/base :as text)\n(assert (node:a :m/base \"one\"))\n",
    );
    // What link `at` reads, as a premise binding ?x and ?v.
    let read = |at: usize| -> String {
        match at % 3 {
            0 => format!("(?x :m/c{at}* {{:v ?v}})"),
            1 => format!("(?x :m/a{at}* ?v)"),
            _ => format!("(?x :m{at}/item* {{\"k\" ?v}})"),
        }
    };
    for at in 0..depth {
        let premise = match at {
            0 => "(?x :m/base ?v)".to_string(),
            _ => read(at - 1),
        };
        match at % 3 {
            0 => text.push_str(&format!("(concept :m/c{at} :the xyz.m/c{at} :as {{:v text}})
             (rule (deduce (?x :m/c{at}* {{:v ?v}}))\n  {premise})\n")),
            1 => text.push_str(&format!(
                "(concept :m/a{at} :the xyz.m/a{at} :as text)\n(rule (deduce (?x :m/a{at}* ?v))\n  {premise})\n"
            )),
            _ => text.push_str(&format!(
                "(concept :m{at}/item :the xyz.m{at}.item :as {{text text}})\n(rule (deduce (?x :m{at}/item* {{\"k\" ?v}}))\n  {premise})\n"
            )),
        }
    }
    text
}

/// A chain mixing concepts, derived attributes and keyed reads answers.
async fn a_mixed_chain_answers(depth: usize) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &mixed_chain(depth)).await?;
    let last = depth - 1;
    let select = match last % 3 {
        0 => format!("(select (?x :m/c{last}* {{:v ?v}}))"),
        1 => format!("(select (?x :m/a{last}* ?v))"),
        _ => format!("(select (?x :m{last}/item* {{\"k\" ?v}}))"),
    };
    let rows = answers(&mut notebook, &select).await?;
    assert_eq!(rows.len(), 1, "one row at the end of the chain: {rows:?}");
    assert!(rows[0].contains("\"one\""), "{rows:?}");
    Ok(())
}

#[dialog_common::test]
async fn a_chain_mixing_keyed_reads_and_derived_attributes_answers() -> Result<()> {
    a_mixed_chain_answers(depth(201)).await
}

/// A concept whose body reads `width` concepts, each a chain `deep`
/// concepts long, joined on one entity.
fn wide(width: usize, deep: usize) -> String {
    let mut text = String::from(
        "(concept :w/base :the xyz.w/base :as text)\n(assert (node:a :w/base \"one\"))\n",
    );
    let mut body = String::new();
    for column in 0..width {
        for at in 0..deep {
            let premise = match at {
                0 => "(?x :w/base ?v)".to_string(),
                _ => format!("(?x :w/c{column}x{}* {{:v ?v}})", at - 1),
            };
            text.push_str(&format!(
                "(concept :w/c{column}x{at} :the xyz.w/c{column}x{at} :as {{:v any}})
                 (rule (deduce (?x :w/c{column}x{at}* {{:v ?v}}))\n  {premise})\n"
            ));
        }
        body.push_str(&format!("  (?x :w/c{column}x{}* {{:v ?v}})\n", deep - 1));
    }
    text.push_str(&format!(
        "(concept :w/top :the xyz.w/top :as {{:v any}})
                            (rule (deduce (?x :w/top* {{:v ?v}}))\n{body})\n"
    ));
    text
}

/// A body of many premises, each a short chain, answers once.
#[dialog_common::test]
async fn a_wide_body_of_chains_answers() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &wide(depth(40), 20)).await?;
    assert_eq!(
        answers(&mut notebook, "(select (?x :w/top* {:v ?v}))").await?,
        [r#"(node:a :w/top* {:v "one"})"#]
    );
    Ok(())
}

/// A chain of `depth` concepts, each reading the one before and the
/// shared helper `h` at its own key: the helper is read once a link, on
/// one path, through a different key each time.
fn helper_chain(depth: usize) -> String {
    let mut text = String::from(
        "(concept :h/base :the xyz.h/base :as text)\n(concept :h/tag :the xyz.h/tag :as text)\n(assert (node:a :h/base \"one\"))\n(concept :h/helper :the xyz.h/helper :as {:tag text})
         (rule (deduce (?x :h/helper* {:tag ?t}))\n  (?x :h/tag* ?t))\n",
    );
    for at in 0..depth {
        text.push_str(&format!("(assert (node:a :h/tag* \"t{at}\"))\n"));
        let premise = match at {
            0 => "(?x :h/base ?v)".to_string(),
            _ => format!("(?x :h/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :h/c{at} :the xyz.h/c{at} :as {{:v any}})
             (rule (deduce (?x :h/c{at}* {{:v ?v}}))\n  {premise}\n  (?x :h/helper* {{:tag \"t{at}\"}}))\n"
        ));
    }
    text
}

/// A shared helper concept read by every link of a deep chain, each at
/// its own key: an acyclic program, which the missed-cycle check must
/// not refuse.
#[dialog_common::test]
async fn a_deep_chain_reading_one_helper_at_every_link_answers() -> Result<()> {
    let depth = depth(120);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &helper_chain(depth)).await?;
    assert_eq!(
        answers(
            &mut notebook,
            &format!("(select (?x :h/c{}* {{:v ?v}}))", depth - 1)
        )
        .await?,
        [format!(r#"(node:a :h/c{}* {{:v "one"}})"#, depth - 1)]
    );
    Ok(())
}

/// The helper chain where the helper itself is a chain `inner` deep, so
/// the helper reads sit under the chain's links, deep on the descent.
fn helper_chain_deep_helper(depth: usize, inner: usize) -> String {
    let mut text = String::from(
        "(concept :g/base :the xyz.g/base :as text)\n(concept :g/tag :the xyz.g/tag :as text)\n(assert (node:a :g/base \"one\"))\n",
    );
    for at in 0..inner {
        let premise = match at {
            0 => "(?x :g/tag* ?t)".to_string(),
            _ => format!("(?x :g/h{}* {{:tag ?t}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :g/h{at} :the xyz.g/h{at} :as {{:tag any}})
             (rule (deduce (?x :g/h{at}* {{:tag ?t}}))\n  {premise})\n"
        ));
    }
    for at in 0..depth {
        text.push_str(&format!("(assert (node:a :g/tag* \"t{at}\"))\n"));
        let premise = match at {
            0 => "(?x :g/base ?v)".to_string(),
            _ => format!("(?x :g/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :g/c{at} :the xyz.g/c{at} :as {{:v any}})
             (rule (deduce (?x :g/c{at}* {{:v ?v}}))\n  {premise}\n  (?x :g/h{}* {{:tag \"t{at}\"}}))\n",
            inner - 1
        ));
    }
    text
}

#[dialog_common::test]
async fn a_deep_chain_reading_a_deep_helper_at_every_link_answers() -> Result<()> {
    let depth = depth(80);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &helper_chain_deep_helper(depth, 30)).await?;
    assert_eq!(
        answers(
            &mut notebook,
            &format!("(select (?x :g/c{}* {{:v ?v}}))", depth - 1)
        )
        .await?,
        [format!(r#"(node:a :g/c{}* {{:v "one"}})"#, depth - 1)]
    );
    Ok(())
}

/// A recursive concept over a path of `edges` edges, read under a chain
/// of `depth` concepts.
fn recursion_under_chain(edges: usize, depth: usize) -> String {
    let mut text = String::from(
        "(concept :r/edge :the xyz.r/edge :as entity)\n(concept :r/reach :the xyz.r/reach :as {:to entity})
         (rule (deduce (?x :r/reach* {:to ?y}))\n  (?x :r/edge ?y))\n(rule (deduce (?x :r/reach* {:to ?z}))\n  (?x :r/reach* {:to ?y})\n  (?y :r/edge ?z))\n",
    );
    for at in 0..edges {
        text.push_str(&format!("(assert (n:{at} :r/edge n:{}))\n", at + 1));
    }
    for at in 0..depth {
        let premise = match at {
            0 => "(?x :r/reach* {:to ?y})".to_string(),
            _ => format!("(?x :r/c{}* {{:to ?y}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :r/c{at} :the xyz.r/c{at} :as {{:to any}})
             (rule (deduce (?x :r/c{at}* {{:to ?y}}))\n  {premise})\n"
        ));
    }
    text
}

/// A recursive concept over a long path of data, read at the bottom of a
/// deep chain: positive recursion, sent to its fixpoint.
#[dialog_common::test]
async fn a_recursion_over_a_long_path_under_a_deep_chain_answers() -> Result<()> {
    let edges = depth(60);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &recursion_under_chain(edges, 60)).await?;
    let rows = answers(&mut notebook, "(select (n:0 :r/c59* {:to ?y}))").await?;
    assert_eq!(rows.len(), edges, "n:0 reaches every node after it");
    Ok(())
}

/// A keyed collection recursion: each rule concludes one key of a
/// collection from the key before, `depth` keys long. Acyclic in its
/// data, a positive recursion over the collection in its rules.
fn keyed_recursion(depth: usize) -> String {
    let mut text = String::from(
        "(concept :q/item :the xyz.q.item :as {text text})\n(assert (list:a :q/item* {\"k0\" \"one\"}))\n",
    );
    for at in 1..depth {
        text.push_str(&format!(
            "(rule (deduce (?l :q/item* {{\"k{at}\" ?v}}))\n  (?l :q/item* {{\"k{}\" ?v}}))\n",
            at - 1
        ));
    }
    text
}

#[dialog_common::test]
async fn a_recursion_of_keys_through_one_collection_answers() -> Result<()> {
    let depth = depth(60);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &keyed_recursion(depth)).await?;
    submitted(
        &mut notebook,
        &format!(
            "(concept :probe/last :the demo.probe/last :as {{:v text}})
             (rule (deduce (?l :probe/last* {{:v ?v}}))\n  (?l :q/item* {{\"k{}\" ?v}}))",
            depth - 1
        ),
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :probe/last* {:v ?v}))").await?,
        [r#"(list:a :probe/last* {:v "one"})"#]
    );
    Ok(())
}

/// A chain of `depth` derived attributes, each holding where the one
/// before does not: every link reads the one before through `unless`.
fn negation_chain(depth: usize) -> String {
    let mut text = String::from(
        "(concept :n/base :the xyz.n/base :as text)\n(assert (node:a :n/base \"one\"))\n(concept :n/p0 :the xyz.n/p0 :as text)\n(rule (deduce (?x :n/p0 ?v))\n  (?x :n/base ?v))\n",
    );
    for at in 1..depth {
        text.push_str(&format!(
            "(concept :n/p{at} :the xyz.n/p{at} :as text)\n(rule (deduce (?x :n/p{at} ?v))\n  (?x :n/base ?v)\n  (unless (?x :n/p{} _)))\n",
            at - 1
        ));
    }
    text
}

/// Reads nested through negation, as deep as through a plain premise.
#[dialog_common::test]
async fn a_chain_through_negation_answers() -> Result<()> {
    let depth = depth(201);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &negation_chain(depth)).await?;
    let last = depth - 1;
    let expected: Vec<String> = match last % 2 {
        0 => vec![format!(r#"(node:a :n/p{last} "one")"#)],
        _ => vec![],
    };
    assert_eq!(
        answers(&mut notebook, &format!("(select (?x :n/p{last} ?v))")).await?,
        expected
    );
    Ok(())
}

/// A chain of `depth` derived attributes, each reading the one before
/// as an option.
fn option_chain(depth: usize) -> String {
    let mut text = String::from(
        "(concept :o/base :the xyz.o/base :as text)\n(assert (node:a :o/base \"one\"))\n(concept :o/a0 :the xyz.o/a0 :as text)\n(rule (deduce (?x :o/a0 ?v))\n  (?x :o/base ?v))\n",
    );
    for at in 1..depth {
        text.push_str(&format!(
            "(concept :o/a{at} :the xyz.o/a{at} :as text)\n(rule (deduce (?x :o/a{at} ?v))\n  (?x :o/base (some ?v))\n  (?x :o/a{} (option ?v)))\n",
            at - 1
        ));
    }
    text
}

/// Reads nested through an optional premise.
#[dialog_common::test]
async fn a_chain_through_options_answers() -> Result<()> {
    let depth = depth(200);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &option_chain(depth)).await?;
    let last = depth - 1;
    assert_eq!(
        answers(&mut notebook, &format!("(select (?x :o/a{last} ?v))")).await?,
        [format!(r#"(node:a :o/a{last} "one")"#)]
    );
    Ok(())
}

/// [`helper_chain`] over `rows` nodes, and with the helper read twice a
/// link, before and after the chain's premise: past the first row of a
/// read's input, its input is polled inside the read, where the reads
/// it makes meet the helper on the descent as inputs.
fn helper_chain_rows(depth: usize, rows: usize) -> String {
    let mut text = String::from(
        "(concept :hr/base :the xyz.hr/base :as text)\n(concept :hr/tag :the xyz.hr/tag :as text)\n(concept :hr/helper :the xyz.hr/helper :as {:tag text})
         (rule (deduce (?x :hr/helper* {:tag ?t}))\n  (?x :hr/tag* ?t))\n",
    );
    for row in 0..rows {
        text.push_str(&format!("(assert (node:{row} :hr/base \"v{row}\"))\n"));
    }
    for at in 0..depth {
        for row in 0..rows {
            text.push_str(&format!("(assert (node:{row} :hr/tag* \"t{at}\"))\n"));
        }
        let premise = match at {
            0 => "(?x :hr/base ?v)".to_string(),
            _ => format!("(?x :hr/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :hr/c{at} :the xyz.hr/c{at} :as {{:v any}})
             (rule (deduce (?x :hr/c{at}* {{:v ?v}}))\n  (?x :hr/helper* {{:tag \"t{at}\"}})\n  {premise}\n  (?x :hr/helper* {{:tag \"t{}\"}}))\n",
            at / 2
        ));
    }
    text
}

#[dialog_common::test]
async fn a_deep_chain_of_many_rows_reading_one_helper_twice_a_link_answers() -> Result<()> {
    let depth = depth(100);
    let rows = 4;
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &helper_chain_rows(depth, rows)).await?;
    let last = depth - 1;
    let expected: Vec<String> = (0..rows)
        .map(|row| format!(r#"(node:{row} :hr/c{last}* {{:v "v{row}"}})"#))
        .collect();
    assert_eq!(
        answers(
            &mut notebook,
            &format!("(select (?x :hr/c{last}* {{:v ?v}}))")
        )
        .await?,
        expected
    );
    Ok(())
}

/// The answers of `select` on the notebook's branch, as text, sorted,
/// asked through [`dialog_notation::apply`] with a copy of the analyzer,
/// so several can be polled at once.
async fn asked(
    mut analyzer: dialog_notation::Analyzer,
    branch: &dialog_repository::Branch,
    operator: &dialog_peer::Peer<
        dialog_storage::provider::storage::VolatileSpace,
        dialog_peer::Session,
    >,
    checked: &dialog_notation::Checked,
) -> Result<Vec<String>> {
    let applied = dialog_notation::apply(&mut analyzer, branch, checked, operator).await?;
    anyhow::ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        rows.extend(form.answered?.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// Two deep reads, a keyed chain and a mixed one, polled interleaved on
/// one task: each answers what it answers alone, their descents kept
/// apart.
#[dialog_common::test]
async fn two_deep_reads_polled_interleaved_answer_as_alone() -> Result<()> {
    let depth = depth(120);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &keyed_chain(depth)).await?;
    submitted(&mut notebook, &mixed_chain(depth)).await?;
    let last = depth - 1;
    let keyed = format!("(select (?l :k{last}/item* {{?k ?v}}))");
    let mixed = match last % 3 {
        0 => format!("(select (?x :m/c{last}* {{:v ?v}}))"),
        1 => format!("(select (?x :m/a{last}* ?v))"),
        _ => format!("(select (?x :m{last}/item* {{\"k\" ?v}}))"),
    };
    let alone_keyed = answers(&mut notebook, &keyed).await?;
    let alone_mixed = answers(&mut notebook, &mixed).await?;
    let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    // The analyzer learns the claims of both programs before the selects.
    for text in [keyed_chain(depth), mixed_chain(depth)] {
        analyzer.applied(&dialog_notation::compiler::check(&analyzer, &text));
    }
    let keyed_checked = dialog_notation::compiler::check(&analyzer, &keyed);
    let mixed_checked = dialog_notation::compiler::check(&analyzer, &mixed);
    let (a, b) = futures_util::future::join(
        asked(
            analyzer.clone(),
            &notebook.branch,
            &notebook.operator,
            &keyed_checked,
        ),
        asked(
            analyzer.clone(),
            &notebook.branch,
            &notebook.operator,
            &mixed_checked,
        ),
    )
    .await;
    assert_eq!(a?, alone_keyed);
    assert_eq!(b?, alone_mixed);
    Ok(())
}

/// The same reads, each spawned on a runtime of two worker threads and
/// asked four times at once, so their futures run on whichever thread
/// takes them.
///
/// Native only: a browser has one thread per worker. The web run of
/// `two_deep_reads_polled_interleaved_answer_as_alone` pins reads
/// polled together on the one thread there.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deep_reads_spawned_on_many_threads_answer_as_alone() -> Result<()> {
    let depth = depth(120);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &keyed_chain(depth)).await?;
    submitted(&mut notebook, &mixed_chain(depth)).await?;
    let last = depth - 1;
    let keyed = format!("(select (?l :k{last}/item* {{?k ?v}}))");
    let alone = answers(&mut notebook, &keyed).await?;
    let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    analyzer.applied(&dialog_notation::compiler::check(
        &analyzer,
        &keyed_chain(depth),
    ));
    let checked = dialog_notation::compiler::check(&analyzer, &keyed);
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let (branch, operator, checked) = (
                notebook.branch.clone(),
                notebook.operator.clone(),
                checked.clone(),
            );
            let analyzer = analyzer.clone();
            tokio::spawn(async move { asked(analyzer, &branch, &operator, &checked).await })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await??, alone);
    }
    Ok(())
}

/// A positive recursion over one collection through a read by a
/// variable key, each entry concluded under the key its predecessor's
/// key maps to, `depth` keys long.
fn keyed_successor_recursion(depth: usize) -> String {
    let mut text = String::from(
        "(concept :s/item :the xyz.s.item :as {text text})\n(concept :s/next :the xyz.s.next :as {text text})\n(assert (list:a :s/item* {\"k0\" \"one\"}))\n(rule (deduce (?l :s/item* {?n ?v}))\n  (?l :s/item* {?k ?v})\n  (list:keys :s/next* {?k ?n}))\n",
    );
    for at in 1..depth {
        text.push_str(&format!(
            "(assert (list:keys :s/next* {{\"k{}\" \"k{at}\"}}))\n",
            at - 1
        ));
    }
    text
}

/// A positive recursion through a read of a collection by a variable
/// key reaches its fixpoint: accepted at the check, it answers.
#[dialog_common::test]
async fn a_positive_recursion_through_a_variable_key_answers() -> Result<()> {
    let depth = depth(60);
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, &keyed_successor_recursion(depth)).await?;
    let rows = answers(&mut notebook, "(select (list:a :s/item* {?k ?v}))").await?;
    assert_eq!(rows.len(), depth, "{rows:?}");
    Ok(())
}
