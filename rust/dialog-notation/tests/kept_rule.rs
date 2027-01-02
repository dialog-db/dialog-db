//! A rule the check accepts is stored and answers, where its body holds a
//! list or a map of constants (#2058) or builds one for a `coalesce` (#2047),
//! or its head says a fact twice (#2068).

use anyhow::Result;

mod support {
    #[cfg(not(target_arch = "wasm32"))]
    pub mod filesystem;
    pub mod session;
}

use support::session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const SETUP: &str = "(concept :c/v :the xyz.c/v :as natural) (concept :c/w :the xyz.c/w :as natural) \
    (concept :o/r :the xyz.o/r :as any) (concept :o/m :the xyz.o/m :as natural) (assert (c:1 :c/v 3)) (assert (c:1 :c/w 4))";

/// Rules, and the values each concludes of `c:1`.
const RULES: [(&str, &[&str]); 16] = [
    (
        "(rule (deduce (?e :o/r* 1)) (?e :c/v ?v) (?h = [:a 1]) (?h = [:a 1.0]))",
        &["1"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) ([1] = ?h))",
        &["3"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) ([:a 1] = ?h))",
        &["3"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) ({:k 1} = ?h))",
        &["3"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) (#{1} = ?h))",
        &["3"],
    ),
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) (?h = [:a 1]))",
        &["[:a 1]"],
    ),
    // In a list it is a whole number, past what 64 bits hold.
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) (?h = [1e19 {:k -1e19}]))",
        &["[10000000000000000000 {:k -10000000000000000000}]"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) (?h = [1e30 {:k -1e30}]))",
        &["3"],
    ),
    (
        "(rule (deduce (?e :o/r* ?v)) (?e :c/v ?v) (unless ([1] = ?v)))",
        &["3"],
    ),
    (
        "(deduce {:when #{(?e :c/v ?v) (?e :c/w ?w)} \
         :assert #{(?e :o/r* ?v) (?e :o/r* ?v)}})",
        &["3"],
    ),
    (
        "(deduce {:when #{(?e :c/v ?v) (?e :c/w ?w)} \
         :assert #{(?e :o/r* ?w) (?e :o/r* ?v) (?e :o/r* ?w)}})",
        &["3", "4"],
    ),
    (
        "(deduce {:when #{(?e :c/v* ?v) (?e :c/w ?w)} \
         :assert #{(?e :o/m (count ?v)) (?e :o/m (count ?v))}})",
        &["1"],
    ),
    // A fallback or a source that the rule builds.
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) (?e :o/m (option ?m)) \
         ({:source ?m :fallback [?v 1]} coalesce ?h))",
        &["[3 1]"],
    ),
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) (?e :o/m (option ?m)) \
         ({:source ?m :fallback {:k ?v}} coalesce ?h))",
        &["{:k 3}"],
    ),
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) (?e :o/m (option ?m)) \
         ({:source ?m :fallback #{?v}} coalesce ?h))",
        &["#{3}"],
    ),
    (
        "(rule (deduce (?e :o/r* ?h)) (?e :c/v ?v) \
         ({:source [?v 1] :fallback ?v} coalesce ?h))",
        &["[3 1]"],
    ),
];

macro_rules! answers {
    ($notebook:expr) => {{
        let mut wrong = Vec::new();
        for (rule, expected) in RULES {
            let mut notebook = $notebook;
            notebook.submit(SETUP).await?;
            let mut rows: Vec<String> = match notebook.submit(rule).await {
                Ok(_) => {
                    let mut rows = notebook.submit("(select (?e :o/r* ?r))").await?.0;
                    rows.extend(notebook.submit("(select (?e :o/m ?r))").await?.0);
                    rows.iter()
                        .map(|row| row.replace(":o/m", ":o/r*"))
                        .collect()
                }
                Err(error) => vec![format!("{error:#}")],
            };
            rows.sort();
            let expected: Vec<String> = expected
                .iter()
                .map(|value| format!("(c:1 :o/r* {value})"))
                .collect();
            if rows != expected {
                wrong.push(format!("{rule}: {rows:?}, not {expected:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }};
}

#[dialog_common::test]
async fn it_answers_an_accepted_rule_on_a_volatile_branch() -> Result<()> {
    answers!(Notebook::open().await?);
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_an_accepted_rule_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_an_accepted_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut at = 0;
    answers!({
        at += 1;
        let (session, branch) =
            support::filesystem::branch(&root.path().join(at.to_string())).await?;
        Notebook::on(session, branch)?
    });
    Ok(())
}
