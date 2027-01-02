//! An `=` between two patterns, or a variable and one, answers in a select as
//! it does in a rule holding the same premises (#2003).

use anyhow::Result;

mod support {
    #[cfg(not(target_arch = "wasm32"))]
    pub mod filesystem;
    pub mod session;
}

use support::session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const SETUP: &str = "(concept :c/v :the xyz.c/v :as natural) (concept :o/r :the xyz.o/r :as any) \
    (concept :c/m :the xyz.c/m :as any) (concept :c/l :the xyz.c/l :as any) \
    (assert (c:1 :c/v 3)) (assert (c:1 :c/m {:k 3})) (assert (c:1 :c/l [{:k 3}])) \
    (assert (c:2 :c/v 4)) (assert (c:2 :c/m {:k 4 :j 1})) (assert (c:2 :c/l [4 1]))";

/// Premises beside `(?e :c/v ?a)`, and the entities they hold of.
const PREMISES: [(&str, &[&str]); 27] = [
    ("({:k 3} = {:k ?a})", &["c:1"]),
    ("({:k ?a} = {:k 3})", &["c:1"]),
    ("({:k ?a} = {:k _})", &["c:1", "c:2"]),
    ("({:k _} = {:k ?a})", &["c:1", "c:2"]),
    ("([{:k ?a}] = [{:k _}])", &["c:1", "c:2"]),
    ("([{:k ?a}] = [{:k 4}])", &["c:2"]),
    ("([?a 1] = [_ 1])", &["c:1", "c:2"]),
    ("([?a 1] = [3 1])", &["c:1"]),
    ("({:k ?a} = {:k ?b}) (?b = 4)", &["c:2"]),
    ("({:k 3} = {:j ?a})", &[]),
    ("({:k ?a :j 1} = {:k ?a})", &[]),
    ("({:k ?a :j 1} = {:k _ ... _})", &["c:1", "c:2"]),
    ("(?w = {:k ?a}) (?e :c/m ?w)", &["c:1"]),
    ("(?w = {:k 3}) (?w = {:k ?a})", &["c:1"]),
    ("(?e :c/m ?w) (?w = {:k ?a})", &["c:1"]),
    ("(?e :c/m ?w) ({:k ?a} = ?w)", &["c:1"]),
    ("(?e :c/m ?w) (?w = {:k ?a ... _})", &["c:1", "c:2"]),
    ("(?e :c/m ?w) (?w = {:k _})", &["c:1"]),
    ("(?e :c/l ?l) (?l = [{:k ?a}])", &["c:1"]),
    ("(?e :c/l ?l) (?l = [?a _])", &["c:2"]),
    ("(?w = {:k 3}) (unless (?w = {:k ?a}))", &["c:2"]),
    ("(?w = [?a]) (unless (?w = [3]))", &["c:2"]),
    ("(?e :c/m ?w) (unless (?w = {:k 3}))", &["c:2"]),
    ("(?e :c/m ?w) (unless (?w = {:k _}))", &["c:2"]),
    ("(?e :c/m ?w) (unless (?w = {:k _ ... _}))", &[]),
    ("(unless ({:k 3} = {:k ?a}))", &["c:2"]),
    ("(?e :c/m {:k ?a})", &["c:1", "c:2"]),
];

/// The entities a report's rows, `(c:1 …)`, are of.
fn of(rows: Vec<String>) -> Vec<String> {
    let mut of: Vec<String> = rows
        .iter()
        .filter_map(|row| row.trim_start_matches(['(', '[']).split([' ', ']']).next())
        .map(str::to_string)
        .collect();
    of.sort();
    of.dedup();
    of
}

macro_rules! answers_alike {
    ($notebook:expr) => {{
        let mut wrong = Vec::new();
        for (index, (premise, expected)) in PREMISES.into_iter().enumerate() {
            let mut notebook = $notebook;
            notebook.submit(SETUP).await?;
            let select = format!("(query (deduce (my:row :my/row* [?e ?a])) (?e :c/v ?a) {premise})");
            let asked = notebook.submit(&select).await.map(|found| of(found.0));
            let rule = format!("(rule (deduce (?e :o/r* {index})) (?e :c/v ?a) {premise})");
            let ruled = match notebook.submit(&rule).await {
                Ok(_) => notebook.submit("(?e :o/r* _)").await,
                Err(error) => Err(error),
            };
            let ruled = ruled.map(|found| of(found.0));
            if !matches!((&asked, &ruled), (Ok(asked), Ok(ruled)) if asked == expected && ruled == expected) {
                wrong.push(format!("{premise}: select {asked:?}, deduce {ruled:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }};
}

#[dialog_common::test]
async fn it_answers_a_select_as_a_rule_on_a_volatile_branch() -> Result<()> {
    answers_alike!(Notebook::open().await?)
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_a_select_as_a_rule_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_select_as_a_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    answers_alike!({
        let (session, branch) = support::filesystem::branch(root.path()).await?;
        Notebook::on(session, branch)?
    })
}
