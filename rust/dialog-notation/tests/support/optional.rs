//! A list of items whose note and size may be missing, and what a rule over
//! them answers: for the tests of `(option ?x)` and `(some ?x)`.
#![allow(dead_code)]

use anyhow::{Context as _, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Error, Step, answer, apply, check, compiler, phase};
use dialog_query::DeductiveRule;
use dialog_repository::Branch;

pub const CONCEPTS: &str = "\
(concept :list/name :the demo.list/name :as text)
(concept :list/item :the demo.list/item :as entity)
(concept :list/all :the demo.list/all :as any)
(concept :list/view :the demo.list/view :as {:html any})
(concept :item/name :the demo.item/name :as text)
(concept :item/note :the demo.item/note :as (option text))
(concept :item/size :the demo.item/size :as (option natural))
(concept :item/copy :the demo.item/copy :as (option text))
(concept :item/tag :the demo.item/tag :as text)
(concept :item/told :the demo.item/told :as text)
(concept :item/any :the demo.item/any :as any)
(concept :item/deep :the demo.item/deep :as {:name text :in (option any)})
(concept :item/view :the demo.item/view :as {:html any})
(concept :item/go :the demo.item/go :as {:item entity})";

pub const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries" :list/item* i:1 :list/item* i:2))
(assert (i:1 :item/name "Milk" :item/note "oat" :item/size 2))
(assert (i:2 :item/name "Eggs"))"#;

/// The rows of a list, each with a note and a size that may be missing.
pub const ROWS: &str = "(?l :list/name ?t) (?l :list/item* ?i) (?i :item/name ?name) \
                    (?i :item/note (option ?note)) (?i :item/size (option ?size))";

/// An item, with a note that may be missing.
pub const ITEM: &str = "(?i :item/name ?name) (?i :item/note (option ?note))";

/// A program over a branch, which knows what its own documents say.
pub struct Program<'a, E> {
    pub branch: &'a Branch,
    pub analyzer: Analyzer,
    pub env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    pub async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            env,
        };
        program.write(CONCEPTS).await?;
        Ok(program)
    }

    pub async fn checked(&self, text: &str) -> Result<dialog_notation::Checked> {
        let checked = check(&self.analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        Ok(checked)
    }

    pub async fn write(&mut self, text: &str) -> Result<()> {
        let checked = self.checked(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env).await?;
        Ok(())
    }

    /// What the select `text` answers, sorted, the members of a record in the
    /// order of their names.
    pub async fn rows(&self, text: &str) -> Result<Vec<String>> {
        let checked = self.checked(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(said));
        }
        rows.sort();
        Ok(rows)
    }

    /// The select `text` kept current, where its rows are kept whole: what a
    /// program drawing the rule's shape keeps is its page's.
    pub async fn kept(&self, text: &str) -> Result<Option<Standing>> {
        let checked = self.checked(text).await?;
        let query = checked.steps().iter().find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        });
        let live = Live::new(self.branch.clone());
        Ok(query.map(|query| live.standing(query)).transpose()?)
    }
}

/// `row` as written, the members of each record in the order of their names.
pub fn said(row: &dialog_notation::Syntax) -> String {
    use dialog_notation::Syntax;
    fn ordered(tree: &Syntax) -> Syntax {
        match tree {
            Syntax::Map(entries) => {
                let mut entries: Vec<_> = entries
                    .iter()
                    .map(|(key, value)| (key.clone(), ordered(value)))
                    .collect();
                // One named as a type, `:any`, is written with its colon alone.
                entries.sort_by_key(|(key, _)| key.to_string().replace(':', ""));
                Syntax::Map(entries)
            }
            Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(ordered).collect()),
            Syntax::Application(operator, operand) => {
                let mut operand = operand.clone();
                operand.items = operand.items.iter().map(ordered).collect();
                Syntax::Application(operator.clone(), operand)
            }
            other => other.clone(),
        }
    }
    ordered(row).to_string()
}

/// A rule, a select of what it concludes, and what that answers: first, once
/// the Eggs have a note and a size too, and once nothing has either.
pub struct Case {
    pub rule: &'static str,
    pub select: &'static str,
    pub answers: [&'static [&'static str]; 3],
}

pub const LIST: &str = "(select (?l :list/all ?x))";
pub const ANY: &str = "(select (?i :item/any ?x))";

/// `rule` over the rows it names, with `word` as the mark on each value that may
/// be missing, at `%`, or none.
pub fn filled(rule: &str, word: Option<&str>) -> String {
    let mut rule = rule.replace("ROWS", ROWS).replace("ITEM", ITEM);
    for name in ["note", "size"] {
        let value = match word {
            Some(word) => format!("({word} ?{name})"),
            None => format!("?{name}"),
        };
        rule = rule.replace(&format!("%{name}"), &value);
    }
    rule
}

/// What `text` is refused for, checked beside the concepts.
pub fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let concepts = compiler::check(&analyzer, CONCEPTS);
    assert_eq!(concepts.refusals().next(), None);
    analyzer.applied(&concepts);
    let checked = compiler::check(&analyzer, text);
    let refused = checked.refusals();
    Ok(refused.filter_map(|said| said.refusal.clone()).collect())
}

/// What `case` concludes, asked by the program that wrote the rule and by one
/// that did not, once and kept current, while the values come and go.
pub async fn answers<E: Writer>(branch: &Branch, env: &E, case: &Case, word: &str) -> Result<()> {
    let mut author = Program::open(branch, env).await?;
    author.write(FACTS).await?;
    let rule = filled(case.rule, Some(word));
    author.write(&rule).await?;
    let mut second = Program::open(branch, env).await?;
    let mut kept = Vec::new();
    for program in [&author, &second] {
        if let Some(standing) = program.kept(case.select).await? {
            kept.push((standing, Vec::new()));
        }
    }
    // The rows of a page are kept by the page that draws them.
    let page = rule.starts_with("(view/html");
    assert!(page || !kept.is_empty(), "{rule} is kept by none");
    let writes = [
        "",
        r#"(assert (i:2 :item/note "free range" :item/size 12))"#,
        r#"(retract (i:1 :item/note "oat" :item/size 2))
           (retract (i:2 :item/note "free range" :item/size 12))"#,
    ];
    for (write, expected) in writes.iter().zip(case.answers) {
        if !write.is_empty() {
            second.write(write).await?;
        }
        for (who, program) in [("author", &author), ("second", &second)] {
            let rows = program.rows(case.select).await?;
            assert_eq!(rows, expected, "{who}: {rule} {write}");
        }
        for (standing, held) in &mut kept {
            if let Some(rows) = standing.poll(env).await? {
                *held = rows.iter().map(said).collect::<Vec<_>>();
                held.sort();
            }
            assert_eq!(*held, expected, "live: {rule} {write}");
        }
    }
    Ok(())
}

/// What `text` compiles to in a program that refuses nothing that may be
/// missing and takes no mark off.
pub fn compiled(text: &str) -> Result<Vec<Step>> {
    let mut relations = phase::Relations::new();
    let forms = phase::read(&format!("{CONCEPTS}{text}"))?;
    let refused = phase::declare(&forms, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let [form] = &phase::read(text)?[..] else {
        bail!("one rule: {text}");
    };
    let core = phase::expand(form).map_err(|(_, error)| error)?;
    let core = core.context("a core form")?;
    let resolved = phase::resolve(&core, &relations).map_err(|(_, error)| error)?;
    Ok(phase::compile(&resolved.primitive)?.steps)
}

/// The rules `text` is stored as by a program that refuses nothing
/// that may be missing.
pub fn unrefused(text: &str) -> Result<Vec<DeductiveRule>> {
    let mut stored = Vec::new();
    for step in compiled(text)? {
        match step {
            Step::Shaped(shaped) => stored.extend(shaped.stored.iter().cloned()),
            Step::Deduce(rule) => stored.push(*rule),
            _ => {}
        }
    }
    Ok(stored)
}
