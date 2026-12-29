//! Runs a script of notation programs and prints what each answers: not for
//! landing. `cargo run -p dialog-notation --all-features --example probe -- FILE [NAME]`
//!
//! `# name` opens a fresh replica (a stack with `memory:a` and `memory:b`);
//! `+ doc` writes a document quietly, saying only a refusal; `> doc` says its
//! rows; `raw the of kind:value [one|many]` writes a fact as a peer's arrives;
//! `live select` keeps a select, whose rows are said after each write;
//! `pull select` asks it on another branch that pulled this one;
//! `forms HEAD | SUBJECT | premise ;; premise` asks the body as a select, a
//! deduce, a map deduce and a concept, in every order, and says each
//! distinct outcome once. `HEAD` is `?v type` of what is concluded;
//! `page select` times the first ten rows and all of them;
//! `held doc` checks a document 200 times with `%` counted up and says how
//! much the analyzer then holds; `time doc` says how long a check takes;
//! `perms doc % || premise ;; premise` asks a document with its premises in
//! each order.
#![allow(deprecated, dead_code)]
use anyhow::{Result, bail};
use dialog_corpus::Value;
use dialog_html::Html;
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::live::{Live, Standing};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, Download, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;
use dialog_repository::helpers::Counting;
use futures_util::StreamExt as _;
use std::collections::BTreeMap;
use std::time::Instant;

#[path = "../tests/support/spellings.rs"]
mod spellings;
use spellings::orders;

/// The policies of tonk's pages: the hyphenated attributes its own elements
/// take, as `listed.txt` lists them, an element and its attributes a line.
fn policies() -> Result<Policies> {
    let mut html = Html::default();
    for line in include_str!("listed.txt").lines() {
        let mut words = line.split_whitespace();
        if let Some(element) = words.next() {
            html = html.listing(element, words)?;
        }
    }
    Ok(Policies::new().with(UI, html))
}

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    other: Branch,
    stack: Stack,
    analyzer: Analyzer,
    told: Vec<String>,
    kept: Vec<(String, Standing)>,
    next: usize,
}

impl Replica {
    async fn open() -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        for name in ["memory:a", "memory:b"] {
            let declared = LayerDeclaration::new(name.parse()?, LayerType::Branch);
            branch
                .transact(|transaction| {
                    let staged = transaction.assert(declared.clone());
                    async move { Ok::<_, CommitError>(staged) }
                })
                .perform(&operator)
                .await?;
        }
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        Ok(Self {
            operator,
            branch,
            other,
            stack,
            analyzer: Analyzer::new()?.with_policies(policies()?),
            told: Vec::new(),
            kept: Vec::new(),
            next: 0,
        })
    }

    async fn run(&mut self, text: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, text);
        let refused: Vec<String> = checked
            .refusals()
            .map(|refused| {
                let kind = refused
                    .refusal
                    .as_ref()
                    .map(|error| format!("{error:?}"))
                    .unwrap_or_default();
                let kind: String = kind.chars().take_while(|c| c.is_alphanumeric()).collect();
                format!("CHECK {kind}: {}", refused.message)
            })
            .collect();
        if let Some(first) = refused.first() {
            bail!("{first}");
        }
        let mut out = Vec::new();
        let writes = checked
            .steps()
            .iter()
            .any(|step| !matches!(step, Step::Query(_) | Step::Subscribed(_)));
        if writes || !checked.declarations().is_empty() {
            let (transaction, _) = stage(
                self.stack.transaction(),
                &self.analyzer,
                &checked,
                &self.operator,
            )
            .await
            .map_err(|error| anyhow::anyhow!("STAGE {error}"))?;
            transaction
                .commit()
                .publish()
                .perform(&self.operator)
                .await
                .map_err(|error| anyhow::anyhow!("COMMIT {error}"))?;
            self.branch.refresh(&self.operator).await?;
            self.analyzer.applied(&checked);
            self.told.push(text.to_string());
        }
        for diagnostic in checked.diagnostics() {
            out.push(format!("(!said {})", diagnostic.message));
        }
        let answers = answer(&self.stack, &checked, &self.operator).await;
        for form in answers.forms {
            match form.answered {
                Ok(rows) => out.extend(rows.iter().map(ToString::to_string)),
                Err(error) => bail!("RUN {error}"),
            }
            if !form.left_out.is_empty() {
                out.push(format!("(!left out {})", form.left_out.len()));
            }
        }
        out.sort();
        Ok(out)
    }

    async fn polled(&mut self) {
        for (text, standing) in &mut self.kept {
            match standing.poll(&self.operator).await {
                Ok(None) => println!("    live {text}: no change; left out {:?}", standing.left_out()),
                Ok(Some(rows)) => {
                    let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
                    rows.sort();
                    println!("    live {text}: {rows:?}; left out {:?}", standing.left_out());
                }
                Err(error) => println!("    live {text}: ERR {error}"),
            }
        }
    }

    async fn raw(&mut self, line: &str) -> Result<()> {
        let mut parts = line.splitn(3, ' ');
        let (the, of, value) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        let (value, many) = match value.strip_suffix(" many") {
            Some(value) => (value, true),
            None => (value, false),
        };
        let (kind, value) = value.split_once(':').unwrap_or_default();
        let is = match kind {
            "n" => Value::UnsignedInt(value.parse()?),
            "i" => Value::SignedInt(value.parse()?),
            "f" => Value::Float(value.parse()?),
            "t" => Value::String(value.into()),
            "b" => Value::Boolean(value.parse()?),
            "e" => Value::Entity(value.parse()?),
            other => bail!("no kind {other}"),
        };
        let statement = dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is,
            cardinality: Some(match many {
                true => dialog_query::Cardinality::Many,
                false => dialog_query::Cardinality::One,
            }),
        };
        self.branch
            .transact(|transaction| {
                let staged = transaction.assert(statement.clone());
                async move { Ok::<_, CommitError>(staged) }
            })
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    async fn pull(&mut self, select: &str) -> Result<Vec<String>> {
        self.other
            .set_upstream(&self.branch)
            .perform(&self.operator)
            .await?;
        self.other
            .pull(Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        let mut analyzer = Analyzer::new()?.with_policies(policies()?);
        for text in &self.told {
            let checked = check(&analyzer, text);
            analyzer.applied(&checked);
        }
        let checked = check(&analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("CHECK {}", refused.message);
        }
        let mut out = Vec::new();
        for form in answer(&self.other, &checked, &self.operator).await.forms {
            out.extend(form.answered?.iter().map(ToString::to_string));
        }
        out.sort();
        Ok(out)
    }

    async fn forms(&mut self, line: &str) {
        let mut parts = line.splitn(3, " | ");
        let (head, subject, body) = (
            parts.next().unwrap_or_default().trim(),
            parts.next().unwrap_or_default().trim(),
            parts.next().unwrap_or_default(),
        );
        let (value, kind) = head.split_once(' ').unwrap_or((head, "any"));
        let premises: Vec<&str> = body.split(" ;; ").map(str::trim).collect();
        for form in ["select", "deduce", "map", "concept", "live"] {
            let mut said: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for order in orders(&premises) {
                let body = order.join(" ");
                self.next += 1;
                let at = self.next;
                let result = match form {
                    "select" => self.run(&format!("(select {body})")).await,
                    "live" => self.kept_once(&format!("(select {body})")).await,
                    _ => {
                        let (define, read) = match form {
                            "deduce" => (
                                format!("(rule (deduce ({subject} :hh/o{at}* {value})) {body})"),
                                format!("(select (?s :hh/o{at}* ?vv))"),
                            ),
                            "map" => (
                                format!("(deduce {{:when #{{{body}}} :assert #{{({subject} :hh/o{at}* {value})}}}})"),
                                format!("(select (?s :hh/o{at}* ?vv))"),
                            ),
                            _ => (
                                format!("(concept :kk/c{at}* :the kk.k/c{at} :as {{:v {kind}}}) (rule (deduce ({subject} :kk/c{at}* {{:v {value}}})) {body})"),
                                format!("(select (?s :kk/c{at}* {{:v ?vv}}))"),
                            ),
                        };
                        let claim = match form {
                            "concept" => String::new(),
                            _ => format!("(concept :hh/o{at}* :the hh.h/o{at} :as {kind}) "),
                        };
                        match self.run(&format!("{claim}{define}")).await {
                            Ok(_) => self.run(&read).await,
                            Err(error) => Err(error),
                        }
                    }
                };
                let outcome = match result {
                    Ok(rows) => format!("{rows:?}").replace(&format!("{at}*"), "*"),
                    Err(error) => format!("ERR {error}").replace(&format!("{at}*"), "*"),
                };
                said.entry(outcome).or_default().push(body);
            }
            let split = said.len() > 1;
            for (outcome, bodies) in said {
                let bodies = match split {
                    true => format!(" [{}x, e.g. {}]", bodies.len(), bodies[0]),
                    false => String::new(),
                };
                println!("    {form:8} {outcome}{bodies}");
            }
        }
    }

    async fn kept_once(&mut self, text: &str) -> Result<Vec<String>> {
        let mut standing = self.keep(text)?;
        let rows = standing.poll(&self.operator).await?.unwrap_or_default();
        let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
        rows.sort();
        Ok(rows)
    }

    fn keep(&self, text: &str) -> Result<Standing> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("CHECK {}", refused.message);
        }
        for step in checked.steps() {
            if let Step::Query(query) = step {
                return Ok(Live::over(self.stack.clone()).standing((**query).clone())?);
            }
        }
        bail!("not a select")
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let script = std::fs::read_to_string(args.next().unwrap_or_default())?;
    let wanted = args.next();
    let mut replica = Replica::open().await?;
    let mut on = true;
    for line in script.lines() {
        let line = line.trim();
        if let Some(name) = line.strip_prefix("# ") {
            on = wanted.as_ref().is_none_or(|wanted| name.starts_with(wanted.as_str()));
            if on {
                println!("\n### {name}");
                replica = Replica::open().await?;
            }
            continue;
        }
        if !on || line.is_empty() || line.starts_with(';') {
            continue;
        }
        let Some((word, rest)) = line.split_once(' ') else {
            continue;
        };
        match word {
            "+" => {
                if let Err(error) = replica.run(rest).await {
                    println!("  + {rest}\n    => ERR {error}");
                }
                replica.polled().await;
            }
            ">" => {
                println!("  {rest}");
                match replica.run(rest).await {
                    Ok(rows) => println!("    => {rows:?}"),
                    Err(error) => println!("    => ERR {error}"),
                }
                replica.polled().await;
            }
            "time" => {
                let start = Instant::now();
                let checked = check(&replica.analyzer, rest);
                println!(
                    "  check of {} bytes: {:?}, {} refused",
                    rest.len(),
                    start.elapsed(),
                    checked.refusals().count()
                );
            }
            "page" => {
                let checked = check(&replica.analyzer, rest);
                let Some(Step::Query(query)) = checked
                    .steps()
                    .iter()
                    .find(|step| matches!(step, Step::Query(_)))
                else {
                    println!("  page {rest}: not a select");
                    continue;
                };
                for take in [10, usize::MAX] {
                    for _ in 0..3 {
                        let env = Counting::new(replica.operator.clone());
                        let start = Instant::now();
                        let rows = replica
                            .branch
                            .query()
                            .select(query.select.clone())
                            .perform(&env)
                            .take(take)
                            .count()
                            .await;
                        println!(
                            "  {rows} rows: {:?}, {} blocks",
                            start.elapsed(),
                            env.block_reads()
                        );
                    }
                }
            }
            "held" => {
                for at in 0..200 {
                    if at % 50 == 0 {
                        let size = format!("{:?}", replica.analyzer).len();
                        println!("  after {at} of {rest}: {size} bytes held");
                    }
                    let checked = check(&replica.analyzer, &rest.replace('%', &at.to_string()));
                    if let Some(refused) = checked.refusals().next() {
                        println!("  refused: {}", refused.message);
                        break;
                    }
                    replica.analyzer.applied(&checked);
                }
            }
            "raw" => {
                if let Err(error) = replica.raw(rest).await {
                    println!("  raw {rest}: ERR {error}");
                }
                replica.polled().await;
            }
            "live" => {
                match replica.keep(rest) {
                    Ok(standing) => replica.kept.push((rest.to_string(), standing)),
                    Err(error) => println!("  live {rest}: ERR {error}"),
                }
                replica.polled().await;
            }
            "pull" => match replica.pull(rest).await {
                Ok(rows) => println!("  pulled {rest}\n    => {rows:?}"),
                Err(error) => println!("  pulled {rest}\n    => ERR {error}"),
            },
            "forms" => {
                println!("  forms {rest}");
                replica.forms(rest).await;
            }
            "perms" => {
                let (document, premises) = rest.split_once(" || ").unwrap_or_default();
                println!("  perms {rest}");
                let premises: Vec<&str> = premises.split(" ;; ").map(str::trim).collect();
                let mut said: BTreeMap<String, Vec<String>> = BTreeMap::new();
                for order in orders(&premises) {
                    let text = document.replace('%', &order.join(" "));
                    let checked = check(&replica.analyzer, &text);
                    let outcome = match checked.refusals().next() {
                        Some(refused) => format!("CHECK {}", refused.message),
                        None if text.starts_with("(select") => match replica.run(&text).await {
                            Ok(rows) => format!("{rows:?}"),
                            Err(error) => format!("ERR {error}"),
                        },
                        None => "accepted".into(),
                    };
                    said.entry(outcome).or_default().push(text);
                }
                for (outcome, texts) in said {
                    println!("    {}x {outcome}  e.g. {}", texts.len(), texts[0]);
                }
            }
            other => println!("  ?? {other}"),
        }
    }
    Ok(())
}
