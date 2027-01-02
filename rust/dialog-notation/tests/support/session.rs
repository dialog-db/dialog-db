//! A branch of a repository kept in memory, and the syntax submitted
//! to it so far, which the tests share.
//!
//! A notebook is the one writer of its branch, so it publishes with the
//! call that fails when a commit loses a race, which is deprecated for
//! `Branch::transact`, the one that runs again.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::compiler::check;
use dialog_notation::live::LiveError;
use dialog_notation::{Analyzer, ApplyError, Diagnostic, Step, apply, not_in_force};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

#[path = "row.rs"]
pub mod row;

/// Panics where `message`, said of the document `text`, names what the
/// notation made and the author did not write: a variable the compiler
/// made, `?[2]` or `?v[1]`, or a name in the notation's own namespace,
/// `dialog.n`. What the document itself says is the author's.
pub fn spoken(text: &str, message: &str) {
    let leaks = leaks(message);
    let unwritten: Vec<&String> = leaks
        .iter()
        .filter(|leak| !text.contains(leak.as_str()))
        .collect();
    assert!(
        unwritten.is_empty(),
        "{message:?} names {unwritten:?}, which the author did not write"
    );
}

/// The names in `message` the notation makes: each variable with a
/// bracketed tag, and each name under `dialog.n`.
pub fn leaks(message: &str) -> Vec<String> {
    let chars: Vec<char> = message.chars().collect();
    let mut found = Vec::new();
    let named = |c: char| c.is_alphanumeric() || "-_./*+!<>=".contains(c);
    let mut at = 0;
    while at < chars.len() {
        if chars[at] == '?' {
            let mut end = at + 1;
            while end < chars.len() && named(chars[end]) {
                end += 1;
            }
            if end < chars.len() && chars[end] == '[' {
                let close = chars[end..]
                    .iter()
                    .position(|c| *c == ']')
                    .map(|at| end + at);
                let stop = close.map_or(chars.len(), |close| close + 1);
                found.push(chars[at..stop].iter().collect());
                at = stop;
                continue;
            }
            at = end;
            continue;
        }
        at += 1;
    }
    // An identity Dialog-DB gives a rule or a concept, `deduce:1:8w8P…`,
    // and the record it prints of one, `{this: Entity,v: Any,}`.
    for marker in ["concept:", "deduce:1:", "induce:1:"] {
        let mut rest = message;
        while let Some(at) = rest.find(marker) {
            let tail = &rest[at + marker.len()..];
            let id: String = tail
                .chars()
                .take_while(char::is_ascii_alphanumeric)
                .collect();
            // A rule and a concept are taken out by their identity, `(uninstall
            // deduce:1:…)`, and by nothing else, so a message may say that form.
            // So are two rules about syntax approved, `(assert (deduce:1:…
            // :syntax-approved-with* deduce:1:…))`.
            let before = &rest[..at];
            let after = &tail[id.len()..];
            let retracted = before.ends_with("(uninstall ")
                || (marker != "concept:"
                    && (before.ends_with(":syntax-approved-with* ")
                        || after.starts_with(" :syntax-approved-with* ")));
            if id.len() >= 32 && !retracted {
                found.push(format!("{marker}{id}"));
            }
            rest = &tail[id.len()..];
        }
    }
    if message.contains("{this: ") {
        found.push("{this: …}".into());
    }
    let mut rest = message;
    while let Some(at) = rest.find("dialog.n") {
        let tail = &rest[at..];
        let end = tail
            .find(|c: char| !(c.is_alphanumeric() || ".-_/".contains(c)))
            .unwrap_or(tail.len());
        let name = &tail[..end];
        // `dialog.node.*` is the engine's, not the notation's.
        if name == "dialog.n" || name.starts_with("dialog.n.") || name.starts_with("dialog.n/") {
            found.push(name.to_string());
        }
        rest = &tail[end.max(1)..];
    }
    found
}

/// A branch and the syntax submitted to it so far.
pub struct Notebook<E = Peer<VolatileSpace, Session>> {
    pub operator: E,
    pub branch: Branch,
    analyzer: Analyzer,
}

impl Notebook {
    #[allow(dead_code)]
    pub async fn open() -> Result<Self> {
        Self::open_with(dialog_html::policies()).await
    }

    /// Two notebooks on two branches of one repository, `main` and
    /// `other`, written by one operator: two replicas' histories, which a
    /// pull of one from the other merges.
    #[allow(dead_code)]
    pub async fn open_two() -> Result<(Self, Self)> {
        let mut opened = Self::open_branches(&["main", "other"]).await?.into_iter();
        match (opened.next(), opened.next()) {
            (Some(main), Some(other)) => Ok((main, other)),
            _ => Err(anyhow::anyhow!("two branches")),
        }
    }

    /// A notebook on each branch `names` names, of one repository,
    /// written by one operator.
    #[allow(dead_code)]
    pub async fn open_branches(names: &[&str]) -> Result<Vec<Self>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut opened = Vec::new();
        for name in names {
            opened.push(Notebook {
                operator: operator.clone(),
                branch: repo.branch(*name).open().perform(&operator).await?,
                analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            });
        }
        Ok(opened)
    }

    /// A notebook whose analyzer is `analyzer`: one given a display
    /// macro of its own.
    #[allow(dead_code)]
    pub async fn open_analyzed(analyzer: Analyzer) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Ok(Notebook {
            operator,
            branch,
            analyzer,
        })
    }

    /// A notebook whose analyzer reads views under `policies`.
    #[allow(dead_code)]
    pub async fn open_with(policies: dialog_notation::view::policy::Policies) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Ok(Notebook {
            operator,
            branch,
            analyzer: Analyzer::new()?.with_policies(policies),
        })
    }
}

impl<E: dialog_notation::apply::Writer> Notebook<E> {
    #[allow(dead_code)]
    pub fn on(operator: E, branch: Branch) -> Result<Self> {
        Ok(Self {
            operator,
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        })
    }

    /// `text` checked, with nothing written to the branch. Where it is taken,
    /// its definitions are known from here on.
    #[allow(dead_code)]
    pub fn check(&mut self, text: &str) -> dialog_notation::Checked {
        let checked = check(&self.analyzer, text);
        if checked.refusals().next().is_none() {
            self.analyzer.applied(&checked);
        }
        checked
    }

    /// Submit a document: one transaction for what it writes, installs
    /// and issues, then its queries against the result. The report is
    /// every row, as written, sorted. Whatever refuses it is in the
    /// author's terms.
    pub async fn submit(&mut self, text: &str) -> Result<(Vec<String>, Vec<Diagnostic>)> {
        let submitted = self.submitted(text).await;
        match &submitted {
            Ok((_, diagnostics)) => diagnostics
                .iter()
                .for_each(|diagnostic| spoken(text, &diagnostic.message)),
            Err(error) => spoken(text, &format!("{error:#}")),
        }
        submitted
    }

    /// Read the branch with a new analyzer for the texts a migration makes of
    /// an older release's rules.
    #[allow(dead_code)]
    pub fn moving(&mut self) -> Result<()> {
        self.reopen(&[])?;
        self.analyzer = self.analyzer.clone().for_migration();
        Ok(())
    }

    /// Read the branch with a new analyzer, told of `documents`, which the
    /// branch holds, in their order.
    #[allow(dead_code)]
    pub fn reopen(&mut self, documents: &[&str]) -> Result<()> {
        self.analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        for document in documents {
            let checked = check(&self.analyzer, document);
            if let Some(refused) = checked.refusals().next() {
                anyhow::bail!("{document}: {}", refused.message);
            }
            self.analyzer.applied(&checked);
        }
        Ok(())
    }

    /// [`submit`](Self::submit), with no check of what it is told: the
    /// document checked and applied by the crate's own driver,
    /// [`apply`], and the answers said as text.
    pub async fn submitted(&mut self, text: &str) -> Result<(Vec<String>, Vec<Diagnostic>)> {
        let checked =
            dialog_notation::check(&self.analyzer, &self.branch, text, &self.operator).await?;
        let applied = match apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await
        {
            Ok(applied) => applied,
            Err(ApplyError::Refused(refused)) => {
                // The first refusal is the error, said with where it is.
                let place = match refused.span {
                    Some(span) => format!(
                        "line {}, column {}",
                        span.start.line + 1,
                        span.start.column + 1
                    ),
                    None => "somewhere in the document".into(),
                };
                let error = match refused.refusal {
                    Some(error) => anyhow::Error::new(error),
                    None => anyhow::anyhow!(refused.message),
                };
                return Err(error.context(place));
            }
            Err(error) => return Err(unwrapped(error)),
        };
        let mut report: Vec<String> = Vec::new();
        for form in applied.answers.forms {
            let rows = form.answered.map_err(live)?;
            report.extend(rows.iter().map(row::value));
        }
        // Sorted, so a report reads the same whatever order the rows came
        // in, and never deduplicated: an answer given twice is seen twice.
        report.sort();
        // Whoever submits a document reads what it did, so is told too why a
        // definition it had stored already is not in force.
        let mut diagnostics = applied.diagnostics;
        let report_of = &applied.report;
        diagnostics.extend(not_in_force(&self.branch, &checked, report_of, &self.operator).await?);
        Ok((report, diagnostics))
    }
}

impl<E: dialog_notation::apply::Writer> Notebook<E> {
    /// Submit `text`, whose rules may close a cycle through an absence test:
    /// the commit is refused then, and the document lands as a peer's data
    /// does, which no commit can refuse. What the document was told where the
    /// commit took it, and `None` where it was refused.
    #[allow(dead_code)]
    pub async fn lands(&mut self, text: &str) -> Result<Option<Vec<Diagnostic>>> {
        let refused = match self.submitted(text).await {
            Ok((_, told)) => return Ok(Some(told)),
            Err(refused) => refused,
        };
        let message = format!("{refused:#}");
        if !["closes-cycle: ", "tests-itself: "]
            .iter()
            .any(|code| message.contains(code))
        {
            return Err(refused);
        }
        let checked = check(&self.analyzer, text);
        let mut arriving = Changes::new();
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => rule.rule.clone().assert(&mut arriving),
                Step::Assert(facts) => facts.clone().assert(&mut arriving),
                _ => anyhow::bail!("{text}: only facts and deductions arrive here"),
            }
        }
        dialog_repository::arrive(&self.branch, &self.operator, arriving).await?;
        self.branch.refresh(&self.operator).await?;
        self.analyzer.applied(&checked);
        Ok(None)
    }
}

impl<E> Notebook<E> {
    /// The select `text` of facts or of a concept, checked by what was
    /// submitted so far, as the query [`Live`](dialog_notation::live::Live)
    /// keeps standing or asks once.
    #[allow(dead_code)]
    pub fn select(&mut self, text: &str) -> Result<dialog_notation::Query> {
        let checked = check(&self.analyzer.clone(), text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{}", refused.message);
        }
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                dialog_notation::Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("not a select of facts or a concept: {text}"))
    }
}

impl Notebook {
    /// The select `text` of a concept kept current as a page keeps it,
    /// [`Live::standing`](dialog_notation::live::Live::standing) on the
    /// branch, which lays the rules the query reads on the session's
    /// overlay and holds them there, and a subscription of the query on
    /// the same branch, by the call the standing select makes,
    /// [`Branch::subscribe`], that counts the rows each of its
    /// evaluations reads from the store. Polling the subscription reads
    /// what polling the standing select would; the standing one is never
    /// polled, so nothing is read twice.
    #[allow(dead_code)]
    pub fn counted(
        &mut self,
        text: &str,
    ) -> Result<(
        dialog_notation::Query,
        dialog_notation::live::Standing,
        dialog_repository::Subscription<dialog_query::ConceptQuery>,
    )> {
        let query = self.select(text)?;
        let standing = dialog_notation::live::Live::new(self.branch.clone()).standing(&query)?;
        let subscription = self.branch.subscribe(query.select.clone()).counting();
        Ok((query, standing, subscription))
    }

    /// The select `text` of a view, checked by what was submitted so far,
    /// kept on the branch as its subscription and drawn on `host`, a page
    /// holding nothing until its first [`frame`](Self::frame).
    #[allow(dead_code)]
    pub async fn page<H: dialog_html::HtmlHost>(&mut self, text: &str, host: H) -> Result<Page<H>> {
        let checked = check(&self.analyzer, text);
        let subscription = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                dialog_notation::Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("no subscription: {:?}", checked.steps()))?;
        // Kept on the branch, as a submit writes, so it reads the branch's
        // session overlay where `session:` facts land.
        let leveled = dialog_notation::live::Live::new(self.branch.clone()).watch(&subscription)?;
        let mount = dialog_notation::view::mount::Mount::new(leveled.chains().to_vec())?;
        let places = dialog_notation::view::places::Places::shaped(
            &subscription.shaped,
            &dialog_html::policies(),
        )?;
        Ok(Page {
            leveled,
            mount,
            html: dialog_html::HtmlMount::new(host, places)?,
        })
    }

    /// The edits of what changed on the branch since `page`'s last frame,
    /// drawn on it.
    #[allow(dead_code)]
    pub async fn frame<H: dialog_html::HtmlHost>(
        &self,
        page: &mut Page<H>,
    ) -> Result<Vec<dialog_notation::view::mount::Edit>> {
        self.branch.refresh(&self.operator).await?;
        let edits = page.mount.apply(page.leveled.poll(&self.operator).await?)?;
        page.html.apply(&edits)?;
        Ok(edits)
    }
}

/// A select of a view kept on a notebook's branch, and the page its
/// edits draw ([`Notebook::page`]).
#[allow(dead_code)]
pub struct Page<H: dialog_html::HtmlHost> {
    pub leveled: dialog_notation::view::leveled::Leveled,
    pub mount: dialog_notation::view::mount::Mount,
    pub html: dialog_html::HtmlMount<H>,
}

/// The notation's own error where the driver failed with one, so a
/// refusal reads as it does when nothing is driven.
fn unwrapped(error: ApplyError) -> anyhow::Error {
    match error {
        ApplyError::Notation(error) => anyhow::Error::new(error),
        other => anyhow::Error::new(other),
    }
}

/// The notation's own error where a form was not answered with one.
fn live(error: LiveError) -> anyhow::Error {
    match error {
        LiveError::Notation(error) => anyhow::Error::new(error),
        other => anyhow::Error::new(other),
    }
}

/// A renderer for a test's other displays that accepts every name:
/// `[:line …]` on a terminal. The tests that use it are about how a
/// display is chosen, not what a renderer accepts.
#[derive(Debug)]
pub struct AcceptsEveryName;

impl dialog_notation::view::policy::Policy for AcceptsEveryName {
    fn element(
        &self,
        _: &str,
        _: dialog_notation::view::Namespace,
        _: &dialog_notation::Syntax,
    ) -> Result<(), dialog_notation::Error> {
        Ok(())
    }

    fn attribute(
        &self,
        _: &str,
        _: dialog_notation::view::Namespace,
        _: &str,
        _: &dialog_notation::view::Attribute,
    ) -> Result<(), dialog_notation::Error> {
        Ok(())
    }
}

/// The page's policy for `ui`, and one that accepts every name for the
/// tests' other displays, `tui` and `gui`.
#[allow(dead_code)]
pub fn renderers() -> dialog_notation::view::policy::Policies {
    dialog_html::policies()
        .with("tui", AcceptsEveryName)
        .with("gui", AcceptsEveryName)
}
