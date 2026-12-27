#![allow(deprecated, dead_code)]
//! The command log of tonk's core (its six `induce` rules) with providers that
//! answer, fail and report progress. `log LIBRARY`, a file of one document.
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


use dialog_corpus::{Changes, Entity, Value, Statement as _};
use dialog_query::{AttributeDescriptor, Cardinality, ConceptDescriptor, the};
use dialog_repository::{Failure, Provider, channel_layer};

fn concept_of(the: dialog_query::attribute::Relation) -> Result<ConceptDescriptor> {
    Ok(ConceptDescriptor::try_from([(
        "go",
        AttributeDescriptor::new(the, "", Cardinality::One, None),
    )])?)
}

const READS: [&str; 8] = [
    "(select (?t :tonk/invocation ?r))",
    "(select (?t :invocation/answered ?r :in :session))",
    "(select (?t :invocation/failed ?r :in :session))",
    "(select (?t :invocation/unhandled ?r :in :session))",
    "(select (?t :invocation/state ?r :in :session))",
    "(select (?t :tonk/state ?r))",
    "(select (?t :invocation/answered ?r))",
    "(select (?t :command/invoked-at ?r :in _))",
];

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let library = std::fs::read_to_string(std::env::args().nth(1).context("a library")?)?;
    let replica = Replica::open(&library).await?;
    let stack = replica.stack.clone();
    let operator = replica.operator.clone();
    let good = concept_of(the!("cmd.good/go").into())?;
    println!("the good provider's concept is {}", good.this());
    let env = operator.clone();
    stack.provide(Provider::new(&good, move |command| {
        let env = env.clone();
        async move {
            let state: Entity = "status:creating".parse().map_err(|_| Failure::new("entity"))?;
            command
                .progress(Value::Entity(state.clone()))
                .perform(&env)
                .await
                .map_err(|error| Failure::new(error.to_string()))?;
            let mut answer = Changes::new();
            the!("xyz.tonk.state/reported")
                .of(state)
                .is("Creating the space".to_string())
                .at(channel_layer())
                .assert(&mut answer);
            Ok(answer)
        }
    }))?;
    stack.provide(Provider::new(&concept_of(the!("cmd.bad/go").into())?, |_| async {
        Err(Failure::new("no network"))
    }))?;
    let mut kept = Vec::new();
    for read in READS {
        kept.push((replica.keep(read)?, Vec::new()));
    }
    for (name, followed) in [("good", true), ("bad", true), ("none", true), ("good", false)] {
        let of: Entity = format!("cmd:{name}{}", if followed { "" } else { "-unfollowed" }).parse()?;
        let go = match name {
            "good" => the!("cmd.good/go"),
            "bad" => the!("cmd.bad/go"),
            _ => the!("cmd.none/go"),
        };
        let mut invocation = stack.invoke(go.of(of.clone()).is(true));
        if followed {
            invocation = invocation
                .invoke(the!("xyz.tonk.command/invoked-at").of(of.clone()).is(5.5f64))
                .invoke(the!("xyz.tonk.command/concept").of(of.clone()).is("xyz.tonk:x".parse::<Entity>()?));
        }
        let report = invocation.perform(&operator).await?;
        let mut effect = report.effect().perform(&operator).await?;
        while effect.remaining() {
            effect = effect.effect().perform(&operator).await?;
        }
        println!("{of}: answered {:?}, failed {:?}, unhandled {:?}", effect.answered(), effect.failed(), effect.unhandled());
        for (standing, held) in &mut kept {
            replica.poll(standing, held).await?;
        }
    }
    for (read, (_, held)) in READS.iter().zip(&kept) {
        let anew = replica.rows(read).await?;
        println!("{read}\n    {anew:?}\n    live the same: {}", *held == anew);
    }
    replica.branch.refresh(&operator).await?;
    let fresh = replica.branch.stack().perform(&operator).await?;
    let checked = check(&replica.analyzer, "(select (?t :invocation/invoked ?r :in _))");
    for form in dialog_notation::answer(&fresh, &checked, &operator).await.forms {
        println!("in a new stack over the branch: {:?}", form.answered?.iter().map(ToString::to_string).collect::<Vec<_>>());
    }
    Ok(())
}
