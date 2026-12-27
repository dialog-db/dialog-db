//! The note a commit leaves beside a durable layer's pointer when it writes
//! or takes back a rule there (`dialog.branch/rules`) tells every replica
//! that pulls it, in whichever order, that the layer's rules changed: a live
//! query polled after each pull holds what a fresh read answers, with nothing
//! looked into afterwards (#1739).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, DeductiveRule, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::placement::{branch_rules_attr, memory_layer};
use crate::stack::durable::claims;
use crate::{Branch, Download, LayerDeclaration, LayerType, Stack, erased};

type Site<S> = (Peer<S, Session>, Peer<S>);

/// The layer the query reads.
fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

/// The layer the rules are written into, which the query reads no fact in.
fn other() -> Entity {
    "memory:other".parse().expect("a layer")
}

/// `doc/r` in [`notes`].
fn derived() -> Result<AttributeQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/r".parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::One),
    );
    Ok(query.with_layer(Term::Constant(Value::Entity(notes()))))
}

/// `doc/r` of [`notes`] deduced from `base`.
fn rule(base: &str) -> Result<DeductiveRule> {
    let concept = |the: &str| json!({ "with": { "v": { "the": the, "as": "boolean:" } } });
    let mut head = concept("doc/r");
    head["with"]["v"]["in"] = json!("memory:notes");
    Ok(serde_json::from_value(json!({
        "deduce": head,
        "when": [{
            "assert": concept(base),
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))?)
}

/// `the` of `of`, true, in `layer`.
fn fact(the: &str, of: &str, layer: Entity) -> Result<Changes> {
    let statement = AttributeStatement {
        the: QueryRelation::from(the.parse::<Relation>()?),
        of: of.parse()?,
        is: Value::Boolean(true),
        cardinality: Some(Cardinality::One),
    };
    let mut changes = Changes::new();
    statement.at(layer).assert(&mut changes);
    Ok(changes)
}

/// The rule deducing from `base` written into [`other`].
fn written(base: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    rule(base)?.at(other()).assert(&mut changes);
    Ok(changes)
}

/// That rule taken back.
fn withdrawn(base: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    rule(base)?.at(other()).retract(&mut changes);
    Ok(changes)
}

/// A replica and its mailbox, which the others pull and which holds what the
/// replica held when it was last brought up to date.
struct Replica {
    branch: Branch,
    stack: Stack,
    mail: Branch,
}

impl Replica {
    async fn write<S: PeerSpace>(&self, env: &Peer<S, Session>, changes: Changes) -> Result<()> {
        let transaction = self.stack.transaction().assert(changes);
        transaction.commit().publish().perform(env).await?;
        Ok(())
    }

    async fn deliver<S: PeerSpace>(&self, env: &Peer<S, Session>) -> Result<()> {
        let pull = self.mail.pull(Download::QueriedRanges);
        pull.perform(env).await?;
        Ok(())
    }

    /// Pull the primary alone, or sync the stack.
    async fn receive<S: PeerSpace>(&self, env: &Peer<S, Session>, synced: bool) -> Result<()> {
        if synced {
            let sync = self.stack.sync(Download::QueriedRanges);
            sync.perform(env).await?;
        } else {
            let pull = self.branch.pull(Download::QueriedRanges);
            pull.perform(env).await?;
        }
        Ok(())
    }

    /// How many notes the primary holds of [`other`].
    async fn noted<S: PeerSpace>(&self, env: &Peer<S, Session>) -> Result<Vec<Value>> {
        self.branch.refresh(env).await?;
        let head = self.branch.revision().expect("a head");
        let (archive, the, layer) = (self.branch.archive(), branch_rules_attr(), other());
        let held = claims(&archive, &head.tree, &the, Some(&layer), erased(env)).await?;
        Ok(held.into_iter().map(|(_, value, _)| value).collect())
    }
}

/// Three replicas that hold the same: both layers declared, with what the
/// rules read in [`notes`], and a fact in [`other`].
async fn replicas<S: PeerSpace>((env, peer): &Site<S>) -> Result<Vec<Replica>> {
    let repo = test_repo(env, peer).await;
    let mut lines = Vec::new();
    for name in ["a", "b", "c"] {
        let branch = repo.branch(name).open().perform(env).await?;
        let mail = repo.branch(format!("{name}-mail"));
        let mail = mail.open().perform(env).await?;
        if name == "a" {
            for layer in [notes(), other()] {
                let declaration = LayerDeclaration::new(layer, LayerType::Branch);
                let declared = branch.transaction().assert(declaration);
                declared.commit().publish().perform(env).await?;
            }
        }
        // One that holds nothing could not be pulled.
        let own = fact("doc/of", &format!("doc:{name}"), memory_layer())?;
        let own = branch.transaction().assert(own);
        own.commit().publish().perform(env).await?;
        branch.refresh(env).await?;
        mail.pull_from(&branch).perform(env).await?;
        mail.pull(Download::QueriedRanges).perform(env).await?;
        lines.push((branch, mail));
    }
    for (index, (branch, _)) in lines.iter().enumerate() {
        for (from, (_, mail)) in lines.iter().enumerate() {
            if from != index {
                branch.pull_from(mail).perform(env).await?;
            }
        }
    }
    let mut replicas: Vec<Replica> = Vec::new();
    for (branch, mail) in lines {
        if let Some(first) = replicas.first() {
            first.deliver(env).await?;
            branch.pull(Download::QueriedRanges).perform(env).await?;
            branch.refresh(env).await?;
        }
        let stack = branch.stack().perform(env).await?;
        let replica = Replica {
            branch,
            stack,
            mail,
        };
        if replicas.is_empty() {
            for (the, of) in [("doc/base", "doc:1"), ("doc/more", "doc:2")] {
                replica.write(env, fact(the, of, notes())?).await?;
            }
            replica
                .write(env, fact("doc/else", "doc:3", other())?)
                .await?;
        }
        replicas.push(replica);
    }
    Ok(replicas)
}

/// What the second replica writes once the first wrote a rule.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Second {
    /// Another rule, not having seen the first's.
    Apart,
    /// The first's rule taken back.
    TakesBack,
}

/// The third replica pulls what the other two wrote one after the other, in
/// both orders, polling after each.
async fn arrives<S: PeerSpace>(site: &Site<S>, second: Second, synced: bool) -> Result<()> {
    let env = &site.0;
    for first_first in [true, false] {
        let replicas = replicas(site).await?;
        let [a, b, c] = &replicas[..] else {
            unreachable!("three replicas")
        };
        let mut live = c.stack.subscription(derived()?);
        live.poll(env).await?;
        assert!(live.results().is_empty());
        assert!(c.noted(env).await?.is_empty(), "no rule was written");

        a.write(env, written("doc/base")?).await?;
        assert_eq!(a.noted(env).await?.len(), 1);
        match second {
            Second::Apart => b.write(env, written("doc/more")?).await?,
            Second::TakesBack => {
                // Only the second sees it: its mailbox carries both.
                a.deliver(env).await?;
                b.receive(env, true).await?;
                b.write(env, withdrawn("doc/base")?).await?;
            }
        }
        assert_eq!(b.noted(env).await?.len(), 1);
        let order = if first_first { [a, b] } else { [b, a] };
        for (at, from) in order.into_iter().enumerate() {
            let label = format!("{second:?}, synced {synced}, first first {first_first}, {at}");
            from.deliver(env).await?;
            c.receive(env, synced).await?;
            live.poll(env).await?;
            let asked = c.stack.query();
            let read = asked.select(derived()?).perform(env);
            let read: Vec<Claim> = read.try_vec().await?;
            let mut said: Vec<String> = read.iter().map(|row| format!("{:?}", row.of)).collect();
            let mut held: Vec<String> = (live.results().iter())
                .map(|row| format!("{:?}", row.of))
                .collect();
            said.sort();
            held.sort();
            assert_eq!(held, said, "{label}");
            if second == Second::TakesBack && !first_first {
                assert!(said.is_empty(), "{label}: taken back before it was seen");
            }
            if at == 1 {
                // Two rules written apart are two claims of where the layer
                // stands. A sync merges them; a pull leaves it at the newest.
                let rows = match (second, synced) {
                    (Second::Apart, true) => 2,
                    (Second::Apart, false) => 1,
                    (Second::TakesBack, _) => 0,
                };
                assert_eq!(said.len(), rows, "{label}: once both arrived");
            }
        }
        if second == Second::Apart && !synced {
            // So does a write into the layer, which writes no rule itself.
            c.write(env, fact("doc/else", "doc:5", other())?).await?;
            live.poll(env).await?;
            assert_eq!(live.results().len(), 2, "the write merged the rules");
        }

        // A write of facts into the layer leaves the note, and evaluates
        // nothing again.
        let before = (c.noted(env).await?, live.recomputes());
        c.write(env, fact("doc/else", "doc:4", other())?).await?;
        live.poll(env).await?;
        assert_eq!((c.noted(env).await?, live.recomputes()), before);
        assert!(!live.check(env).await?, "the notes were right");
    }
    Ok(())
}

async fn every<S: PeerSpace>(site: &Site<S>) -> Result<()> {
    for second in [Second::Apart, Second::TakesBack] {
        for synced in [false, true] {
            arrives(site, second, synced).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_rules_two_replicas_wrote_apart() -> Result<()> {
    every(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_rules_two_replicas_wrote_apart_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    every(&filesystem_session_with_peer(root.path()).await?).await
}
