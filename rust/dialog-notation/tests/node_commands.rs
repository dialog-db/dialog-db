//! An `induce` invokes the two commands about nodes the engine answers, a
//! probe and a fetch, and no other of `dialog.`'s (#2106). A node a person
//! opens is fetched; the nodes it names are asked after, not fetched.

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash;
use dialog_corpus::{Cardinality, Entity, Relation, Selector, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, answer, stage};
use dialog_query::attribute::AttributeStatement;
use dialog_remote_fs::simulation;
use dialog_repository::{Branch, Stack, holdings, session_layer};
use std::collections::BTreeMap;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::{Env, Origin, connect};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
    (concept :look/into :the xyz.look/into :as entity)
    (concept :look/name :the xyz.look/name :as text)
    (concept :fill/v :the xyz.fill/v :as text)
    (concept :node/probe :the dialog.node.probe/node :as entity)
    (concept :node/fetch :the dialog.node.fetch/node :as entity)
    (concept :node/probed :the dialog.node.probed/node :as entity)
    (concept :node/probed-local :the dialog.node.probed/local :as boolean)
    (concept :node/fetched :the dialog.node.fetched/node :as entity)
    (concept :node/fetched-local :the dialog.node.fetched/local :as boolean)
    (concept :node/held :the xyz.node/held :as boolean)";

/// Opening a node fetches it, and each answer is kept for the session.
const RULES: &str = "
    (induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/fetch! ?n)}})
    (induce {:when #{(?a :node/probed! ?n) (?a :node/probed-local! ?local)}
             :assert #{(?n :node/held ?local :in :session)}})
    (induce {:when #{(?a :node/fetched! ?n) (?a :node/fetched-local! ?local)}
             :assert #{(?n :node/held ?local :in :session)}})";

/// Opening a node asks after each node it names, the premises as `order`.
fn probing(order: &[String]) -> String {
    format!(
        "(induce {{:when #{{{}}} :assert #{{(?child :node/probe! ?child)}}}})",
        order.join(" ")
    )
}

/// The premises of [`probing`].
const OPENED: [&str; 2] = ["(_ :look/into! ?n)", "(?n tree-span {:node ?child})"];

/// The refusals of `text` after the claims.
fn refused(text: &str) -> Result<Vec<Error>> {
    let checked = check(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{CLAIMS} {text}"),
    );
    Ok(checked
        .refusals()
        .filter_map(|told| told.refusal.clone())
        .collect())
}

/// Invoke `(_ :look/into! node)` through `stack` and run what it leads to
/// until no command is left.
async fn open(stack: &Stack, at: usize, node: &Entity, env: &Env) -> Result<()> {
    let invoked = AttributeStatement {
        the: "xyz.look/into".parse::<Relation>()?.into(),
        of: format!("invocation:{at}").parse()?,
        is: Value::Entity(node.clone()),
        cardinality: Some(Cardinality::One),
    };
    let report = stack.invoke(invoked).perform(env).await?;
    let mut effect = report.effect().perform(env).await?;
    for _ in 0..8 {
        anyhow::ensure!(effect.failed().is_empty(), "{:?}", effect.failed());
        if !effect.remaining() {
            return Ok(());
        }
        effect = effect.effect().perform(env).await?;
    }
    anyhow::bail!("commands are left after eight steps")
}

/// Whether each node asked after or fetched is held, as the session says.
fn held(stack: &Stack) -> Result<BTreeMap<Entity, bool>> {
    let session = stack.session(&session_layer())?;
    let kept = session.scan(&Selector::new().the("xyz.node/held".parse::<Relation>()?));
    kept.into_iter()
        .map(|fact| match fact.is {
            Value::Boolean(local) => Ok((fact.of, local)),
            other => anyhow::bail!("{other:?} is no answer"),
        })
        .collect()
}

/// The root of `branch`'s tree.
fn root(branch: &Branch) -> Result<Entity> {
    let revision = branch.revision().context("a revision")?;
    Ok(Entity::from_node(revision.tree.hash())?)
}

/// The root of a branch of `origin` that no replica of it follows: the
/// remote has its blocks, and a replica none.
async fn elsewhere(origin: &Origin) -> Result<Entity> {
    let writer = &origin.writer;
    let branch = origin.repository.branch("other");
    let branch = branch.open().perform(writer).await?;
    let remote = connect(&origin.address, origin.repository.did(), writer).await?;
    let served = remote.branch("other").open().perform(writer).await?;
    branch.set_upstream(served).perform(writer).await?;
    let mut filled = Notebook::on(writer.clone(), branch.clone())?;
    filled.submit(CLAIMS).await?;
    filled.submit(&filling()).await?;
    branch.push().perform(writer).await?.context("push")?;
    root(&branch)
}

/// As many facts as make a tree of two levels.
fn filling() -> String {
    let pad = "p".repeat(160);
    (0..600)
        .map(|at| format!("(assert (fill:{at} :fill/v \"{at}-{pad}\"))"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Only an `induce` invokes one of the two, into the channel: a deduction, a
/// document's own assert, a write into a layer that keeps it, a named
/// channel, a retraction and any other name of `dialog.` are refused, and
/// nothing is written.
#[dialog_common::test]
async fn it_lets_an_induction_alone_invoke_the_two() -> Result<()> {
    let probe = "dialog.node.probe/node";
    let fetch = "dialog.node.fetch/node";
    for (text, attribute) in [
        (
            "(rule (deduce (?n :node/probe ?n)) (?n :look/name _))",
            probe,
        ),
        ("(assert (node:1 :node/fetch! node:1))", fetch),
        ("(assert (node:1 :node/fetch node:1))", fetch),
        (
            "(induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/fetch ?n)}})",
            fetch,
        ),
        (
            "(induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/probe ?n :in :session)}})",
            probe,
        ),
        (
            "(induce {:when #{(_ :look/into! ?n)}
                      :assert #{(?n :node/probe ?n :in channel:outbox)}})",
            probe,
        ),
        (
            "(induce {:when #{(_ :look/into! ?n)} :retract #{(?n :node/probe ?n)}})",
            probe,
        ),
        (
            "(induce {:when #{(_ :look/into! ?n)} :retract #{(?n :node/fetch! ?n)}})",
            fetch,
        ),
        // The same relation as an entry of a dictionary over its domain.
        (
            r#"(concept :nf/d :the dialog.node.fetch :as {text entity})
               (induce {:when #{(_ :look/into! ?n)} :retract #{(?n :nf/d {"node" ?n} :in :channel)}})"#,
            fetch,
        ),
        (
            r#"(concept :nf/d :the dialog.node.fetch :as {text entity})
               (induce {:when #{(_ :look/into! ?n)} :retract #{(?n :nf/d! {"node" ?n})}})"#,
            fetch,
        ),
        (
            r#"(concept :nf/d :the dialog.node.fetch :as {text entity})
               (induce {:when #{(_ :look/into! ?n)} :assert #{(?n :nf/d {"node" ?n} :in :channel)}})"#,
            fetch,
        ),
        (
            r#"(concept :nf/d :the dialog.node.fetch :as {text entity})
               (induce {:when #{(_ :look/into! ?n)} :assert #{(?n :nf/d! {"node" ?n})}})"#,
            fetch,
        ),
        // The answers are the engine's to give.
        (
            "(induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/probed-local! true)}})",
            "dialog.node.probed/local",
        ),
        (
            "(concept :node/other :the dialog.node.other/node :as entity)
             (induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/other! ?n)}})",
            "dialog.node.other/node",
        ),
        (
            "(concept :rule/invalid :the dialog.rule/invalid :as text)
             (induce {:when #{(_ :look/into! ?n)} :assert #{(?n :rule/invalid! \"no\")}})",
            "dialog.rule/invalid",
        ),
    ] {
        let refusals = refused(text)?;
        assert!(
            matches!(&refusals[..], [Error::DialogOwned(said)] if said == attribute),
            "{text}: {refusals:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let before = notebook.branch.revision();
        let written = notebook.submit(text).await;
        let error = written.expect_err(text).downcast::<Error>()?;
        assert!(matches!(&error, Error::DialogOwned(said) if said == attribute));
        assert_eq!(notebook.branch.revision(), before, "{text}");
    }
    let said = refused("(assert (node:1 :node/fetch! node:1))")?[0].to_string();
    assert!(said.contains("an `induce` invokes it"), "{said}");
    for invoked in [
        "(induce {:when #{(_ :look/into! ?n)} :assert #{(?n :node/probe! ?n)}})",
        "(induce {:when #{(_ :look/into! ?n)} :assert #{(:node/fetch! ?n)}})",
    ] {
        assert_eq!(refused(invoked)?, [], "{invoked}");
    }
    Ok(())
}

/// Opening a node on a replica that has none of it: that node is fetched and
/// none it names is, each of those is known not to be held, and the program
/// came with a sync. In either order of the premises.
#[dialog_common::test]
async fn it_fetches_the_node_opened_and_asks_after_those_it_names() -> Result<()> {
    for order in orders(&OPENED) {
        let origin = Origin::counting().await?;
        let writer = &origin.writer;
        let mut author = Notebook::on(writer.clone(), origin.branch.clone())?;
        author
            .submit(&format!("{CLAIMS} {RULES} {}", probing(&order)))
            .await?;

        let root = elsewhere(&origin).await?;

        let (reader, branch) = origin.replica().await?;
        let stack = branch.stack().perform(&reader).await?;
        holdings::provide(&stack, reader.clone())?;
        // What the replica reads of its own branch it reads before, by
        // opening a node nobody has.
        let nowhere = Entity::from_node(&[7u8; 32])?;
        open(&stack, 1, &nowhere, &reader).await?;
        assert_eq!(held(&stack)?, BTreeMap::from([(nowhere.clone(), false)]));

        let before = branch.revision();
        simulation::reset_tally();
        open(&stack, 2, &root, &reader).await?;
        let asked = simulation::get_ledger();
        let mut known = held(&stack)?;
        known.remove(&nowhere);
        assert_eq!(known.remove(&root), Some(true), "{order:?}");
        assert!(known.len() > 1, "{known:?}");
        assert!(known.values().all(|local| !local), "{known:?}");
        assert_eq!((asked.requests(), asked.unique_blocks()), (1, 1));

        // Opening one of them brings that one alone. It names nodes of its own
        // where the tree has a third level: some of its facts have random keys,
        // and about one such tree in a hundred has one.
        let child = known.keys().next().context("a child")?.clone();
        simulation::reset_tally();
        open(&stack, 3, &child, &reader).await?;
        let mut later = held(&stack)?;
        later.remove(&nowhere);
        later.remove(&root);
        assert_eq!(later.remove(&child), Some(true), "{order:?}");
        known.remove(&child);
        assert!(later.values().all(|local| !local), "{order:?}: {later:?}");
        assert!(known.keys().all(|node| later.contains_key(node)));
        assert_eq!(simulation::get_ledger().requests(), 1, "{order:?}");
        assert_eq!(branch.revision(), before, "nothing is committed");
    }
    Ok(())
}

/// A page reads a node an open one names only where this replica is known to
/// hold it, whatever order the rule's premises are written in: the others
/// are not fetched by being named.
#[dialog_common::test]
async fn it_reads_a_node_named_only_where_it_is_held() -> Result<()> {
    let premises = [
        "(_ :look/into* ?p :in :session)",
        "(?p tree-span {:node ?n})",
        "(?n :node/held true :in :session)",
        "(?n tree-node {:size ?size})",
    ];
    let origin = Origin::counting().await?;
    let root = elsewhere(&origin).await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    let claims = "(concept :node/size :the xyz.node/size :as natural)";
    let probing = probing(&OPENED.map(String::from));
    author
        .submit(&format!(
            "{CLAIMS} {claims} {RULES} {probing}
             (induce {{:when #{{(_ :look/into! ?n)}}
                       :assert #{{(look:1 :look/into* ?n :in :session)}}}})"
        ))
        .await?;
    for order in orders(&premises) {
        let rule = format!("(rule (deduce (?n :node/size ?size)) {})", order.join(" "));
        let (reader, branch) = origin.replica().await?;
        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, &format!("{CLAIMS} {claims}")));
        let page = check(&analyzer, &format!("{rule} (select (?n :node/size ?size))"));
        assert_eq!(page.refusals().next(), None, "{rule}");
        let stack = branch.stack().perform(&reader).await?;
        holdings::provide(&stack, reader.clone())?;
        let (staged, _) = stage(stack.transaction(), &analyzer, &page, &reader).await?;
        staged.commit().publish().perform(&reader).await?;
        let sizes = async || -> Result<usize> {
            let mut rows = 0;
            for form in answer(&stack, &page, &reader).await.forms {
                rows += form.answered?.len();
            }
            Ok(rows)
        };
        open(&stack, 1, &root, &reader).await?;
        let known = held(&stack)?;
        let child = known
            .iter()
            .find_map(|(node, local)| (!local).then_some(node))
            .context("a child")?;
        simulation::reset_tally();
        assert_eq!(sizes().await?, 0, "{rule}");
        assert_eq!(simulation::get_ledger().requests(), 0, "{rule}");
        open(&stack, 2, child, &reader).await?;
        simulation::reset_tally();
        assert_eq!(sizes().await?, 1, "{rule}");
        assert_eq!(simulation::get_ledger().requests(), 0, "{rule}");
    }
    Ok(())
}

/// What a rule a peer wrote can ask for. It fetches a node nobody opened,
/// where a command invoked here fires it: a rule of the repository is trusted to
/// spend this replica's requests, as one that reads such a node by
/// `tree-node` already is. It gains nothing by it: the node is of this same
/// repository, and what is known of it is kept for the session and is written
/// nowhere. A node nobody has stops no write and no other read.
#[dialog_common::test]
async fn it_fetches_what_a_peers_rule_asks_for_and_goes_on() -> Result<()> {
    let origin = Origin::counting().await?;
    let nowhere = Entity::from_node(Blake3Hash::hash(b"nowhere").as_bytes())?;
    let unopened = elsewhere(&origin).await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author
        .submit(&format!(
            "{CLAIMS} {RULES}
             (induce {{:when #{{(_ :look/into! _)}}
                       :assert #{{(:node/fetch! {nowhere}) (:node/fetch! {unopened})}}}})
             (assert (look:1 :look/name \"one\"))"
        ))
        .await?;
    let (reader, branch) = origin.replica().await?;
    let mut notebook = Notebook::on(reader.clone(), branch.clone())?;
    notebook.reopen(&[CLAIMS])?;
    let named = "(select (?l :look/name ?name))";
    assert_eq!(notebook.submit(named).await?.0.len(), 1);
    let stack = branch.stack().perform(&reader).await?;
    holdings::provide(&stack, reader.clone())?;
    // The rule stands on the replica, and fetches nothing until it fires.
    assert_eq!(held(&stack)?, BTreeMap::new());

    let own = root(&branch)?;
    let before = branch.revision();
    open(&stack, 1, &own, &reader).await?;
    assert_eq!(
        held(&stack)?,
        BTreeMap::from([(nowhere, false), (own, true), (unopened, true)])
    );
    assert_eq!(branch.revision(), before, "nothing is committed");

    notebook
        .submit("(assert (look:2 :look/name \"two\"))")
        .await?;
    assert_eq!(notebook.submit(named).await?.0.len(), 2);
    Ok(())
}
