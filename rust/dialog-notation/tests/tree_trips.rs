//! What reading the tree costs a replica that holds none of it: a node opened
//! is one request, and the children it names are not asked for (#2106).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer on another
//! replica is held on both by `tree_reads.rs`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_corpus::Entity;
use dialog_remote_fs::simulation;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::{Origin, connect};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "
    (concept :look/open :the xyz.look/open :as entity)
    (concept :node/child :the xyz.node/child :as {:of entity :kind text})
    (concept :fill/v :the xyz.fill/v :as text)";

/// A replica opens the root of a branch it does not follow, whose blocks only
/// the remote has, in a rule with its premises in each order. The node is
/// asked for once, in one trip, and none of its children is.
#[tokio::test(start_paused = true)]
async fn it_asks_for_the_node_opened_and_none_of_its_children() -> Result<()> {
    let premises = [
        "(_ :look/open* ?n)",
        "(?n tree-node {:kind ?kind})",
        "(?n tree-span {:span ?s :node ?child})",
    ];
    for order in orders(&premises) {
        let origin = Origin::counting().await?;
        let writer = &origin.writer;
        let mut author = Notebook::on(writer.clone(), origin.branch.clone())?;
        let rule = format!(
            "(rule (deduce (?s :node/child* {{:of ?child :kind ?kind}})) {})",
            order.join(" ")
        );
        author.submit(&format!("{CLAIMS} {rule}")).await?;

        let other = origin.repository.branch("other");
        let other = other.open().perform(writer).await?;
        let remote = connect(&origin.address, origin.repository.did(), writer).await?;
        let served = remote.branch("other").open().perform(writer).await?;
        other.set_upstream(served).perform(writer).await?;
        let mut filled = Notebook::on(writer.clone(), other.clone())?;
        filled.submit(CLAIMS).await?;
        let pad = "p".repeat(160);
        let facts: Vec<String> = (0..600)
            .map(|at| format!("(assert (fill:{at} :fill/v \"{at}-{pad}\"))"))
            .collect();
        filled.submit(&facts.join("\n")).await?;
        other.push().perform(writer).await?.context("push")?;
        let root = other.revision().context("a revision")?;
        let root = Entity::from_node(root.tree.hash())?;

        let (reader, branch) = origin.replica().await?;
        let mut notebook = Notebook::on(reader, branch)?;
        notebook.reopen(&[CLAIMS])?;
        let select = "(select (?s :node/child* {:of ?c :kind ?k}))";
        // What the replica reads of its own branch it reads before.
        assert!(notebook.submit(select).await?.0.is_empty());
        notebook
            .submit(&format!("(assert (look:1 :look/open* {root}))"))
            .await?;

        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        let children = notebook.submit(select).await;
        let trips = started.elapsed().as_millis();
        let asked = simulation::get_ledger();
        simulation::lockstep(false);
        let children = children?.0;
        assert!(children.len() > 1, "{children:?}");
        assert!(
            children.iter().all(|row| row.contains("\"index\"")),
            "{children:?}"
        );
        // In lockstep a round of requests is one millisecond.
        assert_eq!(
            (trips, asked.requests(), asked.unique_blocks()),
            (1, 1, 1),
            "{rule}"
        );
        // Asked again, what was fetched is held.
        simulation::reset_tally();
        assert_eq!(notebook.submit(select).await?.0, children);
        assert_eq!(simulation::get_ledger().requests(), 0, "{rule}");
    }
    Ok(())
}
