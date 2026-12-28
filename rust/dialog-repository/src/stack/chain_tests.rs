//! A chain of effects ends whatever the rules say that go on with it, and
//! what a chain asks honestly it is answered.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, ensure};
use dialog_corpus::{Changes, Entity, Relation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Cardinality;
use dialog_query::{AttributeDescriptor, AttributeStatement, ConceptDescriptor, InductiveRule};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::holdings::{FETCH, FETCHED, FETCHED_LOCAL, PROBE, PROBED, PROBED_LOCAL, provide};
use crate::{
    Branch, EffectReport, Failure, InvocationReport, MAX_COMMANDS, MAX_STEPS, Provider, Stack,
    channel_layer,
};

type Env = Peer<VolatileSpace, Session>;

/// The premise `(?of the ?is)`, whose value is of `kind`.
fn when(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "as": kind } } },
        "where": { "this": { "?": { "name": of } }, "is": { "?": { "name": is } } }
    })
}

/// The rule that writes `(?this the ?is)` where `premises` hold, into `layer`
/// or the primary.
fn writes(the: &str, kind: &str, layer: Option<&str>, premises: &[Json]) -> Result<InductiveRule> {
    let mut is = json!({ "the": the, "as": kind });
    if let Some(layer) = layer {
        is["in"] = json!(layer);
    }
    let rule = json!({ "assert!": { "with": { "is": is } }, "when": premises });
    Ok(serde_json::from_value(rule)?)
}

/// The rule that invokes `(?this the ?is)`, `?is` an entity.
fn invokes(the: &str, premises: &[Json]) -> Result<InductiveRule> {
    writes(the, "Entity", Some("channel:"), premises)
}

/// The rule that asks `the` of what `xyz.look/into` names.
fn look(the: &str) -> Result<InductiveRule> {
    invokes(the, &[when("xyz.look/into", "Entity", "this", "is")])
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse::<Relation>()?.into(),
        of: of.parse()?,
        is,
        cardinality: None,
    })
}

/// A node no replica holds.
fn nowhere(name: u8) -> Result<Entity> {
    Ok(Entity::from_node(&[name; 32])?)
}

/// A replica that holds `rules`, whose stack answers the node commands.
struct Held {
    env: Env,
    branch: Branch,
    stack: Stack,
}

impl Held {
    async fn new(rules: Vec<InductiveRule>) -> Result<Self> {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut stored =
            branch
                .transaction()
                .assert(fact("xyz.is/here", "doc:1", Value::Boolean(true))?);
        for rule in rules {
            stored = stored.assert(rule);
        }
        stored.commit().publish().perform(&env).await?;
        branch.refresh(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        provide(&stack, env.clone())?;
        Ok(Held { env, branch, stack })
    }

    async fn invoke(&self, commands: &[(&str, &str, &Entity)]) -> Result<InvocationReport> {
        let mut sent = self.stack.invoke(Changes::new());
        for (the, of, is) in commands {
            sent = sent.invoke(fact(the, of, Value::Entity((*is).clone()))?);
        }
        Ok(sent.perform(&self.env).await?)
    }

    /// The reports of the chain `commands` begin, each step of it performed
    /// until none remains, as [`Provider`] shows.
    async fn chain(&self, commands: &[(&str, &str, &Entity)]) -> Result<Vec<EffectReport>> {
        let first = self.invoke(commands).await?.effect();
        let mut steps = vec![first.perform(&self.env).await?];
        while let Some(last) = steps.last().filter(|last| last.remaining()) {
            ensure!(
                steps.len() <= 2 * MAX_STEPS as usize,
                "the chain does not end"
            );
            let next = last.effect().perform(&self.env).await?;
            steps.push(next);
        }
        Ok(steps)
    }

    /// The root of the branch, which the replica holds.
    fn root(&self) -> Result<Entity> {
        let revision = self.branch.revision().expect("a revision");
        Ok(Entity::from_node(revision.tree.hash())?)
    }
}

/// Every row under `the` the steps landed, in order, with its command.
fn landed(steps: &[EffectReport], the: &str) -> Vec<(String, Value)> {
    let rows = steps.iter().flat_map(|step| step.invocation().commands());
    rows.filter(|row| row.the.as_str() == the)
        .map(|row| (row.of.to_string(), row.is.clone()))
        .collect()
}

/// The reasons the steps reported as failed, in order.
fn failed(steps: &[EffectReport]) -> Vec<&str> {
    let failed = steps.iter().flat_map(|step| step.failed());
    failed.map(|(_, reason)| reason.as_str()).collect()
}

/// A rule that answers a node's fetch with its fetch, or its probe with its
/// probe, has the node asked for once: the second is reported and lands
/// nothing, so the chain ends there.
#[dialog_common::test]
async fn it_asks_for_a_node_once_in_a_chain() -> Result<()> {
    for (ask, answer) in [(FETCH, FETCHED), (PROBE, PROBED)] {
        let again = invokes(ask, &[when(answer, "Entity", "this", "is")])?;
        let held = Held::new(vec![look(ask)?, again]).await?;
        let node = nowhere(7)?;
        let before = held.branch.revision();
        let steps = held.chain(&[("xyz.look/into", "cmd:1", &node)]).await?;
        assert_eq!(steps.len(), 2, "{ask}");
        assert_eq!(landed(&steps, answer).len(), 1, "{ask}: answered once");
        let reasons = failed(&steps);
        assert!(
            matches!(reasons.as_slice(), [reason]
                if reason.contains("not performed again") && reason.contains(node.as_str())),
            "{ask}: {reasons:?}"
        );
        assert_eq!(held.branch.revision(), before, "{ask}: nothing committed");
    }
    Ok(())
}

/// A fetch and a probe that answer each other end, over one node and over two
/// that take turns.
#[dialog_common::test]
async fn it_ends_a_fetch_and_a_probe_that_answer_each_other() -> Result<()> {
    let held = Held::new(vec![
        look(FETCH)?,
        invokes(PROBE, &[when(FETCHED, "Entity", "this", "is")])?,
        invokes(FETCH, &[when(PROBED, "Entity", "this", "is")])?,
    ])
    .await?;
    let steps = held
        .chain(&[("xyz.look/into", "cmd:1", &nowhere(7)?)])
        .await?;
    assert_eq!(landed(&steps, FETCHED).len(), 1);
    assert_eq!(landed(&steps, PROBED).len(), 1);
    assert_eq!(steps.len(), 3);

    let other = |answer: &str| {
        [
            when(answer, "Entity", "this", "from"),
            when("xyz.leads/to", "Entity", "from", "is"),
        ]
    };
    let held = Held::new(vec![
        look(FETCH)?,
        invokes(PROBE, &other(FETCHED))?,
        invokes(FETCH, &other(PROBED))?,
    ])
    .await?;
    let (one, two) = (nowhere(1)?, nowhere(2)?);
    for (from, to) in [(&one, &two), (&two, &one)] {
        let leads = fact("xyz.leads/to", from.as_str(), Value::Entity(to.clone()))?;
        held.stack.assert(leads).perform(&held.env).await?;
    }
    let steps = held.chain(&[("xyz.look/into", "cmd:1", &one)]).await?;
    assert_eq!(landed(&steps, FETCHED).len(), 1, "one is fetched");
    assert_eq!(landed(&steps, PROBED).len(), 1, "and two is probed");
    assert_eq!(steps.len(), 3);
    Ok(())
}

/// A probe, a fetch and a probe of one node are three questions: each is
/// performed, and only a fourth is not.
#[dialog_common::test]
async fn it_probes_a_node_again_once_it_was_fetched() -> Result<()> {
    let held = Held::new(vec![
        look(PROBE)?,
        invokes(FETCH, &[when(PROBED, "Entity", "this", "is")])?,
        invokes(PROBE, &[when(FETCHED, "Entity", "this", "is")])?,
    ])
    .await?;
    let steps = held
        .chain(&[("xyz.look/into", "cmd:1", &nowhere(7)?)])
        .await?;
    assert_eq!(landed(&steps, PROBED_LOCAL).len(), 2);
    assert_eq!(landed(&steps, FETCHED_LOCAL).len(), 1);
    let reasons = failed(&steps);
    assert!(
        matches!(reasons.as_slice(), [reason] if reason.contains("has fetched")),
        "the second fetch: {reasons:?}"
    );
    Ok(())
}

/// Two commands that ask for one node in one step are both answered. One that
/// asks in a later step gets the reason it is not as a row, which a rule keeps
/// as it keeps any failure.
#[dialog_common::test]
async fn it_answers_each_that_asks_in_one_step_and_tells_a_later_one() -> Result<()> {
    let node = nowhere(7)?;
    let why = [when("dialog.command/failed", "Text", "this", "is")];
    let held = Held::new(vec![
        invokes(FETCH, &[when(FETCHED, "Entity", "this", "is")])?,
        writes("xyz.was/told", "Text", None, &why)?,
    ])
    .await?;
    let before = held.branch.revision();
    let steps = held
        .chain(&[(FETCH, "cmd:1", &node), (FETCH, "cmd:2", &node)])
        .await?;
    let asked = landed(&steps[..1], FETCHED);
    let mut asked: Vec<String> = asked.into_iter().map(|row| row.0).collect();
    asked.sort();
    assert_eq!(asked, ["cmd:1", "cmd:2"]);
    assert!(steps[0].failed().is_empty(), "{:?}", steps[0].failed());

    let told = &steps[1];
    assert_eq!(told.failed().len(), 2, "{:?}", told.failed());
    assert_ne!(
        Some(told.invocation().revision().clone()),
        before,
        "the rule wrote what they were told"
    );
    Ok(())
}

/// A rule that asks again for what no provider can answer, each time it is
/// told so, is told so twice: when it fails, and that it is not tried again.
#[dialog_common::test]
async fn it_ends_a_command_that_fails_and_is_invoked_for_it() -> Result<()> {
    let held = Held::new(vec![invokes(
        FETCH,
        &[
            when("dialog.command/failed", "Text", "this", "why"),
            when("xyz.wants/node", "Entity", "any", "is"),
        ],
    )?])
    .await?;
    let other: Entity = "user:x".parse()?;
    let wants = fact("xyz.wants/node", "doc:1", Value::Entity(other.clone()))?;
    held.stack.assert(wants).perform(&held.env).await?;
    let steps = held.chain(&[(FETCH, "cmd:1", &other)]).await?;
    let reasons = failed(&steps);
    assert!(
        matches!(reasons.as_slice(), [first, second, third]
            if first.contains("is not a node")
                && second.contains("not performed again")
                && third == second),
        "{reasons:?}"
    );
    Ok(())
}

/// A command nobody claims, invoked again for each `unhandled`, ends at
/// [`MAX_STEPS`], and so does a rule that commits at each step and asks for
/// the root that makes. What is left is reported, and writes nothing.
#[dialog_common::test]
async fn it_ends_a_chain_no_memory_of_nodes_does() -> Result<()> {
    let hears = when("dialog.command/unhandled", "Boolean", "this", "is");
    let nobody = writes("xyz.nobody/hears", "Boolean", Some("channel:"), &[hears])?;
    let held = Held::new(vec![nobody]).await?;
    let node = nowhere(7)?;
    let steps = held.chain(&[("xyz.look/into", "cmd:1", &node)]).await?;
    assert_eq!(steps.len(), MAX_STEPS as usize + 1);
    assert!(
        matches!(failed(&steps).as_slice(), [reason]
            if reason.contains("1024 steps") && reason.contains("xyz.nobody/hears")),
        "{:?}",
        failed(&steps)
    );

    let held = Held::new(vec![
        look(PROBE)?,
        writes(
            "xyz.seen/by",
            "Entity",
            None,
            &[when(PROBED, "Entity", "is", "this")],
        )?,
        invokes(
            PROBE,
            &[
                when(PROBED, "Entity", "this", "old"),
                when("dialog.branch/tree", "Entity", "branch", "is"),
            ],
        )?,
    ])
    .await?;
    let steps = held.chain(&[("xyz.look/into", "cmd:1", &node)]).await?;
    assert_eq!(steps.len(), MAX_STEPS as usize + 1);
    let [.., before, last] = steps.as_slice() else {
        panic!("a chain of {}", steps.len());
    };
    assert_eq!(
        before.invocation().revision(),
        last.invocation().revision(),
        "the step that is not run commits nothing"
    );
    assert!(!last.failed().is_empty());
    Ok(())
}

/// A chain that asks for another node at each step goes on for as many as
/// there are, past the rounds one dispatch may take.
#[dialog_common::test]
async fn it_follows_a_chain_of_nodes_to_its_end() -> Result<()> {
    let held = Held::new(vec![
        look(FETCH)?,
        invokes(
            FETCH,
            &[
                when(FETCHED, "Entity", "this", "from"),
                when("xyz.leads/to", "Entity", "from", "is"),
            ],
        )?,
    ])
    .await?;
    let nodes: Vec<Entity> = (1..=40).map(nowhere).collect::<Result<_>>()?;
    let mut leads = held.stack.assert(Changes::new());
    for pair in nodes.windows(2) {
        let to = Value::Entity(pair[1].clone());
        leads = leads.assert(fact("xyz.leads/to", pair[0].as_str(), to)?);
    }
    leads.perform(&held.env).await?;
    let steps = held.chain(&[("xyz.look/into", "cmd:1", &nodes[0])]).await?;
    let fetched: Vec<Value> = landed(&steps, FETCHED)
        .into_iter()
        .map(|row| row.1)
        .collect();
    let all: Vec<Value> = nodes.into_iter().map(Value::Entity).collect();
    assert_eq!(fetched, all);
    assert!(failed(&steps).is_empty());
    Ok(())
}

/// A walk that asks for all the children of a node together takes a step for
/// each level: it reaches every node of a tree that holds more of them than a
/// chain may take steps, and counts none of them.
#[dialog_common::test]
async fn it_walks_a_tree_of_more_nodes_than_a_chain_has_steps() -> Result<()> {
    // Of each node, the place its parent and itself are told at.
    let held = Held::new(vec![
        look(FETCH)?,
        invokes(
            FETCH,
            &[
                when(FETCHED, "Entity", "asker", "from"),
                when("xyz.place/under", "Entity", "this", "from"),
                when("xyz.place/node", "Entity", "this", "is"),
            ],
        )?,
    ])
    .await?;
    let node = |at: u32| -> Result<Entity> {
        let mut hash = [1u8; 32];
        hash[..4].copy_from_slice(&at.to_be_bytes());
        Ok(Entity::from_node(&hash)?)
    };
    // Four children a node, five levels under the root.
    let nodes: u32 = (0..=5).map(|level| 4u32.pow(level)).sum();
    assert!(nodes > MAX_STEPS);
    let mut tree = held.stack.assert(Changes::new());
    for at in 1..nodes {
        let place = format!("place:{at}");
        let (parent, itself) = (node((at - 1) / 4)?, node(at)?);
        tree = tree
            .assert(fact("xyz.place/under", &place, Value::Entity(parent))?)
            .assert(fact("xyz.place/node", &place, Value::Entity(itself))?);
    }
    tree.perform(&held.env).await?;
    let steps = held.chain(&[("xyz.look/into", "cmd:1", &node(0)?)]).await?;
    let mut fetched: Vec<String> = (landed(&steps, FETCHED).into_iter())
        .map(|(_, node)| format!("{node:?}"))
        .collect();
    fetched.sort();
    fetched.dedup();
    assert_eq!(fetched.len(), nodes as usize, "in {} steps", steps.len());
    assert!(steps.len() <= 7, "{} steps", steps.len());
    assert!(failed(&steps).is_empty());
    Ok(())
}

/// The rule that answers `premises` with `(?each the ?is)`, `?each` an entity
/// of its own for each `?this`, told apart by `name`.
fn sends(the: &str, name: &str, premises: &[Json]) -> Result<InductiveRule> {
    let mut premises = premises.to_vec();
    let var = |name: &str| json!({ "?": { "name": name } });
    premises.push(json!({
        "assert": "entity/derive",
        "where": { "of": name, "with": var("asker"), "is": var("this") }
    }));
    invokes(the, &premises)
}

/// Rules that answer one command with two make twice as many at each step. The
/// chain ends once they invoked [`MAX_COMMANDS`]: of commands nobody claims,
/// and of commands that ask, two at a time, for one node after another.
#[dialog_common::test]
async fn it_ends_a_chain_that_doubles_at_each_step() -> Result<()> {
    let nobody = [
        when("dialog.command/unhandled", "Boolean", "asker", "told"),
        when("xyz.wants/node", "Entity", "any", "is"),
    ];
    let next = [
        when(FETCHED, "Entity", "asker", "from"),
        when("xyz.leads/to", "Entity", "from", "is"),
    ];
    let cases = [
        ("xyz.nobody/hears", "xyz.nobody/hears", &nobody),
        (FETCH, FETCH, &next),
    ];
    for (begins, the, premises) in cases {
        let held = Held::new(vec![
            sends(the, "one", premises)?,
            sends(the, "two", premises)?,
        ])
        .await?;
        let nodes: Vec<Entity> = (1..=40).map(nowhere).collect::<Result<_>>()?;
        let wanted = Value::Entity(nodes[0].clone());
        let mut facts = (held.stack).assert(fact("xyz.wants/node", "doc:1", wanted)?);
        for pair in nodes.windows(2) {
            let to = Value::Entity(pair[1].clone());
            facts = facts.assert(fact("xyz.leads/to", pair[0].as_str(), to)?);
        }
        facts.perform(&held.env).await?;
        let steps = held.chain(&[(begins, "cmd:1", &nodes[0])]).await?;
        // 2, 4, 8, … are 4,094 after 11 steps past the first, and 4,096 more
        // are not run.
        assert_eq!(steps.len(), 13, "{the}");
        let left: Vec<&String> = (steps[12].failed().iter())
            .map(|(_, reason)| reason)
            .filter(|reason| reason.contains(the))
            .collect();
        assert_eq!(left.len(), 4096, "{the}");
        assert!(
            left[0].contains(&format!("{MAX_COMMANDS} commands")),
            "{the}: {}",
            left[0]
        );
    }
    Ok(())
}

/// What one chain asked for is asked for again by the next, by the same
/// command and by another. A chain is the same one through the report of its
/// invocation as through the effect's.
#[dialog_common::test]
async fn it_remembers_nothing_from_chain_to_chain() -> Result<()> {
    let again = invokes(FETCH, &[when(FETCHED, "Entity", "this", "is")])?;
    let held = Held::new(vec![again]).await?;
    let node = nowhere(7)?;
    for command in ["cmd:1", "cmd:1", "cmd:2"] {
        let steps = held.chain(&[(FETCH, command, &node)]).await?;
        assert_eq!(landed(&steps, FETCHED).len(), 1, "{command}");
    }

    let report = held.invoke(&[(FETCH, "cmd:3", &node)]).await?;
    let first = report.effect().perform(&held.env).await?;
    let second = first.invocation().effect().perform(&held.env).await?;
    assert!(!second.remaining());
    assert_eq!(second.failed().len(), 1);

    let root = held.root()?;
    let steps = held.chain(&[(FETCH, "cmd:4", &root)]).await?;
    assert_eq!(
        landed(&steps, FETCHED_LOCAL),
        [("cmd:4".to_string(), Value::Boolean(true))]
    );
    Ok(())
}

/// A provider of the host's is run as often as rules invoke it, past
/// [`MAX_STEPS`]: where that ends is the host's.
#[dialog_common::test]
async fn it_leaves_the_hosts_own_providers_to_the_host() -> Result<()> {
    let again = invokes(
        "xyz.ping/to",
        &[when("xyz.ponged/to", "Entity", "this", "is")],
    )?;
    let held = Held::new(vec![again]).await?;
    let ping = ConceptDescriptor::try_from([(
        "to",
        AttributeDescriptor::new(
            dialog_query::the!("xyz.ping/to"),
            "",
            Cardinality::One,
            None,
        ),
    )])?;
    held.stack
        .provide(Provider::new(&ping, |command| async move {
            let to = command
                .rows()
                .iter()
                .find(|row| row.the.as_str() == "xyz.ping/to")
                .ok_or_else(|| Failure::new("no ping"))?;
            let mut answer = Changes::new();
            fact("xyz.ponged/to", command.entity().as_str(), to.is.clone())
                .map_err(|error| Failure::new(error.to_string()))?
                .at(channel_layer())
                .assert(&mut answer);
            Ok(answer)
        }))?;
    let report = held
        .invoke(&[("xyz.ping/to", "cmd:1", &nowhere(7)?)])
        .await?;
    let mut effect = report.effect().perform(&held.env).await?;
    for step in 0..MAX_STEPS + 8 {
        assert!(effect.remaining(), "{step}");
        assert!(effect.failed().is_empty(), "{step}: {:?}", effect.failed());
        effect = effect.effect().perform(&held.env).await?;
    }
    Ok(())
}
