//! A relation that a rule derives, read by a value the read already knows,
//! costs the replica what holds that value, not every value (#1897).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use crate::Branch;
use crate::helpers::Order;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The lists upstream holds, and the messages of each.
const LISTS: usize = 24;
const MESSAGES: usize = 400;

/// The blocks more that reading one list may take beside the others.
const DEEPER: u64 = 8;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn rule(json: Json) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json)?;
    Ok(descriptor.compile()?)
}

/// Derives `derived/<name>`, of the type `kind`, from the field `stored`.
fn derive(name: &str, kind: &str, stored: Json) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "value": { "the": format!("derived/{name}"), "as": kind } } },
        "when": [{
            "assert": { "with": { "value": stored } },
            "where": { "this": var("this"), "value": var("value") }
        }]
    }))
}

/// The messages `derived/list` puts in the list that `page/list` names.
fn page() -> Result<DeductiveRule> {
    let list = |the: &str| json!({ "with": { "list": { "the": the, "as": "entity:" } } });
    let read = |the: &str, this: &str| json!({ "assert": list(the), "where": { "this": var(this), "list": var("list") } });
    rule(json!({
        "deduce": list("page/holds"),
        "when": [read("page/list", "page"), read("derived/list", "this")]
    }))
}

fn fact(the: &str, of: &str, is: Value) -> Result<Instruction> {
    let fact = Fact {
        the: the.parse()?,
        of: of.parse()?,
        is,
    };
    Ok(Instruction::Assert(fact, Cardinality::One))
}

/// An entity spread over the tree.
fn spread(name: &str, at: usize) -> String {
    format!("{name}:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
}

/// A replica that holds nothing but the head of an upstream of `lists` lists.
async fn replica(lists: usize, messages: usize, near: bool) -> Result<(Env, Branch)> {
    replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = vec![fact("page/list", "page:0", Value::Entity(list(0)?))?];
        for at in 0..lists * messages {
            let of = match near {
                true => format!("message:{:08}", (at % lists) * messages + at / lists),
                false => spread("message", at),
            };
            facts.push(fact("item/list", &of, Value::Entity(list(at % lists)?))?);
        }
        let listed = json!({ "the": "item/list", "as": "entity:" });
        upstream
            .transaction()
            .assert(&derive("list", "entity:", listed)?)
            .assert(&page()?)
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await
}

fn list(at: usize) -> Result<Entity> {
    Ok(spread("list", at).parse()?)
}

fn asking(the: &str, kind: &str, value: Term<dialog_query::types::Any>) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), value);
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "value": { "the": the, "as": kind } } }),
        )?,
        terms,
    })
}

/// The blocks and the round trips a first read of the page takes, beside
/// `lists` lists.
async fn first_read(lists: usize, messages: usize, near: bool) -> Result<(u64, usize)> {
    let (env, branch) = replica(lists, messages, near).await?;
    env.reset();
    let query = asking("page/holds", "entity:", Term::var("value"))?;
    let read = async { branch.select(query).perform(&env).try_vec().await };
    let (rows, rounds) = env.rounds(Order::Together, read).await;
    assert_eq!(rows?.len(), messages, "beside {lists}");
    Ok((env.fetched_blocks().0, rounds.len()))
}

/// The page of one list reads that list, however many others there are: what
/// it takes more is the way down a deeper tree.
#[dialog_common::test]
async fn it_reads_one_list_of_a_derived_relation() -> Result<()> {
    let alone = first_read(1, MESSAGES, false).await?;
    let beside = first_read(LISTS, MESSAGES, false).await?;
    println!("KNOWN alone {alone:?} beside {beside:?}");
    assert!(
        beside.0 <= alone.0 + DEEPER && beside.1 <= alone.1 + 1,
        "(blocks, trips) alone {alone:?}, beside {LISTS} lists {beside:?}"
    );
    Ok(())
}

/// Who `derived/<name>` gives the value, asked with the value a constant.
async fn who(branch: &Branch, env: &Env, name: &str, kind: &str, is: Value) -> Result<Vec<String>> {
    let query = asking(&format!("derived/{name}"), kind, Term::Constant(is))?;
    let rows = branch.select(query).perform(env).try_vec().await?;
    let mut found: Vec<_> = rows.iter().map(|row| row.entity().to_string()).collect();
    found.sort();
    Ok(found)
}

/// Asked for a value, a derived relation answers the entities whose value it
/// is, and none by a value the entity no longer has, or has beside another
/// that is its one value.
#[dialog_common::test]
async fn it_answers_a_known_value_by_the_value_an_entity_has() -> Result<()> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let one = json!({ "the": "item/list", "as": "text:" });
        let many = json!({ "the": "item/tag", "as": "text:", "cardinality": "many" });
        let number = json!({ "the": "item/size" });
        upstream
            .transaction()
            .assert(&derive("list", "text:", one)?)
            .assert(&derive("tag", "text:", many)?)
            .assert(&derive("size", "natural:", number)?)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let text = |text: &str| Value::String(text.into());
        for facts in [
            vec![
                fact("item/list", "message:1", text("old"))?,
                fact("item/list", "message:2", text("old"))?,
                fact("item/size", "message:1", Value::Float(4.3))?,
                fact("item/size", "message:2", Value::UnsignedInt(4))?,
            ],
            vec![fact("item/list", "message:1", text("new"))?],
        ] {
            upstream
                .transaction()
                .integrate(facts.into_iter().collect::<Changes>())
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        let tags = ["a", "b"].map(|tag| {
            let fact = Fact {
                the: "item/tag".parse().expect("a relation"),
                of: "message:1".parse().expect("an entity"),
                is: text(tag),
            };
            Instruction::Assert(fact, Cardinality::Many)
        });
        upstream
            .transaction()
            .integrate(tags.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    let text = |text: &str| Value::String(text.into());
    assert_eq!(
        who(&branch, &env, "list", "text:", text("old")).await?,
        ["message:2"]
    );
    assert_eq!(
        who(&branch, &env, "list", "text:", text("new")).await?,
        ["message:1"]
    );

    // The rule gives the message two tags, one of which is its tag.
    let tagged = [
        who(&branch, &env, "tag", "text:", text("a")).await?,
        who(&branch, &env, "tag", "text:", text("b")).await?,
    ];
    assert_eq!(tagged.concat(), ["message:1"], "{tagged:?}");

    // The rule reads `4.3` as the natural `4`, and `4` finds it as such.
    let four = || Value::UnsignedInt(4);
    let sized = who(&branch, &env, "size", "natural:", four()).await?;
    assert_eq!(sized, ["message:1", "message:2"]);
    Ok(())
}

/// A probe, not to land.
#[dialog_common::test]
async fn zz_sizes() -> Result<()> {
    for (lists, messages) in [
        (1, 400),
        (24, 20),
        (24, 400),
        (100, 20),
        (100, 400),
        (400, 20),
        (400, 100),
        (1500, 20),
    ] {
        for near in [false, true] {
            let found = first_read(lists, messages, near).await?;
            println!("KNOWN lists={lists} messages={messages} near={near}: {found:?}");
        }
    }
    Ok(())
}
