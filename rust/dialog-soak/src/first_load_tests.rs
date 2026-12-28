//! The first load of a page takes no more round trips than it did in 0.5,
//! though a page of 0.6 also checks a document, which looks up the rules
//! about syntax the branch stores.
//!
//! 0.5 has no document check, so what is held here is a check and a query in
//! 0.6 against the query alone in 0.5. The counts of 0.5 were measured on
//! `release/0.5` at `14b1dd06c` over the same space, seed and network, by
//! this program without the check.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Error, Result, ensure};
use dialog_common::helpers::entropy;
use dialog_corpus::tree::META_NAME;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_notation::syntax_rules::{check, stored};
use dialog_notation::{Analyzer, Syntax, read};
use dialog_peer::{Peer, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    ConceptConclusion, ConceptQuery, DeductiveRule, Output as _, Parameters, Query, Term,
};
use dialog_remote_fs::simulation::{self, NetworkShape};
use dialog_repository::{Branch, Download};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::json;

use crate::join::{Card, open_card_descriptor};
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// The facts of this many cards are in the space.
const CARDS: usize = 1000;

/// The network of the measurements: the `broadband` one of the scenarios.
const NETWORK: &str = "latency=30ms,auth=50ms,bandwidth=100mbps";

/// A form that one stored rule expands.
const ONE: &str = "(app2/w7 {:title \"a\" :rank \"b\"})";

/// A form whose expansion three more stored rules expand in turn.
const CHAIN: &str = "(chain0/w \"a\")";

/// What a page asks once its document is checked.
#[derive(Clone, Copy, Debug)]
enum Page {
    /// Every card, by the concept its facts are of.
    Cards,
    /// Every open card, which a rule concludes.
    Open,
}

/// Loads of one space: the ordinary rules it stores and the rules about
/// syntax, whether each of the last has a name, `@name`, stored beside it, and
/// each load's document, page, trips in 0.5 and trips allowed.
type Loads = (usize, usize, bool, [(&'static str, Page, u64, u64); 4]);

/// The first space is about the size of a real one. The second is ten times
/// it, and there the chain read before a derived concept is known to take one
/// trip more than 0.5. A copy of each rule about syntax in the index would
/// save it (`design/macros/stored-syntax-rules.md`).
///
/// The names of rules about syntax add no trip: nothing a load does reads one.
const LOADS: [Loads; 3] = [
    (
        135,
        30,
        false,
        [
            (ONE, Page::Cards, 10, 10),
            (ONE, Page::Open, 11, 11),
            (CHAIN, Page::Cards, 10, 10),
            (CHAIN, Page::Open, 11, 11),
        ],
    ),
    (
        135,
        30,
        true,
        [
            (ONE, Page::Cards, 10, 10),
            (ONE, Page::Open, 11, 11),
            (CHAIN, Page::Cards, 10, 10),
            (CHAIN, Page::Open, 11, 11),
        ],
    ),
    (
        1500,
        300,
        false,
        [
            (ONE, Page::Cards, 10, 10),
            (ONE, Page::Open, 11, 11),
            (CHAIN, Page::Cards, 10, 10),
            (CHAIN, Page::Open, 11, 12),
        ],
    ),
];

/// An ordinary rule no page here asks for.
fn other(at: usize) -> Result<DeductiveRule> {
    let field =
        |of: &str, name: &str| json!({ "the": format!("{of}.t{at}/{name}"), "as": "text:" });
    let variable = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "title": field("app", "title"), "rank": field("app", "rank") } },
        "when": [{
            "assert": { "with": {
                "title": field("raw", "title"),
                "rank": field("raw", "rank"),
                "status": field("raw", "status")
            } },
            "where": {
                "this": variable("this"),
                "title": variable("title"),
                "rank": variable("rank"),
                "status": "open"
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The rules about syntax of a space: `count` that each expand a form of
/// their own, and the four of [`CHAIN`].
fn about_syntax(count: usize) -> Vec<String> {
    let chain = (0..4).map(|at| {
        let expansion = match at {
            3 => "(concept :open/y :the demo.open/y :as text)".to_string(),
            _ => format!("(chain{}/w ?t)", at + 1),
        };
        format!(
            "(deduce {{:when #{{(?f :syntax-form `(chain{at}/w ?t))}} \
             :assert #{{(?f :syntax-expansion* `{expansion})}}}})"
        )
    });
    let each = (0..count).map(|at| {
        format!(
            "(deduce {{:when #{{(?f :syntax-form `(app{}/w{at} {{:title ?t :rank ?r}}))}} \
             :assert #{{(?f :syntax-expansion* `(concept :open/title{at} :the demo.open/t{at} :as text))}}}})",
            at % 5
        )
    });
    chain.chain(each).collect()
}

/// Check `document`, and then ask what `page` asks.
async fn load(
    document: &str,
    page: Page,
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
) -> Result<()> {
    let checked = check(&Analyzer::new()?, branch, document, operator).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    ensure!(refusals.is_empty(), "{document} expands: {refusals:?}");
    match page {
        Page::Cards => {
            let query = Query::<Card> {
                this: Term::var("this"),
                title: Term::var("title"),
                status: Term::var("status"),
                rank: Term::var("rank"),
                reporter: Term::var("reporter"),
                created: Term::var("created"),
            };
            let cards: Vec<Card> = (branch.query().select(query))
                .perform(operator)
                .try_vec()
                .await?;
            ensure!(cards.len() == CARDS, "every card, saw {}", cards.len());
        }
        Page::Open => {
            let mut terms = Parameters::new();
            for name in ["this", "title", "rank"] {
                terms.insert(name.into(), Term::var(name));
            }
            let query = ConceptQuery {
                predicate: open_card_descriptor()?,
                terms,
            };
            let open: Vec<ConceptConclusion> = (branch.query().select(query))
                .perform(operator)
                .try_vec()
                .await?;
            ensure!(!open.is_empty(), "the rule concludes open cards");
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn it_loads_a_page_first_in_the_trips_of_0_5() -> Result<()> {
    let _counting = crate::COUNTING.lock().await;
    let mut beyond = Vec::new();
    for (rules, macros, named, loads) in LOADS {
        let network = NetworkShape::parse(NETWORK).map_err(Error::msg)?;
        let scenario = Scenario {
            kind: Kind::Join,
            entities: CARDS,
            commits: 8,
            members: 5,
            network: Some(network),
            network_label: "first-load".into(),
            vault_dir: std::env::temp_dir().join("dialog-soak-first-load"),
            seed: DEFAULT_SEED,
        };
        let _entropy = entropy::seed(scenario.seed);
        let site = Site::seed(&scenario).await?;
        let mut transaction = site.branch.transaction();
        for at in 0..rules {
            transaction = transaction.assert(other(at)?);
        }
        (transaction.commit().publish())
            .perform(&site.operator)
            .await?;
        let mut transaction = site.branch.transaction();
        for (at, text) in about_syntax(macros).iter().enumerate() {
            let tree = Syntax::try_from(&read(text)?[0])?;
            let rule = stored(&tree, &[])?;
            if named {
                let mut name = Changes::new();
                name.record(
                    META_NAME.parse()?,
                    rule.entity().clone(),
                    Value::Entity(format!("app/rule-{at}:").parse()?),
                    Cardinality::Many,
                );
                transaction = transaction.assert(name);
            }
            transaction = transaction.assert(rule);
        }
        (transaction.commit().publish())
            .perform(&site.operator)
            .await?;
        (site.branch.push().perform(&site.operator))
            .await?
            .context("the rules are pushed")?;

        simulation::configure(Some(network));
        simulation::reset_tally();
        let mut phases = Vec::new();
        for (at, (document, page, _, _)) in loads.iter().enumerate() {
            let (client, operator) = site.mount(&format!("first-load-{at}")).await?;
            (client.pull(Download::MinimalRanges).perform(&operator)).await?;
            measured("load", &mut phases, async {
                load(document, *page, &client, &operator).await
            })
            .await?;
        }
        simulation::configure(None);
        let _ = std::fs::remove_dir_all(&site.run_dir);

        ensure!(phases.len() == loads.len(), "each load reports");
        for (phase, (document, page, before, allowed)) in phases.iter().zip(loads) {
            let trips = phase.round_trips.context("the phase counts its chain")?;
            let said = format!(
                "{document} and then {page:?}, beside {rules} rules and {macros} about syntax, named {named}: \
                 {trips} trips, {before} in 0.5, {allowed} allowed"
            );
            println!("{said}");
            if trips > allowed {
                beyond.push(said);
            }
        }
    }
    assert!(beyond.is_empty(), "{}", beyond.join("\n"));
    Ok(())
}
