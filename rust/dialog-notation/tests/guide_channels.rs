//! The examples of the guide's chapter on channels
//! (`guide/src/channels.md`), each written here as it is there: a command
//! in its full spelling, how long it lasts, what may not send one, and an
//! effect outside Dialog, which a host in Rust reads from a named channel
//! and answers with a command. Last the two commands Dialog answers, about
//! the nodes of its own tree.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Entity, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::the;
use dialog_repository::{Stack, holdings};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The list and its commands.
const LIST: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})

(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source (option ?ticked) :fallback false} coalesce ?done))

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
"#;

const PRICES: &str = r#"
(concept :shop/quote :the demo.shop/quote :as {:item entity :name text})
(concept :grocery/priced :the demo.grocery/priced :as {:item entity :cents natural})
(concept :grocery/price :the demo.grocery/price :as natural)

; Adding an item also asks what it costs.
(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (:shop/quote {:item ?item :name ?name} :in channel:prices)))

; A price that comes back is kept with the item.
(rule (_ :grocery/priced! {:item ?item :cents ?cents})
  (?item :grocery/name _)
  (assert (?item :grocery/price ?cents)))
"#;

const BUTTER: &str = "id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq";

async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

/// The refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))
}

/// The whole of a command, and one turn: the `!` and the full spelling are
/// one fact, an effect receives either, and after the turn no read of the
/// channel or of every layer finds it.
#[dialog_common::test]
async fn it_holds_a_command_in_the_channel_for_one_turn() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, LIST).await?;
    let done = "(select (item:3 :grocery/done ?done))";
    run(&mut notebook, "(:grocery/toggle! {:item item:3})").await?;
    assert_eq!(
        run(&mut notebook, done).await?,
        ["(item:3 :grocery/done true)"]
    );
    run(
        &mut notebook,
        "(assert (:grocery/toggle {:item item:3} :in :channel))",
    )
    .await?;
    assert_eq!(
        run(&mut notebook, done).await?,
        ["(item:3 :grocery/done false)"]
    );
    // The two spellings in one turn are one fact, received once.
    run(
        &mut notebook,
        "(:grocery/toggle! {:item item:3})
         (assert (:grocery/toggle {:item item:3} :in :channel))",
    )
    .await?;
    assert_eq!(
        run(&mut notebook, done).await?,
        ["(item:3 :grocery/done true)"]
    );
    for gone in [
        "(select (?tap :grocery/toggle ?what :in :channel))",
        "(select (?tap :grocery/toggle ?what :in _))",
        "(select (?tap :grocery/toggle ?what))",
    ] {
        assert_eq!(
            run(&mut notebook, gone).await?,
            Vec::<String>::new(),
            "{gone}"
        );
    }
    // A stored relation asked for in the channel is not there either.
    for stored in [
        "(select (?item :grocery/name ?name :in :channel))",
        "(select (?item :grocery/name! ?name))",
        "(select (?item :grocery/item ?what :in :channel))",
    ] {
        assert_eq!(
            run(&mut notebook, stored).await?,
            Vec::<String>::new(),
            "{stored}"
        );
    }
    Ok(())
}

/// What may not be said of a channel: a `!` beside an `:in`, and a rule
/// that concludes a command. Neither writes anything.
#[dialog_common::test]
async fn it_refuses_a_layer_named_twice_and_a_rule_that_sends() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, LIST).await?;
    let twice = "(assert (:grocery/toggle! {:item item:3} :in :session))";
    let refused = refusal(&mut notebook, twice).await?;
    assert!(matches!(refused, Error::Sent(..)), "{refused:?}");
    assert!(
        refused.to_string().contains("names its layer twice"),
        "{refused}"
    );

    let rule = "(rule (deduce (_ :grocery/toggle! {:item ?item}))
                  (?item :grocery/done true))";
    let refused = refusal(&mut notebook, rule).await?;
    assert!(matches!(refused, Error::Concluded(..)), "{refused:?}");
    assert!(
        refused.to_string().contains(
            "concludes a channel fact: a deduction holds while its premises hold, \
             and a channel fact lasts one invocation"
        ),
        "{refused}"
    );
    assert_eq!(
        run(&mut notebook, "(select (item:3 :grocery/done ?done))").await?,
        ["(item:3 :grocery/done false)"]
    );
    Ok(())
}

/// A host as the chapter's Rust has it: a stack, the reader of what lands
/// on `channel:prices`, and the documents it applies.
struct Host {
    notebook: Notebook,
    stack: Stack,
    analyzer: Analyzer,
}

impl Host {
    async fn open() -> Result<Self> {
        let notebook = Notebook::open().await?;
        let stack = notebook.branch.stack().perform(&notebook.operator).await?;
        Ok(Host {
            notebook,
            stack,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        })
    }

    /// Apply `text` through the stack, and answer its selects.
    async fn apply(&mut self, text: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = dialog_notation::stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.notebook.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.notebook.operator)
            .await?;
        self.analyzer.applied(&checked);
        let mut rows = Vec::new();
        let answered =
            dialog_notation::answer(&self.stack, &checked, &self.notebook.operator).await;
        for form in answered.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

/// The item and the name a quote asks the price of.
fn quote(asked: &Value) -> Option<(Entity, String)> {
    let Value::Composite(members) = asked else {
        return None;
    };
    let member = |name: &str| members.get(&Value::String(name.into()));
    match (member("item").as_slice(), member("name").as_slice()) {
        ([Value::Entity(item)], [Value::String(name)]) => Some((item.clone(), name.clone())),
        _ => None,
    }
}

/// A channel with an outside end: adding an item lands one quote on
/// `channel:prices`, read once by the host and found by no select; the
/// command the host answers with stores the price with the item; a price
/// for what is no item stores nothing.
#[dialog_common::test]
async fn it_asks_a_host_for_a_price_and_keeps_the_answer() -> Result<()> {
    let mut host = Host::open().await?;
    let prices: Entity = "channel:prices".parse()?;
    let mut asked = host
        .stack
        .arrivals_rows(&prices)
        .context("channel:prices is a channel")?;
    host.apply(LIST).await?;
    host.apply(PRICES).await?;
    assert!(asked.rows().is_empty());

    host.apply(r#"(:grocery/add! {:name "Butter" :shop shop:market})"#)
        .await?;
    // Both effects of the one command ran: the item is on the list, and
    // its price was asked for.
    assert_eq!(
        host.apply(r#"(select (?item :grocery/item {:name "Butter"}))"#)
            .await?
            .len(),
        1
    );
    let arrived = asked.rows();
    let [fact] = arrived.as_slice() else {
        anyhow::bail!("one quote: {arrived:?}");
    };
    assert_eq!(fact.the.to_string(), "demo.shop/quote");
    let (item, name) = quote(&fact.is).context("a quote")?;
    assert_eq!(
        (item.to_string().as_str(), name.as_str()),
        (BUTTER, "Butter")
    );
    assert!(asked.rows().is_empty(), "a quote is read once");
    assert_eq!(
        host.apply("(select (?ask :shop/quote ?what :in _))")
            .await?,
        Vec::<String>::new()
    );

    // The host looked the price up, and says so with a command.
    let price = "(select (?item :grocery/price ?cents))";
    assert_eq!(host.apply(price).await?, Vec::<String>::new());
    host.apply(&format!("(:grocery/priced! {{:item {item} :cents 249}})"))
        .await?;
    assert_eq!(
        host.apply(price).await?,
        [format!("({BUTTER} :grocery/price 249)")]
    );

    host.apply("(:grocery/priced! {:item item:77 :cents 5})")
        .await?;
    assert_eq!(host.apply(price).await?.len(), 1);
    Ok(())
}

/// The section on the tree: what is looked at, and what is read of it.
const LOOKING: &str = r#"
(concept :look/open :the demo.look/open :as entity)
(concept :look/at :the demo.look/at :as entity)
(concept :node/kind :the demo.node/kind :as text)
(concept :node/attribute :the demo.node/attribute :as text)

; Opening a node looks at it for as long as the app is open.
(rule (_ :look/open! ?node)
  (assert (look:1 :look/at* ?node :in :session)))

; What the node is, and the attributes of the facts it holds.
(rule (deduce (?node :node/kind ?kind))
  (look:1 :look/at* ?node :in :session)
  (?node tree-node {:kind ?kind}))
(rule (deduce (?node :node/attribute* ?attribute))
  (look:1 :look/at* ?node :in :session)
  (?node tree-entry {:key ?key})
  (?key key-part {:kind "attribute" :text ?attribute}))
"#;

const ASKING: &str = r#"
(concept :node/fetch :the dialog.node.fetch/node :as entity)
(concept :node/fetched :the dialog.node.fetched/node :as entity)
(concept :node/fetched-local :the dialog.node.fetched/local :as boolean)
(concept :node/probe :the dialog.node.probe/node :as entity)
(concept :node/probed :the dialog.node.probed/node :as entity)
(concept :node/probed-local :the dialog.node.probed/local :as boolean)
(concept :node/here :the demo.node/here :as boolean)

; Opening a node downloads it, and asks which of the nodes it names are here.
(rule (_ :look/open! ?node)
  (assert (:node/fetch! ?node)))
(rule (_ :look/open! ?node)
  (?node tree-span {:node ?child})
  (assert (:node/probe! ?child)))

; Each answer is kept for as long as the app is open.
(rule (?ask :node/fetched! ?node)
  (?ask :node/fetched-local! ?here)
  (assert (?node :node/here ?here :in :session)))
(rule (?ask :node/probed! ?node)
  (?ask :node/probed-local! ?here)
  (assert (?node :node/here ?here :in :session)))
"#;

/// The tree the list is stored in, read by the list's own rules: the root of
/// the branch is opened and is an index of one leaf, the leaf is known to be
/// here without being opened, and a node nobody has is known not to be. A
/// read whose node nothing names is refused, and nothing of it is stored.
#[dialog_common::test]
async fn it_looks_into_the_tree_the_list_is_stored_in() -> Result<()> {
    let mut host = Host::open().await?;
    let session = host.notebook.operator.clone();
    holdings::provide(&host.stack, session.clone())?;
    host.apply(LIST).await?;
    let stored = host.notebook.branch.revision().context("a revision")?;
    let root = Entity::from_node(stored.tree.hash())?;
    host.apply(LOOKING).await?;
    host.apply(ASKING).await?;
    let before = host.notebook.branch.revision();

    let nowhere = Entity::from_node(&[7u8; 32])?;
    for (at, node) in [&root, &nowhere].into_iter().enumerate() {
        let invocation = format!("invocation:{at}").parse()?;
        let open = the!("demo.look/open").of(invocation).is(node.clone());
        let report = host.stack.invoke(open).perform(&session).await?;
        let mut effect = report.effect().perform(&session).await?;
        while effect.remaining() {
            effect = effect.effect().perform(&session).await?;
        }
        assert!(effect.failed().is_empty(), "{:?}", effect.failed());
    }

    let index = format!("({root} :node/kind \"index\")");
    let kinds = host.apply("(select (?node :node/kind ?kind))").await?;
    assert_eq!(kinds, [index]);
    let here = host
        .apply("(select (?node :node/here ?here :in :session))")
        .await?;
    assert_eq!(here.len(), 3, "{here:?}");
    assert!(here.contains(&format!("({root} :node/here true)")));
    assert!(here.contains(&format!("({nowhere} :node/here false)")));

    // The one leaf, opened.
    let leaf = here
        .iter()
        .filter_map(|row| row.strip_prefix('(')?.split(' ').next())
        .find(|node| *node != root.to_string() && *node != nowhere.to_string())
        .context("a leaf")?;
    host.apply(&format!("(:look/open! {leaf})")).await?;
    let kinds = host.apply("(select (?node :node/kind ?kind))").await?;
    assert!(kinds.contains(&format!("({leaf} :node/kind \"segment\")")));
    // A small list's facts are among the changes the root holds yet.
    let attributes = host
        .apply("(select (?node :node/attribute* ?attribute))")
        .await?;
    assert!(
        attributes.contains(&format!("({root} :node/attribute* \"demo.grocery/name\")")),
        "{attributes:?}"
    );
    assert_eq!(host.notebook.branch.revision(), before);

    let unnamed = "(rule (deduce (?node :node/kind ?kind)) (?node tree-node {:kind ?kind}))";
    let checked = check(&host.analyzer, unnamed);
    let refused: Vec<_> = checked.refusals().map(|told| &told.refusal).collect();
    assert!(
        matches!(&refused[..], [Some(Error::Refused(_))]),
        "{refused:?}"
    );
    Ok(())
}
