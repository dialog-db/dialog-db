//! The wire host: a view's edits said as ops, sent as JSON, and applied
//! by a page as the contract in `dialog_html::wire` says, give the page
//! `HtmlMount` gives drawing on it directly, frame after frame: a snapshot,
//! a card moved between notebooks, a notebook removed with its cards. A
//! page forgets every id a removal drops, and refuses a stream in another
//! version of the contract.
#![cfg(feature = "wire")]

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_corpus::Value;
use dialog_html::wire::{VERSION, WireHost, WireOp};
use dialog_html::{HtmlError, HtmlHost, HtmlMount, HtmlNode};
use dialog_notation::compiler::check;
use dialog_notation::view::mount::{
    Broadcast, Frame, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, RowKey,
};
use dialog_notation::view::places::{Places, Repeat};
use dialog_notation::{Analyzer, Step};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Notebooks, each a section of its cards, a card an item of its title.
const NOTEBOOKS: &str = r#"
    (concept :notebook/name :the xyz.notebook/name :as text)
    (concept :card/notebook :the xyz.card/notebook :as entity)
    (concept :card/title :the xyz.card/title :as text)
    (concept :card/item :the xyz.card/item :as {:html any})
    (concept :notebook/cards :the xyz.notebook/cards :as {:html any})
    (view/html (?c :card/item ?item)
      (?c :card/title ?title)
      (?item = [:li {:title ?title} ?title]))
    (view/html (?n :notebook/cards ?view)
      (?n :notebook/name ?name)
      (?c :card/notebook ?n)
      (?c :card/item {:html ?item})
      (?view = [:section [:h2 ?name] [:ul ... (distinct ?item)]]))"#;

/// A page: nodes by index, each with its children in order.
#[derive(Default)]
struct Page {
    nodes: Vec<(HtmlNode, Vec<usize>)>,
    roots: Vec<usize>,
}

impl Page {
    fn detach(&mut self, node: usize) {
        self.roots.retain(|held| *held != node);
        for (_, children) in &mut self.nodes {
            children.retain(|held| *held != node);
        }
    }

    fn html(&self, node: usize) -> String {
        let (value, children) = &self.nodes[node];
        match value {
            HtmlNode::Text(text) => text.clone(),
            HtmlNode::Element {
                tag, attributes, ..
            } => {
                let attributes: String = attributes
                    .iter()
                    .filter_map(|(name, value)| {
                        value.as_ref().map(|value| format!(" {name}=\"{value}\""))
                    })
                    .collect();
                let inner: String = children.iter().map(|child| self.html(*child)).collect();
                format!("<{tag}{attributes}>{inner}</{tag}>")
            }
        }
    }

    fn render(&self) -> String {
        self.roots.iter().map(|root| self.html(*root)).collect()
    }
}

impl HtmlHost for Page {
    type Node = usize;

    fn create(&mut self, value: HtmlNode) -> Result<usize, HtmlError> {
        self.nodes.push((value, Vec::new()));
        Ok(self.nodes.len() - 1)
    }

    fn set(&mut self, node: &usize, value: HtmlNode) -> Result<(), HtmlError> {
        self.nodes
            .get_mut(*node)
            .ok_or_else(|| HtmlError::Host("set a node it does not hold".into()))?
            .0 = value;
        Ok(())
    }

    fn place(
        &mut self,
        node: &usize,
        parent: Option<&usize>,
        before: Option<&usize>,
    ) -> Result<(), HtmlError> {
        self.detach(*node);
        let siblings = match parent {
            Some(parent) => {
                &mut self
                    .nodes
                    .get_mut(*parent)
                    .ok_or_else(|| HtmlError::Host("no such parent".into()))?
                    .1
            }
            None => &mut self.roots,
        };
        let at = match before {
            Some(before) => siblings
                .iter()
                .position(|held| held == before)
                .ok_or_else(|| HtmlError::Host("no such sibling".into()))?,
            None => siblings.len(),
        };
        siblings.insert(at, *node);
        Ok(())
    }

    fn remove(&mut self, node: &usize) -> Result<(), HtmlError> {
        self.detach(*node);
        Ok(())
    }
}

/// A page's applier, written as the contract says: the ids it knows, each
/// the page's node.
#[derive(Default)]
struct Applier {
    page: Page,
    ids: BTreeMap<u32, usize>,
}

impl Applier {
    fn node(&self, id: u32) -> Result<usize> {
        self.ids
            .get(&id)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("no node {id}"))
    }

    fn apply(&mut self, ops: &[WireOp]) -> Result<()> {
        if let Some(WireOp::Begin { version }) = ops.first()
            && *version != VERSION
        {
            anyhow::bail!("a stream in version {version}, and this applier keeps {VERSION}");
        }
        for op in ops {
            match op {
                WireOp::Begin { .. } => {
                    *self = Self::default();
                }
                WireOp::Create { id, node, .. } => {
                    let made = self.page.create(node.clone())?;
                    self.ids.insert(*id, made);
                }
                WireOp::Set { id, node } => {
                    let at = self.node(*id)?;
                    self.page.set(&at, node.clone())?;
                }
                WireOp::Place { id, parent, before } => {
                    let node = self.node(*id)?;
                    let parent = parent.map(|parent| self.node(parent)).transpose()?;
                    let before = before.map(|before| self.node(before)).transpose()?;
                    self.page.place(&node, parent.as_ref(), before.as_ref())?;
                }
                WireOp::Remove { id, dropped } => {
                    let node = self.node(*id)?;
                    self.page.remove(&node)?;
                    for gone in dropped {
                        self.ids.remove(gone);
                    }
                }
            }
        }
        Ok(())
    }
}

/// The places of the view `select` selects, checked by `documents`.
fn places(documents: &str, select: &str) -> Result<Places> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for text in [documents, select] {
        let checked = check(&analyzer, text);
        analyzer.applied(&checked);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("refused: {} {:?}", refused.message, refused.path);
        }
        if let Some(subscription) = checked.steps().iter().find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription),
            _ => None,
        }) {
            return Ok(Places::shaped(
                &subscription.shaped,
                &dialog_html::policies(),
            )?);
        }
    }
    Err(anyhow::anyhow!("no view"))
}

fn key(name: &str) -> RowKey {
    RowKey::new([("this", Some(Value::String(name.into())))])
}

fn row(repeat: &Repeat, name: &str, text: &str, children: Vec<LevelRow>) -> LevelRow {
    let holes: Holes = repeat
        .holes
        .iter()
        .map(|hole| (hole.field.clone(), Some(Value::String(text.into()))))
        .collect();
    LevelRow {
        key: key(name),
        holes,
        children,
    }
}

/// Every frame, drawn on a page directly and through the wire, as JSON,
/// gives one page; a removal's ids are all forgotten.
#[dialog_common::test]
fn it_draws_through_the_wire_the_page_it_draws_directly() -> Result<()> {
    let places = places(NOTEBOOKS, "(select (?n :notebook/cards {:html ?view}))")?;
    let [chain] = places.chains() else {
        anyhow::bail!("one chain: {:?}", places.chains());
    };
    let chain = chain.id.clone();
    let section = places
        .get(&chain, 0)
        .ok_or_else(|| anyhow::anyhow!("section"))?
        .clone();
    let card = places
        .get(&chain, 1)
        .ok_or_else(|| anyhow::anyhow!("card"))?
        .clone();
    let frames: Vec<Frame> = vec![
        vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![
                row(
                    &section,
                    "home",
                    "Home",
                    vec![
                        row(&card, "milk", "Buy milk", vec![]),
                        row(&card, "mum", "Call mum", vec![]),
                    ],
                ),
                row(&section, "work", "Work", vec![]),
            ],
        })],
        vec![Broadcast::Batch(LevelBatch {
            chain: chain.clone(),
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![
                LevelChange::Retracted {
                    parents: vec![key("home")],
                    key: key("milk"),
                },
                LevelChange::Asserted {
                    parents: vec![key("work")],
                    row: row(&card, "milk", "Buy oat milk", vec![]),
                },
            ],
        })],
        vec![Broadcast::Batch(LevelBatch {
            chain: chain.clone(),
            from: 1,
            to: 2,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Retracted {
                parents: vec![],
                key: key("home"),
            }],
        })],
    ];
    let mut mount = Mount::new(places.chains().to_vec())?;
    let mut direct = HtmlMount::new(Page::default(), places.clone())?;
    let mut wired = HtmlMount::new(WireHost::new(), places)?;
    let mut applier = Applier::default();
    let mut removed = false;
    for frame in frames {
        let edits = mount.apply(frame)?;
        direct.apply(&edits)?;
        wired.apply(&edits)?;
        let sent = serde_json::to_string(&wired_ops(&mut wired))?;
        let ops: Vec<WireOp> = serde_json::from_str(&sent)?;
        removed |= ops
            .iter()
            .any(|op| matches!(op, WireOp::Remove { dropped, .. } if dropped.len() > 1));
        applier.apply(&ops)?;
        assert_eq!(applier.page.render(), direct.host().render());
    }
    assert!(removed, "a removal dropped a subtree");
    assert_eq!(
        direct.host().render(),
        r#"<section><h2>Work</h2><ul><li title="Buy oat milk">Buy oat milk</li></ul></section>"#
    );
    // Every id the page still knows is a node it shows.
    let shown = count(&applier.page, &applier.page.roots);
    assert_eq!(applier.ids.len(), shown, "the dropped ids are forgotten");
    Ok(())
}

/// The contract is in version 5: an element says the namespace a page
/// makes it in (`HtmlNode::Element::namespace`), which a version 4
/// applier would not read, and would make an SVG element as an HTML one
/// that draws nothing.
#[dialog_common::test]
fn it_keeps_version_five_where_an_element_says_its_namespace() -> Result<()> {
    assert_eq!(VERSION, 5);
    let mut host = WireHost::new();
    assert_eq!(host.take(), [WireOp::Begin { version: 5 }]);
    Ok(())
}

/// An element's namespace crosses the wire: SVG's as `"Svg"`, and an
/// element written with no namespace is read as HTML's.
#[dialog_common::test]
fn it_sends_an_elements_namespace_and_reads_none_as_html() -> Result<()> {
    let circle = HtmlNode::Element {
        tag: "circle".into(),
        namespace: dialog_html::Namespace::Svg,
        attributes: vec![("r".into(), Some("4".into()))],
        events: Vec::new(),
    };
    let sent = serde_json::to_value(&circle)?;
    assert_eq!(sent["Element"]["namespace"], "Svg", "{sent}");
    assert_eq!(serde_json::from_value::<HtmlNode>(sent)?, circle);
    let unsaid: HtmlNode = serde_json::from_value(serde_json::json!({
        "Element": { "tag": "p", "attributes": [], "events": [] }
    }))?;
    assert!(
        matches!(
            unsaid,
            HtmlNode::Element {
                namespace: dialog_html::Namespace::Html,
                ..
            }
        ),
        "{unsaid:?}"
    );
    Ok(())
}

/// The outermost node of a row says which row it is: alike from every host,
/// unlike for another key or another repeat, and without the key's values. A
/// host that says none is read as one that says none.
#[dialog_common::test]
fn it_says_which_row_a_node_is_of() -> Result<()> {
    use dialog_corpus::Value;
    use dialog_notation::view::mount::RowKey;

    let said = |chain: &str, name: &str| -> Result<serde_json::Value> {
        let key = RowKey::new([("name", Some(Value::String(name.into())))]);
        let mut host = WireHost::new();
        host.create_row(HtmlNode::Text("x".into()), chain, &key)?;
        host.create(HtmlNode::Text("y".into()))?;
        let sent = serde_json::to_value(host.take())?;
        assert!(sent[2]["Create"].get("row").is_none(), "{sent}");
        assert!(!sent.to_string().contains("milk"), "{sent}");
        Ok(sent[1]["Create"]["row"].clone())
    };
    let milk = said("cards", "milk")?;
    assert_eq!(milk.as_str().map(str::len), Some(32));
    assert_eq!(milk, said("cards", "milk")?);
    assert_ne!(milk, said("cards", "eggs")?);
    assert_ne!(milk, said("notes", "milk")?);

    let before = serde_json::json!({ "Create": { "id": 0, "node": { "Text": "x" } } });
    let read: WireOp = serde_json::from_value(before)?;
    assert!(matches!(read, WireOp::Create { row: None, .. }), "{read:?}");
    Ok(())
}

/// A stream in a version the applier does not keep is refused whole.
#[dialog_common::test]
fn it_refuses_a_stream_of_another_version() -> Result<()> {
    let mut applier = Applier::default();
    let refused = applier.apply(&[
        WireOp::Begin {
            version: VERSION + 1,
        },
        WireOp::Create {
            id: 0,
            node: HtmlNode::Text("x".into()),
            row: None,
        },
    ]);
    assert!(refused.is_err());
    assert!(applier.ids.is_empty(), "nothing of it is applied");
    Ok(())
}

fn wired_ops(mount: &mut HtmlMount<WireHost>) -> Vec<WireOp> {
    mount.host_mut().take()
}

fn count(page: &Page, nodes: &[usize]) -> usize {
    nodes
        .iter()
        .map(|node| 1 + count(page, &page.nodes[*node].1))
        .sum()
}

/// An attribute the view says is not there crosses as no value, `null`,
/// and the page's `Set` takes it off: a box ticked, then not. Its
/// `aria-checked` crosses as the text `false`, not taken off.
#[dialog_common::test]
fn it_sends_an_attribute_that_is_not_there_as_none() -> Result<()> {
    const DONE: &str = r#"
        (concept :todo/done :the xyz.todo/done :as boolean)
        (concept :todo/item :the xyz.todo/item :as {:html any})
        (view/html (?t :todo/item ?item)
          (?t :todo/done ?done)
          (?item = [:input {:type "checkbox" :checked ?done :aria-checked ?done}]))"#;
    let places = places(DONE, "(select (?t :todo/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        anyhow::bail!("one chain: {:?}", places.chains());
    };
    let chain = chain.id.clone();
    let item = places
        .get(&chain, 0)
        .ok_or_else(|| anyhow::anyhow!("item"))?
        .clone();
    let done = |value: bool| -> Holes {
        item.holes
            .iter()
            .map(|hole| (hole.field.clone(), Some(Value::Boolean(value))))
            .collect()
    };
    let frames: Vec<Frame> = vec![
        vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![LevelRow {
                key: key("milk"),
                holes: done(true),
                children: vec![],
            }],
        })],
        vec![Broadcast::Batch(LevelBatch {
            chain: chain.clone(),
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: vec![],
                key: key("milk"),
                holes: done(false),
            }],
        })],
    ];
    let mut mount = Mount::new(places.chains().to_vec())?;
    let mut wired = HtmlMount::new(WireHost::new(), places)?;
    let mut applier = Applier::default();
    let mut shown = Vec::new();
    let mut sent = Vec::new();
    for frame in frames {
        wired.apply(&mount.apply(frame)?)?;
        let json = serde_json::to_string(&wired_ops(&mut wired))?;
        applier.apply(&serde_json::from_str::<Vec<WireOp>>(&json)?)?;
        shown.push(applier.page.render());
        sent.push(json);
    }
    assert_eq!(
        shown,
        [
            r#"<input type="checkbox" checked="" aria-checked="true"></input>"#,
            r#"<input type="checkbox" aria-checked="false"></input>"#
        ]
    );
    assert!(sent[1].contains(r#"["checked",null]"#), "{}", sent[1]);
    Ok(())
}
