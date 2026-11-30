use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::edits::EditedTree;
use dialog_notation::edits::wire::{EditDecoder, EditEncoder, FrameError};
use dialog_notation::live::{Live, WatchedHtml};
use dialog_notation::view::html::{HtmlHost, HtmlMount, HtmlNode};
use dialog_notation::{Analyzer, RecordContent, RecordNode, Step, Syntax, compile, parse};
use dialog_repository::TreeEdit;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const CONCEPTS: &str = r#"
    (concept (shelf ?l name: ?name)
      (xyz.shelf/name of: ?l is: ?name as: :text cardinality: :one))
    (concept (task ?t list: ?l title: ?title)
      (xyz.task/list of: ?t is: ?l as: :entity cardinality: :one)
      (xyz.task/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (task/tag ?t tag: ?g)
      (xyz.task/tag of: ?t is: ?g as: :text cardinality: :many))"#;

const INITIAL: &str = r#"
    (assert (shelf list:home name: "Home"))
    (assert (shelf list:work name: "Work"))
    (assert (task task:1 list: list:home title: "Buy milk"))
    (assert (task task:2 list: list:home title: "Call mum"))
    (assert (task/tag task:1 tag: "home"))"#;

const RECORD: &str = r#"
    (query (task/data ?t list: ?l is: ?card)
      (task ?t list: ?l title: ?title)
      (task/tag ?t tag: (distinct ?tags))
      (is ?card {:id ?t :title ?title :tags ?tags}))
    (query (shelf/data ?l is: ?cards)
      (shelf ?l name: ?name)
      (task/data _ list: ?l is: (distinct ?cards)))
    (select (shelf/data list:home is: ?cards))"#;

const HTML: &str = r#"
    (query (task/chip ?t tag: ?g is: ?chip)
      (task/tag ?t tag: ?g)
      (view ?chip [:span {:class "tag"} ?g]))
    (query (task/line ?t list: ?l is: ?line)
      (task ?t list: ?l title: ?title)
      (task/chip ?t is: (distinct ?chips))
      (view ?line [:li ?title ?chips]))
    (query (shelf/card ?l is: ?card)
      (shelf ?l name: ?name)
      (task/line _ list: ?l is: (distinct ?lines))
      (view ?card [:section [:h2 ?name] [:ul ?lines]]))
    (select (shelf/card ?l is: ?card))"#;

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(&mut notebook, INITIAL).await?;
    Ok(notebook)
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

fn compiled(query: &str) -> Result<Step> {
    let analysis = Analyzer::new()?.analyze(&parse(&format!("{CONCEPTS}{query}"))?);
    assert!(
        analysis.diagnostics.is_empty(),
        "{:?}",
        analysis.diagnostics
    );
    for tree in &analysis.analyzed {
        for step in compile(tree)? {
            if matches!(step, Step::Select(_) | Step::View(_)) {
                return Ok(step);
            }
        }
    }
    anyhow::bail!("missing selection")
}

fn apply(tree: &mut EditedTree<Value>, edits: Vec<TreeEdit<Value>>) -> Result<()> {
    for edit in edits {
        tree.apply(edit)?;
    }
    Ok(())
}

fn materialize(tree: &EditedTree<Value>, id: &str) -> Result<Syntax> {
    let value = tree
        .value(id)
        .ok_or_else(|| anyhow::anyhow!("a listed node without a value: {id}"))?;
    let node = RecordNode::decode(value)?;
    match node.content {
        RecordContent::Scalar(value) => Ok(Syntax::Constant(value)),
        RecordContent::Record | RecordContent::Set => {
            let mut entries = Vec::new();
            for child in tree.children(Some(id)) {
                let value = tree
                    .value(child)
                    .ok_or_else(|| anyhow::anyhow!("a listed child without a value: {child}"))?;
                let node = RecordNode::decode(value)?;
                entries.push((
                    Syntax::Reference(node.field.unwrap_or_default()),
                    materialize(tree, child)?,
                ));
            }
            if node.content == RecordContent::Set && entries.is_empty() {
                entries.push((Syntax::Reference(String::new()), Syntax::Blank));
            }
            Ok(Syntax::Map(entries))
        }
    }
}

fn canonical(tree: Syntax) -> Syntax {
    if let Syntax::Map(entries) = tree {
        let mut entries: Vec<_> = entries
            .into_iter()
            .map(|(key, value)| (key, canonical(value)))
            .collect();
        entries.sort_by_key(|(key, value)| (key.to_string(), value.to_string()));
        Syntax::Map(entries)
    } else {
        tree
    }
}

#[dialog_common::test]
fn it_reuses_frame_tokens_and_rejects_skips() -> Result<()> {
    let delta = vec![TreeEdit::Set {
        id: "long-existing-identifier".into(),
        value: Value::String("repeated string in the session".into()),
    }];
    let mut encoder = EditEncoder::default();
    let mut decoder = EditDecoder::default();
    let first = encoder.encode(&delta);
    let second = encoder.encode(&delta);
    assert!(second.len() < first.len());
    assert!(matches!(
        decoder.decode(&second),
        Err(FrameError::Sequence {
            expected: 0,
            actual: 1
        })
    ));
    assert_eq!(decoder.decode(&first)?, delta);
    assert_eq!(decoder.decode(&second)?, delta);
    assert!(matches!(
        decoder.decode(&second),
        Err(FrameError::Sequence {
            expected: 2,
            actual: 1
        })
    ));
    let map = dialog_corpus::Composite::map([
        (Value::String("name".into()), Value::String("first".into())),
        (Value::String("name".into()), Value::String("second".into())),
    ])?;
    let value = vec![TreeEdit::Set {
        id: "long-existing-identifier".into(),
        value: Value::Composite(map),
    }];
    assert_eq!(decoder.decode(&encoder.encode(&value))?, value);
    Ok(())
}

#[dialog_common::test]
async fn it_lowers_a_notation_record_to_one_tag_insert() -> Result<()> {
    let mut notebook = notebook().await?;
    let Step::Select(selection) = compiled(RECORD)? else {
        anyhow::bail!("expected record selection")
    };
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.standing_tree(*selection.clone())?;
    let mut encoder = EditEncoder::default();
    let mut decoder = EditDecoder::default();
    let mut tree = EditedTree::default();
    let frame = watched
        .poll_frame(&notebook.operator, &mut encoder)
        .await?
        .expect("initial record");
    apply(&mut tree, decoder.decode(&frame)?)?;
    let root = tree.children(None).next().unwrap().to_string();
    assert_eq!(tree.children(Some(&root)).count(), 2);

    write(&mut notebook, r#"(assert (task/tag task:1 tag: "urgent"))"#).await?;
    let frame = watched
        .poll_frame(&notebook.operator, &mut encoder)
        .await?
        .expect("tag edit");
    let edits = decoder.decode(&frame)?;
    let [TreeEdit::Insert { at, value, .. }] = edits.as_slice() else {
        anyhow::bail!("expected just a tag insert: {edits:?}")
    };
    assert_eq!(
        RecordNode::decode(value)?.content,
        RecordContent::Scalar(Value::String("urgent".into()))
    );
    let tags = at.parent.clone().expect("tag set");
    apply(&mut tree, edits)?;
    assert_eq!(tree.children(Some(&tags)).count(), 2);
    assert_eq!(tree.children(Some(&root)).count(), 2);
    let selected = live.select(&selection, &notebook.operator).await?;
    let expected = selected[0].operand().unwrap().terms["is"].clone();
    assert_eq!(canonical(materialize(&tree, &root)?), canonical(expected));

    // A card can be visible only through the selected root. Its source
    // tag remains stored when the card leaves this tree.
    write(
        &mut notebook,
        r#"(assert (task task:1 list: list:work title: "Buy milk"))"#,
    )
    .await?;
    let edits = watched.poll(&notebook.operator).await?;
    assert!(matches!(edits.as_slice(), [TreeEdit::Remove { .. }]));
    apply(&mut tree, edits)?;
    assert_eq!(tree.children(Some(&root)).count(), 1);
    assert_eq!(tree.children(Some(&tags)).count(), 0);
    write(
        &mut notebook,
        r#"(assert (task task:1 list: list:home title: "Buy milk"))"#,
    )
    .await?;
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    assert_eq!(tree.children(Some(&tags)).count(), 2);

    let unpinned = RECORD.replace(
        "(select (shelf/data list:home is: ?cards))",
        "(select (shelf/data ?l is: ?cards))",
    );
    let Step::Select(selection) = compiled(&unpinned)? else {
        anyhow::bail!("expected record selection")
    };
    let mut both = live.standing_tree(*selection)?;
    let mut both_tree = EditedTree::default();
    apply(&mut both_tree, both.poll(&notebook.operator).await?)?;
    write(
        &mut notebook,
        r#"(assert (task task:1 list: list:work title: "Buy milk"))"#,
    )
    .await?;
    let edits = both.poll(&notebook.operator).await?;
    let [
        TreeEdit::Insert {
            id,
            from: Some(from),
            ..
        },
    ] = edits.as_slice()
    else {
        anyhow::bail!("expected the card inserted from its old path: {edits:?}")
    };
    let moved_tags = format!(
        "{id}{}",
        tags.strip_prefix(&**from)
            .ok_or_else(|| anyhow::anyhow!("the tags stand under the card"))?
    );
    apply(&mut both_tree, edits)?;
    assert_eq!(both_tree.children(Some(&moved_tags)).count(), 2);
    assert!(both_tree.value(&tags).is_none());
    Ok(())
}

#[derive(Default)]
struct NativeHost {
    values: Vec<HtmlNode>,
    placed: Vec<(usize, Option<usize>, Option<usize>)>,
    removed: Vec<usize>,
}

impl HtmlHost for NativeHost {
    type Node = usize;
    fn create(&mut self, value: HtmlNode) -> Result<usize, String> {
        let id = self.values.len();
        self.values.push(value);
        Ok(id)
    }
    fn set(&mut self, node: &usize, value: HtmlNode) -> Result<(), String> {
        *self.values.get_mut(*node).ok_or("no such node")? = value;
        Ok(())
    }
    fn place(
        &mut self,
        node: &usize,
        parent: Option<&usize>,
        before: Option<&usize>,
    ) -> Result<(), String> {
        self.placed.push((*node, parent.copied(), before.copied()));
        Ok(())
    }
    fn remove(&mut self, node: &usize) -> Result<(), String> {
        self.removed.push(*node);
        Ok(())
    }
}

struct HtmlSession<H: HtmlHost> {
    notebook: Notebook,
    watched: WatchedHtml,
    encoder: EditEncoder,
    decoder: EditDecoder,
    mount: HtmlMount<H>,
}

impl<H: HtmlHost> HtmlSession<H> {
    async fn open(host: H, notebook: Notebook, query: &str) -> Result<Self> {
        let Step::View(plan) = compiled(query)? else {
            anyhow::bail!("expected HTML selection")
        };
        let watched = Live::new(notebook.branch.clone()).watch_html(*plan, None)?;
        let mut session = Self {
            notebook,
            watched,
            encoder: EditEncoder::default(),
            decoder: EditDecoder::default(),
            mount: HtmlMount::new(host),
        };
        let seed = session.frame().await?;
        session.apply(&seed)?;
        Ok(session)
    }

    async fn frame(&mut self) -> Result<Vec<u8>> {
        Ok(self
            .watched
            .poll_frame(&self.notebook.operator, &mut self.encoder)
            .await?
            .expect("HTML frame"))
    }

    fn apply(&mut self, frame: &[u8]) -> Result<Vec<TreeEdit<Value>>> {
        let edits = self.decoder.decode(frame)?;
        self.mount
            .apply(edits.clone())
            .map_err(anyhow::Error::msg)?;
        Ok(edits)
    }

    async fn update(&mut self, source: &str) -> Result<Vec<TreeEdit<Value>>> {
        write(&mut self.notebook, source).await?;
        let frame = self.frame().await?;
        self.apply(&frame)
    }

    async fn add_chip(&mut self) -> Result<Vec<TreeEdit<Value>>> {
        write(
            &mut self.notebook,
            r#"(assert (task/tag task:1 tag: "urgent"))"#,
        )
        .await?;
        let frame = self.frame().await?;
        assert!(matches!(
            self.decoder.decode(&frame[..frame.len() - 1]),
            Err(FrameError::Malformed)
        ));
        let delta = self.apply(&frame)?;
        assert_eq!(delta.len(), 2, "one element and its text");
        Ok(delta)
    }
}

#[dialog_common::test]
async fn it_mounts_one_chip_and_moves_its_card_with_local_edits() -> Result<()> {
    let mut session = HtmlSession::open(NativeHost::default(), notebook().await?, HTML).await?;
    let seeded = session.mount.host().values.len();
    let delta = session.add_chip().await?;
    let host = session.mount.host();
    assert_eq!(host.values.len(), seeded + 2);
    assert!(host.removed.is_empty());
    assert!(matches!(&host.values[seeded], HtmlNode::Element { tag, .. } if tag == "span"));
    assert_eq!(host.values[seeded + 1], HtmlNode::Text("urgent".into()));
    let TreeEdit::Insert { at, .. } = &delta[0] else {
        anyhow::bail!("expected chip insert")
    };
    let card = at.parent.as_ref().expect("parent card");
    let card_handle = host.placed[seeded].1.expect("mounted parent card");
    let delta = session
        .update(
            r#"(assert (task task:1 list: list:work title: "Buy oat milk"))
               (retract (task/tag task:1 tag: "home"))
               (assert (task/tag task:1 tag: "work"))"#,
        )
        .await?;
    let [
        TreeEdit::Insert {
            id,
            from: Some(from),
            ..
        },
        TreeEdit::Set { value, .. },
        TreeEdit::Remove { .. },
        TreeEdit::Insert { at, .. },
        TreeEdit::Insert { .. },
    ] = delta.as_slice()
    else {
        anyhow::bail!("expected a card move with local edits: {delta:?}")
    };
    assert_eq!(from, card);
    assert_ne!(id, card);
    assert_eq!(at.parent.as_ref(), Some(id));
    assert_eq!(
        HtmlNode::decode(value.clone())?,
        HtmlNode::Text("Buy oat milk".into())
    );
    assert_eq!(session.mount.host().placed[seeded + 2].0, card_handle);
    assert_eq!(session.mount.host().removed.len(), 1);

    let delta = session
        .update(
            r#"(retract (task/tag task:1 tag: "urgent"))
               (assert (task/tag task:2 tag: "urgent"))"#,
        )
        .await?;
    assert!(matches!(
        delta.as_slice(),
        [
            TreeEdit::Remove { .. },
            TreeEdit::Insert { .. },
            TreeEdit::Insert { .. }
        ]
    ));
    assert_eq!(session.mount.host().removed.last(), Some(&seeded));
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_duplicate_card_instances_independent() -> Result<()> {
    let membership = r#"
        (concept (task/link ?t list: ?l)
          (xyz.task/link of: ?t is: ?l as: :entity cardinality: :many))"#;
    let query = format!("{membership}{HTML}").replace(
        "(task ?t list: ?l title: ?title)",
        "(task ?t title: ?title ...) (task/link ?t list: ?l)",
    );
    let mut notebook = notebook().await?;
    write(&mut notebook, membership).await?;
    write(
        &mut notebook,
        r#"(assert (shelf list:third name: "Third"))
           (assert (task/link task:1 list: list:home))
           (assert (task/link task:1 list: list:work))"#,
    )
    .await?;
    let mut session = HtmlSession::open(NativeHost::default(), notebook, &query).await?;
    let edits = session
        .update(
            r#"(retract (task/link task:1 list: list:home))
               (assert (task/link task:1 list: list:third))"#,
        )
        .await?;
    // task:1 stood at two paths: the insert names none, and the card
    // under the third shelf is built afresh.
    let [TreeEdit::Remove { .. }, inserts @ ..] = edits.as_slice() else {
        anyhow::bail!("expected the old card removed first: {edits:?}")
    };
    assert_eq!(inserts.len(), 4);
    assert!(
        inserts
            .iter()
            .all(|edit| matches!(edit, TreeEdit::Insert { from: None, .. }))
    );

    session
        .update(r#"(retract (task/link task:1 list: list:work))"#)
        .await?;
    let edits = session
        .update(
            r#"(retract (task/link task:1 list: list:third))
               (assert (task/link task:1 list: list:home))
               (assert (task/link task:1 list: list:work))"#,
        )
        .await?;
    // One path before, two after: which one keeps the node is not
    // settled by the data, so neither does.
    let [TreeEdit::Remove { .. }, inserts @ ..] = edits.as_slice() else {
        anyhow::bail!("expected the old card removed first: {edits:?}")
    };
    assert_eq!(inserts.len(), 8);
    assert!(
        inserts
            .iter()
            .all(|edit| matches!(edit, TreeEdit::Insert { from: None, .. }))
    );
    Ok(())
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn it_moves_the_card_and_its_chip_in_the_actual_dom() -> Result<()> {
    use dialog_notation::view::html::BrowserHost;
    use web_sys::Element;
    let document: web_sys::Document = js_sys::Reflect::get(&js_sys::global(), &"document".into())
        .map_err(|err| anyhow::anyhow!("{err:?}"))?
        .into();
    let root = document
        .create_element("main")
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
    let host =
        BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(anyhow::Error::msg)?;
    let mut session = HtmlSession::open(host, notebook().await?, HTML).await?;
    session.add_chip().await?;
    assert!(root.inner_html().contains(
        r#"<li>Buy milk<span class="tag">home</span><span class="tag">urgent</span></li>"#
    ));
    let select = |selector| -> Result<Element> {
        Ok(root
            .query_selector(selector)
            .map_err(|err| anyhow::anyhow!("{err:?}"))?
            .expect("mounted element"))
    };
    let card = select("section:first-child li:first-child")?;
    let chip = select("section:first-child li:first-child > span:last-child")?;
    let delta = session
        .update(r#"(assert (task task:1 list: list:work title: "Buy milk"))"#)
        .await?;
    assert!(
        matches!(delta.as_slice(), [TreeEdit::Insert { from: Some(_), .. }]),
        "{delta:?}"
    );
    let moved = select("section:last-child li")?;
    let urgent = select("section:last-child li > span:last-child")?;
    assert!(card.is_same_node(Some(moved.as_ref())));
    assert!(chip.is_same_node(Some(urgent.as_ref())));
    assert_eq!(chip.text_content().as_deref(), Some("urgent"));

    let other = select("section:first-child li")?;
    let delta = session
        .update(
            r#"(assert (task task:1 list: list:home title: "Buy milk"))
               (assert (task task:2 list: list:work title: "Call mum"))"#,
        )
        .await?;
    assert!(
        matches!(
            delta.as_slice(),
            [
                TreeEdit::Insert { from: Some(_), .. },
                TreeEdit::Insert { from: Some(_), .. }
            ]
        ),
        "{delta:?}"
    );
    assert!(card.is_same_node(Some(select("section:first-child li")?.as_ref())));
    assert!(other.is_same_node(Some(select("section:last-child li")?.as_ref())));
    Ok(())
}

const LINKS: &str = r#"
    (concept (task/link ?t list: ?l)
      (xyz.task/link of: ?t is: ?l as: :entity cardinality: :many))"#;

const LINKED_RECORD: &str = r#"
    (query (task/data ?t list: ?l is: ?card)
      (task ?t title: ?title ...)
      (task/link ?t list: ?l)
      (task/tag ?t tag: (distinct ?tags))
      (is ?card {:id ?t :title ?title :tags ?tags}))
    (query (shelf/data ?l is: ?cards)
      (shelf ?l name: ?name)
      (task/data _ list: ?l is: (distinct ?cards)))
    (select (shelf/data ?l is: ?cards))"#;

async fn linked_notebook() -> Result<Notebook> {
    let mut notebook = notebook().await?;
    write(&mut notebook, LINKS).await?;
    write(
        &mut notebook,
        r#"(assert (task/link task:1 list: list:home))
           (assert (task/link task:2 list: list:home))"#,
    )
    .await?;
    Ok(notebook)
}

/// Each root of the retained tree, materialized, against each answer of
/// a fresh select, both in a canonical order.
async fn agrees_with_select(
    live: &Live,
    selection: &dialog_notation::Selection,
    notebook: &Notebook,
    tree: &EditedTree<Value>,
) -> Result<()> {
    let mut retained = tree
        .children(None)
        .map(|root| Ok(canonical(materialize(tree, root)?).to_string()))
        .collect::<Result<Vec<_>>>()?;
    let mut fresh = Vec::new();
    for answer in live.select(selection, &notebook.operator).await? {
        let operand = answer
            .operand()
            .ok_or_else(|| anyhow::anyhow!("an answer without operands"))?;
        let is = operand
            .terms
            .get("is")
            .ok_or_else(|| anyhow::anyhow!("an answer without is:"))?;
        fresh.push(canonical(is.clone()).to_string());
    }
    retained.sort();
    fresh.sort();
    assert_eq!(retained, fresh);
    Ok(())
}

/// The node under `root` whose record names `task`, by the ID the
/// retained tree holds it at.
fn card_under(tree: &EditedTree<Value>, root: &str, task: &str) -> Result<Option<String>> {
    for card in tree.children(Some(root)) {
        let Some(value) = tree.value(card) else {
            anyhow::bail!("a listed child without a value")
        };
        let node = RecordNode::decode(value)?;
        if node.content != RecordContent::Record {
            continue;
        }
        for field in tree.children(Some(card)) {
            let Some(value) = tree.value(field) else {
                anyhow::bail!("a listed field without a value")
            };
            let field = RecordNode::decode(value)?;
            if field.field.as_deref() == Some("id")
                && field.content == RecordContent::Scalar(Value::Entity(task.parse()?))
            {
                return Ok(Some(card.to_string()));
            }
        }
    }
    Ok(None)
}

/// The root whose cards include the record of `task` titled `title`,
/// searched among the roots the retained tree holds.
fn root_holding(tree: &EditedTree<Value>, task: &str) -> Result<Vec<String>> {
    let mut roots = Vec::new();
    for root in tree.children(None) {
        if card_under(tree, root, task)?.is_some() {
            roots.push(root.to_string());
        }
    }
    Ok(roots)
}

#[dialog_common::test]
async fn it_keeps_one_entity_under_two_parents_as_two_nodes() -> Result<()> {
    let mut notebook = linked_notebook().await?;
    let Step::Select(selection) = compiled(&format!("{LINKS}{LINKED_RECORD}"))? else {
        anyhow::bail!("expected record selection")
    };
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.standing_tree(*selection.clone())?;
    let mut tree = EditedTree::default();
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    agrees_with_select(&live, &selection, &notebook, &tree).await?;

    // The same card under a second shelf is a second node.
    write(
        &mut notebook,
        r#"(assert (task/link task:1 list: list:work))"#,
    )
    .await?;
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    agrees_with_select(&live, &selection, &notebook, &tree).await?;
    let roots = root_holding(&tree, "task:1")?;
    assert_eq!(roots.len(), 2, "task:1 is under both shelves");
    let cards = roots
        .iter()
        .map(|root| card_under(&tree, root, "task:1"))
        .collect::<Result<Option<Vec<_>>>>()?
        .ok_or_else(|| anyhow::anyhow!("a card missing from its shelf"))?;
    assert_ne!(cards[0], cards[1], "two occurrences have distinct IDs");

    // Retitling the shared card changes both nodes.
    write(
        &mut notebook,
        r#"(assert (task task:1 list: list:home title: "Buy oat milk"))"#,
    )
    .await?;
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    agrees_with_select(&live, &selection, &notebook, &tree).await?;
    for root in &roots {
        let card = card_under(&tree, root, "task:1")?
            .ok_or_else(|| anyhow::anyhow!("the card left a shelf"))?;
        let titled = canonical(materialize(&tree, &card)?).to_string();
        assert!(titled.contains("Buy oat milk"), "{titled}");
    }

    // Leaving one shelf leaves the other occurrence in place.
    write(
        &mut notebook,
        r#"(retract (task/link task:1 list: list:home))"#,
    )
    .await?;
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    agrees_with_select(&live, &selection, &notebook, &tree).await?;
    assert_eq!(root_holding(&tree, "task:1")?.len(), 1);
    Ok(())
}

/// Every node of a retained tree, in tree order, with its parent and
/// value: what identity as a function of the data compares.
fn shape(tree: &EditedTree<Value>) -> Vec<(String, Option<String>, Value)> {
    let mut out = Vec::new();
    let mut pending: Vec<(Option<String>, String)> = tree
        .children(None)
        .map(|id| (None, id.to_string()))
        .collect();
    pending.reverse();
    while let Some((parent, id)) = pending.pop() {
        let value = tree.value(&id).cloned().unwrap_or(Value::Boolean(false));
        let mut children: Vec<_> = tree
            .children(Some(&id))
            .map(|child| (Some(id.clone()), child.to_string()))
            .collect();
        children.reverse();
        pending.extend(children);
        out.push((id, parent, value));
    }
    out
}

#[dialog_common::test]
async fn it_names_html_nodes_by_the_data_alone() -> Result<()> {
    let mut notebook = notebook().await?;
    let Step::View(plan) = compiled(HTML)? else {
        anyhow::bail!("expected HTML selection")
    };
    let live = Live::new(notebook.branch.clone());
    let mut first = live.watch_html((*plan).clone(), None)?;
    let mut second = live.watch_html((*plan).clone(), None)?;
    let (mut one, mut two) = (EditedTree::default(), EditedTree::default());
    apply(&mut one, first.poll(&notebook.operator).await?)?;
    apply(&mut two, second.poll(&notebook.operator).await?)?;
    assert_eq!(shape(&one), shape(&two));
    for change in [
        r#"(assert (task/tag task:1 tag: "urgent"))"#,
        r#"(assert (task task:1 list: list:work title: "Buy milk"))"#,
        r#"(retract (task/tag task:1 tag: "home"))"#,
        r#"(assert (task task:2 list: list:work title: "Call dad"))"#,
    ] {
        write(&mut notebook, change).await?;
        apply(&mut one, first.poll(&notebook.operator).await?)?;
        apply(&mut two, second.poll(&notebook.operator).await?)?;
        assert_eq!(shape(&one), shape(&two));
    }
    // One built after the commits names every node as the ones that
    // followed them do.
    let mut late = live.watch_html(*plan, None)?;
    let mut three = EditedTree::default();
    apply(&mut three, late.poll(&notebook.operator).await?)?;
    assert_eq!(shape(&one), shape(&three));
    Ok(())
}

#[dialog_common::test]
async fn it_names_the_old_path_of_a_card_that_moved() -> Result<()> {
    let mut notebook = linked_notebook().await?;
    write(
        &mut notebook,
        r#"(assert (shelf list:third name: "Third"))"#,
    )
    .await?;
    let Step::Select(selection) = compiled(&format!("{LINKS}{LINKED_RECORD}"))? else {
        anyhow::bail!("expected record selection")
    };
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.standing_tree(*selection.clone())?;
    let mut tree = EditedTree::default();
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    let home = root_holding(&tree, "task:1")?;
    let [home] = home.as_slice() else {
        anyhow::bail!("task:1 starts under one shelf")
    };
    let card = card_under(&tree, home, "task:1")?
        .ok_or_else(|| anyhow::anyhow!("task:1 is under home"))?;
    let held = tree.children(Some(&card)).count();

    // Moved in one commit, at one path before and one after.
    write(
        &mut notebook,
        r#"(retract (task/link task:1 list: list:home))
           (assert (task/link task:1 list: list:work))"#,
    )
    .await?;
    let edits = watched.poll(&notebook.operator).await?;
    let [TreeEdit::Insert { id, from, .. }] = edits.as_slice() else {
        anyhow::bail!("expected one insert of the moved card: {edits:?}")
    };
    assert_eq!(from.as_deref(), Some(&*card));
    let moved = id.clone();
    apply(&mut tree, edits)?;
    assert_eq!(tree.children(Some(&moved)).count(), held);
    assert!(tree.value(&card).is_none());
    agrees_with_select(&live, &selection, &notebook, &tree).await?;

    // At two paths before: the insert under the third shelf names none.
    write(
        &mut notebook,
        r#"(assert (task/link task:1 list: list:home))"#,
    )
    .await?;
    apply(&mut tree, watched.poll(&notebook.operator).await?)?;
    write(
        &mut notebook,
        r#"(retract (task/link task:1 list: list:work))
           (assert (task/link task:1 list: list:third))"#,
    )
    .await?;
    let edits = watched.poll(&notebook.operator).await?;
    assert!(
        edits
            .iter()
            .all(|edit| !matches!(edit, TreeEdit::Insert { from: Some(_), .. })),
        "{edits:?}"
    );
    assert!(
        edits
            .iter()
            .any(|edit| matches!(edit, TreeEdit::Remove { id } if *id == moved)),
        "{edits:?}"
    );
    apply(&mut tree, edits)?;
    agrees_with_select(&live, &selection, &notebook, &tree).await?;
    Ok(())
}
