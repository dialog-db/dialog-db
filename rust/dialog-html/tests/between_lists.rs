//! An item that leaves one list of a view and enters another in one
//! commit is drawn as the list it enters draws it: a live page holds what
//! a page drawn anew does, its tags, attributes, text, nested lists and
//! what its events post.

use anyhow::{Context, Result};
use dialog_html::{Binding, Command, Datum, Fired, HtmlError, HtmlHost, HtmlNode};
use dialog_notation::view::mount::Edit;

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A host that keeps a tree as a page does, and refuses what a page
/// cannot do: an element does not become another tag, and is set only the
/// attributes and events it was made with.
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

    /// The tree at `node`, each element with the kinds of the events it
    /// binds, and its bindings in document order.
    fn html(&self, node: usize, bound: &mut Vec<Binding>) -> String {
        let (value, children) = &self.nodes[node];
        match value {
            HtmlNode::Text(text) => text.clone(),
            HtmlNode::Element {
                tag,
                attributes,
                events,
                ..
            } => {
                let mut open = tag.clone();
                for (name, value) in attributes {
                    if let Some(value) = value {
                        open.push_str(&format!(" {name}=\"{value}\""));
                    }
                }
                for event in events {
                    open.push_str(&format!(" on{}", event.kind));
                    bound.push(event.clone());
                }
                let inner: String = children
                    .iter()
                    .map(|child| self.html(*child, bound))
                    .collect();
                format!("<{open}>{inner}</{tag}>")
            }
        }
    }
}

/// What an element is made with and keeps: its tag, the names of its
/// attributes and its events. A text node has none.
fn made(node: &HtmlNode) -> Option<(&str, Vec<&str>, Vec<u32>)> {
    match node {
        HtmlNode::Text(_) => None,
        HtmlNode::Element {
            tag,
            attributes,
            events,
            ..
        } => Some((
            tag,
            attributes.iter().map(|(name, _)| name.as_str()).collect(),
            events.iter().map(|event| event.binding).collect(),
        )),
    }
}

impl HtmlHost for Page {
    type Node = usize;

    fn create(&mut self, value: HtmlNode) -> Result<usize, HtmlError> {
        self.nodes.push((value, Vec::new()));
        Ok(self.nodes.len() - 1)
    }

    fn set(&mut self, node: &usize, value: HtmlNode) -> Result<(), HtmlError> {
        let held = &mut self
            .nodes
            .get_mut(*node)
            .ok_or_else(|| HtmlError::Host("set a node it does not hold".into()))?
            .0;
        if made(held) != made(&value) {
            return Err(HtmlError::Host(format!("set {held:?} to {value:?}")));
        }
        *held = value;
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
                    .ok_or_else(|| HtmlError::Host("place under a node it does not hold".into()))?
                    .1
            }
            None => &mut self.roots,
        };
        let at = match before {
            Some(before) => siblings
                .iter()
                .position(|held| held == before)
                .ok_or_else(|| {
                    HtmlError::Host("place before a node not under that parent".into())
                })?,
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

type Drawing = session::Page<Page>;

/// What a page holds: its tree as text, and the command each of its
/// events posts, in document order.
fn held(drawing: &Drawing) -> Result<(String, Vec<Command>)> {
    let page = drawing.html.host();
    let mut bound = Vec::new();
    let text = page
        .roots
        .iter()
        .map(|root| page.html(*root, &mut bound))
        .collect();
    let posted = bound
        .iter()
        .map(|binding| {
            Ok(drawing.html.fired(&Fired {
                binding: binding.binding,
                data: vec![Datum::Text("read".into()); binding.reads.len()],
                command: None,
            })?)
        })
        .collect::<Result<_>>()?;
    Ok((text, posted))
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// The next frame of `live`, checked against a page drawn anew.
async fn frame(notebook: &mut Notebook, live: &mut Drawing) -> Result<Vec<Edit>> {
    let edits = notebook.frame(live).await?;
    let mut fresh = notebook.page(SELECT, Page::default()).await?;
    notebook.frame(&mut fresh).await?;
    assert_eq!(held(live)?, held(&fresh)?, "{edits:?}");
    Ok(edits)
}

const SELECT: &str = "(select (?p :z/view {:html ?view}))";

/// A page with three relations to items, and an item's text, notes and
/// the items under it.
const CLAIMS: &str = r#"
    (concept :z/title :the xyz.z/title :as text)
    (concept :z/open :the xyz.z/open :as entity)
    (concept :z/done :the xyz.z/done :as entity)
    (concept :z/late :the xyz.z/late :as entity)
    (concept :z/text :the xyz.z/text :as text)
    (concept :z/note :the xyz.z/note :as text)
    (concept :z/part :the xyz.z/part :as entity)
    (concept :z/view :the xyz.z/view :as {:html any})
    (concept :z/finish :the xyz.z/finish :as {:item entity})
    (concept :z/reopen :the xyz.z/reopen :as {:item entity :said text})
"#;

/// The view of the issue: two lists of one tag, whose text the lists
/// write themselves.
const PLAIN: &str = r#"
    (view/html (?p :z/view ?view)
      (?p :z/title _) (?p :z/open* ?a) (?p :z/done* ?b)
      (?view = [:main [:ul ... (distinct [:li {:of ?a} "open"])]
                      [:ol ... (distinct [:li {:of ?b} "done"])]]))"#;

/// Lists that differ in everything: the tag, the attributes, whether an
/// event is bound and what it posts, and the lists inside a row.
const UNLIKE: &str = r#"
    (view/html (?p :z/view ?view)
      (?p :z/title _)
      (?p :z/open* ?a) (?a :z/text ?at) (?a :z/note* ?n)
      (?p :z/done* ?b) (?b :z/text ?bt)
      (?p :z/late* ?c) (?c :z/note* ?m)
      (?view = [:main
        [:ul ... (distinct [:li {:title ?at :onclick (:z/finish! {:item ?a})} ?at
                     [:ul ... (distinct [:li ?n])]])]
        [:div ... (distinct [:p {:lang "en" :of ?b
                         :onclick (:z/reopen! {:item ?b :said .target.value})} "done " ?bt])]
        [:ol ... (distinct [:li {:of ?c} [:b "late"] [:ol ... (distinct [:i ?m])]])]]))"#;

/// A list inside a row, and one beside that row's list: an item goes from
/// one depth to another, and between the rows of one repeat.
const NESTED: &str = r#"
    (view/html (?p :z/view ?view)
      (?p :z/title _)
      (?p :z/open* ?a) (?a :z/part* ?q) (?a :z/late* ?r)
      (?p :z/done* ?b)
      (?view = [:main
        [:ul ... (distinct [:li {:of ?a}
                     [:ul ... (distinct [:li {:onclick (:z/finish! {:item ?q})} "part"])]
                     [:div ... (distinct [:p {:of ?r} "late"])]])]
        [:ol ... (distinct [:li {:of ?b} "done"])]]))"#;

/// The case of the issue: the item is drawn as the second list draws it,
/// and as nothing of the first.
#[dialog_common::test]
async fn it_draws_an_item_as_the_list_it_enters_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CLAIMS).await?;
    write(&mut notebook, PLAIN).await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :z/title "Home" :z/open* e:5))"#,
    )
    .await?;
    let mut live = notebook.page(SELECT, Page::default()).await?;
    frame(&mut notebook, &mut live).await?;
    assert_eq!(
        held(&live)?.0,
        r#"<main><ul><li of="e:5">open</li></ul><ol></ol></main>"#
    );
    write(
        &mut notebook,
        "(retract (page:1 :z/open* e:5)) (assert (page:1 :z/done* e:5))",
    )
    .await?;
    frame(&mut notebook, &mut live).await?;
    assert_eq!(
        held(&live)?.0,
        r#"<main><ul></ul><ol><li of="e:5">done</li></ol></main>"#
    );
    Ok(())
}

/// The first list's items finish, the second's reopen, the third's post
/// nothing: an item that goes through all three posts what the list it is
/// in says, and holds that list's tag, attributes and nested list.
#[dialog_common::test]
async fn it_gives_an_item_the_events_and_lists_of_the_list_it_enters() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CLAIMS).await?;
    write(&mut notebook, UNLIKE).await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :z/title "Home" :z/open* e:5))
           (assert (e:5 :z/text "Milk" :z/note* "two"))"#,
    )
    .await?;
    let mut live = notebook.page(SELECT, Page::default()).await?;
    frame(&mut notebook, &mut live).await?;
    let mut seen = Vec::new();
    for (from, to) in [
        ("open", "done"),
        ("done", "late"),
        ("late", "done"),
        ("done", "open"),
        ("open", "late"),
        ("late", "open"),
    ] {
        write(
            &mut notebook,
            &format!("(retract (page:1 :z/{from}* e:5)) (assert (page:1 :z/{to}* e:5))"),
        )
        .await?;
        frame(&mut notebook, &mut live).await?;
        let (_, posted) = held(&live)?;
        let names: Vec<String> = posted.into_iter().map(|command| command.name).collect();
        seen.push(names);
    }
    let expected: [Vec<String>; 6] = [
        vec!["z/reopen!".into()],
        vec![],
        vec!["z/reopen!".into()],
        vec!["z/finish!".into()],
        vec![],
        vec!["z/finish!".into()],
    ];
    assert_eq!(seen, expected);
    Ok(())
}

/// An event of a row of a list in a list posts a value that may be missing
/// where there is one, and is there without it where there is none, whether or
/// not the row shows the value too.
#[dialog_common::test]
async fn it_posts_a_value_that_may_be_missing_from_a_list_in_a_list() -> Result<()> {
    for (row, bare, noted) in [
        (
            "[:li {:onclick (:z/tell! {:item ?q :said (option ?s)})} \"part\"]",
            "<li onclick>part</li>",
            "<li onclick>part</li>",
        ),
        (
            "[:li {:onclick (:z/tell! {:item ?q :said (option ?s)})} \"part\" (option [:b ?s])]",
            "<li onclick>part</li>",
            "<li onclick>part<b>late</b></li>",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, CLAIMS).await?;
        write(
            &mut notebook,
            &format!(
                "(concept :z/tell :the xyz.z/tell :as {{:item entity :said (option text)}})
                 (view/html (?p :z/view ?view)
                   (?p :z/title _) (?p :z/open* ?a) (?a :z/part* ?q)
                   (?q :z/text (option ?s))
                   (?view = [:main ... (distinct [:ul {{:of ?a}} ... (distinct {row})])]))"
            ),
        )
        .await?;
        write(
            &mut notebook,
            r#"(assert (page:1 :z/title "Home" :z/open* e:1)) (assert (e:1 :z/part* e:5))"#,
        )
        .await?;
        let mut live = notebook.page(SELECT, Page::default()).await?;
        for (change, drawn, said) in [
            ("", bare, "(:z/tell! {:item e:5})"),
            (
                r#"(assert (e:5 :z/text "late"))"#,
                noted,
                r#"(:z/tell! {:item e:5 :said "late"})"#,
            ),
            (
                r#"(retract (e:5 :z/text "late"))"#,
                bare,
                "(:z/tell! {:item e:5})",
            ),
        ] {
            if !change.is_empty() {
                write(&mut notebook, change).await?;
            }
            frame(&mut notebook, &mut live).await?;
            let (html, posted) = held(&live)?;
            assert_eq!(html, format!("<main><ul of=\"e:1\">{drawn}</ul></main>"));
            let [command] = posted.as_slice() else {
                anyhow::bail!("one event: {posted:?}");
            };
            assert_eq!(command.text()?, said, "{change}");
        }
    }
    Ok(())
}

/// An item that goes between two rows of one repeat is one move, though a
/// list beside that repeat's holds the item all along: the node is kept.
#[dialog_common::test]
async fn it_moves_an_item_within_a_repeat_while_another_list_holds_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CLAIMS).await?;
    write(&mut notebook, NESTED).await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :z/title "Home" :z/open* e:1))
           (assert (page:1 :z/open* e:2))
           (assert (e:1 :z/part* e:5)) (assert (e:1 :z/late* e:5))"#,
    )
    .await?;
    let mut live = notebook.page(SELECT, Page::default()).await?;
    frame(&mut notebook, &mut live).await?;
    let made = live.html.host().nodes.len();
    write(
        &mut notebook,
        "(retract (e:1 :z/part* e:5)) (assert (e:2 :z/part* e:5))",
    )
    .await?;
    let edits = frame(&mut notebook, &mut live).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Move { .. }]),
        "one move: {edits:?}"
    );
    assert_eq!(live.html.host().nodes.len(), made, "nothing drawn again");
    Ok(())
}

/// Numbers in an order a seed decides.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

/// Items put into, taken out of and moved between the lists of each view,
/// several in one commit: after each, the live page is a fresh one.
#[dialog_common::test]
async fn it_holds_what_a_fresh_page_does_as_items_go_between_lists() -> Result<()> {
    const HOLDERS: [&str; 7] = [
        "page:1 :z/open*",
        "page:1 :z/done*",
        "page:1 :z/late*",
        "e:1 :z/part*",
        "e:2 :z/part*",
        "e:1 :z/late*",
        "e:2 :z/late*",
    ];
    for (view, source) in [PLAIN, UNLIKE, NESTED].into_iter().enumerate() {
        let mut random = Random(0x9e37_79b9 + view as u64);
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, CLAIMS).await?;
        write(&mut notebook, source).await?;
        write(
            &mut notebook,
            r#"(assert (page:1 :z/title "Home"))
               (assert (e:1 :z/text "one" :z/note* "a"))
               (assert (e:2 :z/text "two"))
               (assert (e:3 :z/text "three" :z/note* "b"))
               (assert (e:3 :z/note* "c"))
               (assert (e:4 :z/note* "d"))"#,
        )
        .await?;
        let mut live = notebook.page(SELECT, Page::default()).await?;
        frame(&mut notebook, &mut live).await?;
        // Which holder holds which item.
        let mut holds = [[false; 4]; HOLDERS.len()];
        for round in 0..60 {
            let mut document = String::new();
            let mut touched = Vec::new();
            for _ in 0..=random.below(3) {
                let item = random.below(4);
                let (from, to) = (random.below(HOLDERS.len()), random.below(HOLDERS.len()));
                if touched.contains(&(from, item)) || touched.contains(&(to, item)) {
                    continue;
                }
                touched.extend([(from, item), (to, item)]);
                if holds[from][item] {
                    document.push_str(&format!("(retract ({} e:{}))", HOLDERS[from], item + 1));
                    holds[from][item] = false;
                }
                if from != to && !holds[to][item] {
                    document.push_str(&format!("(assert ({} e:{}))", HOLDERS[to], item + 1));
                    holds[to][item] = true;
                }
            }
            if document.is_empty() {
                continue;
            }
            write(&mut notebook, &document).await?;
            frame(&mut notebook, &mut live)
                .await
                .with_context(|| format!("view {view}, round {round}: {document}"))?;
        }
    }
    Ok(())
}
