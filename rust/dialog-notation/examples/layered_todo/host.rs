//! A host for a notebook whose page is its views: it keeps every view a
//! document selects standing on a stack, draws each row's markup with
//! `dialog-html` on its wire host, and turns a `Fired` the page sends
//! back into the send the handler holds. It knows the document only as
//! text, and nothing of what the views show.
//!
//! The example's server (`main.rs`) and the tests that drive the todo
//! notebook (`tests/layered_todo.rs`) share it, so the tests go through
//! the same path a page does.

use anyhow::{Context, Result, anyhow, bail};
use dialog_html::markup::Markup;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Fired, HtmlNode};
use dialog_notation::apply::Writer;
use dialog_notation::phase::handler;
use dialog_notation::{Analyzer, Checked, Query, Step, Syntax, check, stage};
use dialog_query::ConceptQuery;
use dialog_repository::{Branch, Stack, Subscription};

/// What a page is given: the ops that draw it, under the generation a
/// `Fired` from it must name.
#[derive(Debug, Clone)]
pub struct Frame {
    /// The drawing this frame belongs to. A `Fired` names it, so an
    /// event from a page drawn before is not taken for one of now.
    pub generation: u64,
    /// The ops that draw the page from nothing, starting with `Begin`.
    pub ops: Vec<WireOp>,
}

/// A notebook kept on a stack, and its page as last drawn.
pub struct Host {
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
    views: Vec<(Query, Subscription<ConceptQuery>)>,
    markup: Markup<WireHost>,
    frame: Frame,
}

/// `text` checked by `analyzer`, refused whole on its first refusal.
fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("{}", refused.message);
    }
    Ok(checked)
}

/// The markup a row of a view holds: its record's `:html`.
pub fn markup_of(row: &Syntax) -> Result<Syntax> {
    let operand = row.operand().context("a view's row is applied")?;
    operand
        .terms
        .values()
        .find_map(|record| match record {
            Syntax::Map(entries) => entries.iter().find_map(|(key, value)| {
                (key == &Syntax::Reference("html".into())).then(|| value.clone())
            }),
            _ => None,
        })
        .ok_or_else(|| anyhow!("{row} holds no :html"))
}

impl Host {
    /// A host of `document` on `branch`. With `install`, the branch is
    /// given the document first: its claims, rules and data written to
    /// it. Without, the branch holds it already, from an earlier run, and
    /// the document is only read, for what it declares and the views it
    /// selects: nothing is written.
    pub async fn open<E: Writer>(
        branch: Branch,
        document: &str,
        install: bool,
        env: &E,
    ) -> Result<Self> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = checked(&mut analyzer, document)?;
        if install {
            dialog_notation::apply(&branch, &checked, env).await?;
        }
        let stack = branch.stack().perform(env).await?;
        let views = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Query(query) => {
                    let mut view = stack.subscription(query.select.clone());
                    if let Some(rule) = &query.rule {
                        view = view.with(rule);
                    }
                    Some(((**query).clone(), view))
                }
                _ => None,
            })
            .collect();
        let mut host = Host {
            branch,
            stack,
            analyzer,
            views,
            markup: Markup::new(WireHost::new()),
            frame: Frame {
                generation: 0,
                ops: Vec::new(),
            },
        };
        host.redraw(env).await?;
        Ok(host)
    }

    /// The page as last drawn.
    pub fn frame(&self) -> &Frame {
        &self.frame
    }

    /// Poll every view, and draw the page again from its rows: a new
    /// generation, whose ops start with `Begin`.
    pub async fn redraw<E: Writer>(&mut self, env: &E) -> Result<()> {
        let mut rows = Vec::new();
        for (query, view) in &mut self.views {
            view.poll(env).await?;
            for conclusion in view.results() {
                rows.push(query.row(conclusion)?);
            }
        }
        let mut markup = Markup::new(WireHost::new());
        for row in &rows {
            markup.draw(&markup_of(row)?)?;
        }
        self.frame = Frame {
            generation: self.frame.generation + 1,
            ops: markup.host_mut().take(),
        };
        self.markup = markup;
        Ok(())
    }

    /// Stage `text`, notation, through the stack, commit it, and draw the
    /// page again.
    pub async fn send<E: Writer>(&mut self, text: &str, env: &E) -> Result<()> {
        let checked = checked(&mut self.analyzer, text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, env).await?;
        transaction
            .commit()
            .publish()
            .perform(env)
            .await
            .with_context(|| format!("committing {text}"))?;
        self.branch.refresh(env).await?;
        self.redraw(env).await
    }

    /// Every row the selects of `text` answer through the stack, as
    /// text, sorted.
    pub async fn rows<E: Writer>(&mut self, text: &str, env: &E) -> Result<Vec<String>> {
        let checked = checked(&mut self.analyzer, text)?;
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, env)
            .await
            .forms
        {
            if let dialog_notation::Answer::Rows(answered) = form.answered? {
                rows.extend(answered.iter().map(ToString::to_string));
            }
        }
        rows.sort();
        Ok(rows)
    }

    /// The send the handler of `fired` holds, as notation: refused where
    /// the page was drawn in another generation, where the binding is
    /// unknown, or where the handler was changed after its rule built it.
    pub fn handler(&self, generation: u64, fired: &Fired) -> Result<String> {
        if generation != self.frame.generation {
            bail!(
                "the page was drawn in generation {generation}, and is now in {}",
                self.frame.generation
            );
        }
        let fact = self.markup.fired(fired)?;
        Ok(handler::send(&fact)?.form().to_string())
    }

    /// Send what the handler of `fired` holds, and draw the page again.
    pub async fn fire<E: Writer>(&mut self, generation: u64, fired: &Fired, env: &E) -> Result<()> {
        let send = self.handler(generation, fired)?;
        self.send(&send, env).await
    }
}

/// An element of a drawn page: its attributes and events, and the
/// text directly under it, in order.
#[derive(Debug, Clone)]
pub struct Drawn {
    /// Each attribute and its value, `None` where it is not there.
    pub attributes: Vec<(String, Option<String>)>,
    /// The ids of its event bindings, with each event's kind.
    pub events: Vec<(String, u32)>,
    /// The text of every text node under it, in order.
    pub text: String,
}

impl Drawn {
    /// The value of attribute `name`.
    pub fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(held, _)| held == name)
            .and_then(|(_, value)| value.as_deref())
    }
}

/// Every element `ops` create, in the order created, with the text under
/// each, as a page applying them would hold it.
pub fn elements(ops: &[WireOp]) -> Vec<Drawn> {
    use std::collections::BTreeMap;
    let mut nodes: BTreeMap<u32, HtmlNode> = BTreeMap::new();
    let mut children: BTreeMap<Option<u32>, Vec<u32>> = BTreeMap::new();
    let mut order = Vec::new();
    for op in ops {
        match op {
            WireOp::Create { id, node } => {
                nodes.insert(*id, node.clone());
                order.push(*id);
            }
            WireOp::Place { id, parent, .. } => children.entry(*parent).or_default().push(*id),
            _ => {}
        }
    }
    fn text(
        id: u32,
        nodes: &BTreeMap<u32, HtmlNode>,
        children: &BTreeMap<Option<u32>, Vec<u32>>,
        into: &mut String,
    ) {
        match nodes.get(&id) {
            Some(HtmlNode::Text(said)) => into.push_str(said),
            _ => {
                for child in children.get(&Some(id)).into_iter().flatten() {
                    text(*child, nodes, children, into);
                }
            }
        }
    }
    order
        .into_iter()
        .filter_map(|id| match nodes.get(&id) {
            Some(HtmlNode::Element {
                attributes, events, ..
            }) => {
                let mut said = String::new();
                text(id, &nodes, &children, &mut said);
                Some(Drawn {
                    attributes: attributes.clone(),
                    events: events
                        .iter()
                        .map(|event| (event.kind.clone(), event.binding))
                        .collect(),
                    text: said,
                })
            }
            _ => None,
        })
        .collect()
}
