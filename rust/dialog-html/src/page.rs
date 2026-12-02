//! The page's side of the wire (`page`): the applier of [`WireOp`]s that
//! a view kept elsewhere sends, built from [`BrowserHost`], so the page
//! keeps the host's rules (what it sets of a control, what a move gives
//! back, what an event reads) by running the same code.
//!
//! From JavaScript:
//!
//! ```js
//! const page = new Page(root, (fired) => worker.postMessage(fired));
//! worker.onmessage = (message) => page.apply(message.data);
//! ```
//!
//! `apply` takes a JSON array of ops and applies them in order; a stream
//! whose `Begin` names another version of the contract is refused whole.
//! Each event that fires is given to the callback as one `Fired`, JSON.

use std::collections::BTreeMap;

use wasm_bindgen::JsValue;
use wasm_bindgen::prelude::wasm_bindgen;
use web_sys::{Element, Node};

use super::wire::{VERSION, WireOp};
use super::{BrowserHost, HtmlError, HtmlHost};

/// A page that draws a view kept elsewhere.
#[wasm_bindgen]
pub struct Page {
    host: BrowserHost,
    nodes: BTreeMap<u32, Node>,
}

fn refused(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

/// What the page says of an error. Not `HtmlError`'s `Display`: that
/// reaches the mount's errors, which format a row's values, and with
/// them the corpus, none of which a page applies.
fn said(error: HtmlError) -> JsValue {
    JsValue::from_str(&match error {
        HtmlError::Dom(said) => format!("the page refused: {said}"),
        HtmlError::Host(said) => format!("the host cannot: {said}"),
        HtmlError::Detached => "a node is no longer under the root".into(),
        _ => "the stream does not apply to this page".into(),
    })
}

#[wasm_bindgen]
impl Page {
    /// Draw under `root`, which must be empty; give each event that fires
    /// to `post`, as JSON.
    #[wasm_bindgen(constructor)]
    pub fn new(root: Element, post: js_sys::Function) -> Result<Page, JsValue> {
        let host = BrowserHost::sending(root, move |fired| {
            if let Ok(said) = serde_json::to_string(&fired) {
                // A callback that throws loses that one event, and no more.
                let _ = post.call1(&JsValue::NULL, &JsValue::from_str(&said));
            }
        })
        .map_err(said)?;
        Ok(Page {
            host,
            nodes: BTreeMap::new(),
        })
    }

    /// Apply a JSON array of ops, in order.
    pub fn apply(&mut self, ops: &str) -> Result<(), JsValue> {
        let ops: Vec<WireOp> = serde_json::from_str(ops).map_err(refused)?;
        if let Some(WireOp::Begin { version }) = ops.first()
            && *version != VERSION
        {
            return Err(refused(format!(
                "a stream in version {version}, and this page applies {VERSION}"
            )));
        }
        for op in ops {
            self.one(op).map_err(said)?;
        }
        Ok(())
    }
}

impl Page {
    fn node(&self, id: u32) -> Result<&Node, HtmlError> {
        self.nodes
            .get(&id)
            .ok_or_else(|| HtmlError::Host(format!("no node {id}")))
    }

    fn one(&mut self, op: WireOp) -> Result<(), HtmlError> {
        match op {
            WireOp::Begin { .. } => {
                self.nodes.clear();
                let root = self.host.root().clone();
                while let Some(child) = root.first_child() {
                    root.remove_child(&child)
                        .map_err(|error| HtmlError::Dom(format!("{error:?}")))?;
                }
            }
            WireOp::Create { id, node } => {
                let made = self.host.create(node)?;
                self.nodes.insert(id, made);
            }
            WireOp::Set { id, node } => {
                let at = self.node(id)?.clone();
                self.host.set(&at, node)?;
            }
            WireOp::Place { id, parent, before } => {
                let at = self.node(id)?.clone();
                let parent = parent.map(|id| self.node(id).cloned()).transpose()?;
                let before = before.map(|id| self.node(id).cloned()).transpose()?;
                self.host.place(&at, parent.as_ref(), before.as_ref())?;
            }
            WireOp::Remove { id, dropped } => {
                let at = self.node(id)?.clone();
                self.host.remove(&at)?;
                for id in dropped {
                    self.nodes.remove(&id);
                }
            }
        }
        Ok(())
    }
}
