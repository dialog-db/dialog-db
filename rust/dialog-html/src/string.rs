//! A view drawn once, as HTML text: the mount's edits of a first frame
//! applied by [`HtmlMount`] to a host that keeps a tree and writes it
//! out, so a view rendered once is checked by the policy and has its URLs
//! encoded as a view kept on a page does.

use dialog_notation::view::mount::{Frame, Mount};
use dialog_notation::view::places::Places;

use super::{HtmlError, HtmlHost, HtmlMount, HtmlNode, policy};

/// A host that keeps a tree, each node's children in order, and writes
/// it as HTML text: every text and attribute value escaped, a void
/// element (`br`, `img`, `input`) with no end tag, and events left out,
/// since text holds no listener.
#[derive(Debug, Default)]
pub struct StringHost {
    nodes: Vec<(HtmlNode, Vec<usize>)>,
    roots: Vec<usize>,
}

impl StringHost {
    fn detach(&mut self, node: usize) {
        self.roots.retain(|held| *held != node);
        for (_, children) in &mut self.nodes {
            children.retain(|held| *held != node);
        }
    }

    fn write(&self, node: usize, into: &mut String) {
        let Some((value, children)) = self.nodes.get(node) else {
            return;
        };
        match value {
            HtmlNode::Text(text) => escape(text, into),
            HtmlNode::Element {
                tag,
                namespace,
                attributes,
                ..
            } => {
                into.push('<');
                into.push_str(tag);
                for (name, value) in attributes {
                    let Some(value) = value else {
                        continue;
                    };
                    into.push(' ');
                    into.push_str(name);
                    into.push_str("=\"");
                    escape(value, into);
                    into.push('"');
                }
                into.push('>');
                // A void element has no end tag, and holds nothing: the
                // policy refuses one written holding something. Only an
                // HTML element is void: in SVG every element ends.
                if *namespace == crate::Namespace::Html && policy::void(tag) {
                    return;
                }
                for child in children {
                    self.write(*child, into);
                }
                into.push_str("</");
                into.push_str(tag);
                into.push('>');
            }
        }
    }

    /// The tree as HTML text, its roots one after another.
    pub fn html(&self) -> String {
        let mut html = String::new();
        for root in &self.roots {
            self.write(*root, &mut html);
        }
        html
    }
}

/// `text` with every character that means something to HTML escaped.
fn escape(text: &str, into: &mut String) {
    for character in text.chars() {
        match character {
            '&' => into.push_str("&amp;"),
            '<' => into.push_str("&lt;"),
            '>' => into.push_str("&gt;"),
            '"' => into.push_str("&quot;"),
            '\'' => into.push_str("&#39;"),
            other => into.push(other),
        }
    }
}

impl HtmlHost for StringHost {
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

/// A view drawn once as HTML text, from its places and a first frame,
/// `Live::once`'s: every chain's snapshot, mounted and drawn under the
/// `ui` policy with each URL's values encoded, as a page draws it.
pub fn render(places: Places, frame: Frame) -> Result<String, HtmlError> {
    let mut mount = Mount::new(places.chains().to_vec())?;
    let edits = mount.apply(frame)?;
    let mut html = HtmlMount::new(StringHost::default(), places)?;
    html.apply(&edits)?;
    Ok(html.host().html())
}
