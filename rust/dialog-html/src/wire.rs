//! A host that says what it does as ops, for a view kept in one place
//! (a worker) and drawn in another (a page).
//!
//! [`WireHost`] is an [`HtmlHost`] whose nodes are numbers. Each thing
//! [`HtmlMount`](crate::HtmlMount) asks of it is recorded as a
//! [`WireOp`], which [`WireHost::take`] hands out to be sent, serialized
//! with serde. The page applies them in order to its own tree.
//!
//! # The contract a page's applier keeps
//!
//! Its version is [`VERSION`]. A stream starts with [`WireOp::Begin`],
//! and an applier that does not know the version it names refuses the
//! stream whole, applying none of it: an applier built for another
//! contract never guesses.
//!
//! - **`Begin { version }`**: forget every node, and empty the mount
//!   root. An applier may keep a node that stands there for one the ops
//!   that follow draw: of the same row, in the same place in it, an
//!   element of the same tag, namespace and attribute names, with the same
//!   `id`, `name` and `type`, and with events that post the same. It gives
//!   the node its new `id` and events, and what differs as a `Set` would,
//!   but a control whose event still waits keeps what it holds. One whose
//!   event isn't known to have done anything by then is given what the
//!   stream draws it with,
//!   unless somebody typed after it, or its text may not have been saved:
//!   that text stays, and is marked.
//! - **`Create { id, node, row }`**: make a detached node under `id`. `row`,
//!   on the outermost node of each row, says which row under the one above it
//!   this is, alike in every stream of one view: two rows may be drawn the
//!   same, and nothing somebody typed for one may be kept for another. It
//!   means nothing else, and an applier that keeps nothing over a `Begin`
//!   ignores it. A text node's text is set as text; an element is made by
//!   its tag, in the SVG namespace where its `namespace` is `Svg`
//!   (`createElementNS`) and as a page's own element otherwise, each
//!   attribute with a value set with `setAttribute`, never written as
//!   markup, one with none (`null`) left out, and each of its `events`
//!   attached as below.
//! - **`Set { id, node }`**: give the node `id` new content: a text its
//!   text; an element its attributes, each set where it has a value and
//!   removed where it has none, and its events, the listeners it had
//!   taken off first. It lists the attribute names its `Create` did, also
//!   those that did not change: one whose value is what the `Create` or
//!   the `Set` before said is not written, since a script of the page may
//!   have changed it, and that stays until the host says another value.
//!   Only a control's `value`, `checked` and `selected` are written each
//!   time. Touch no attribute that is not listed: it was set by the
//!   element or the page and is theirs. Its tag never changes, and its
//!   children are not touched.
//! - Of a form control that is not focused, nor in a focused one: the
//!   `value` property of an input, a text area or a select is set to its
//!   `value`, an input's `checked` property to whether `checked` has a
//!   value, and an option's `selected` property to whether `selected` has
//!   one, since once someone has typed, ticked or chosen, the attribute no
//!   longer drives what they see. The first `Set` of an element after
//!   one of its events was sent is the host's answer to it, and sets
//!   these properties focused or not, while the control still holds what
//!   it held when the event fired: a host answers an event that changed
//!   nothing the element shows with a `Set` of it as the data draws it,
//!   so what was ticked is put back, and what was typed after the event
//!   stays. A `Set` of text that an event sent waits until the event is
//!   answered. A refused text stays in its field, marked `data-unsaved`,
//!   whatever the data says by then, until it is sent again; so does each
//!   text field of a form that a refused event of the form read. The
//!   event is forgotten once its answer was applied, whether or not it
//!   set the element (the promise the page's `fire` gives back settles),
//!   so no later `Set` is taken for its answer.
//! - **`Place { id, parent, before }`**: put the node `id` under
//!   `parent`, or under the mount root where it is `None`, before the
//!   node `before`, or last where it is `None`. A node already placed is
//!   moved, keeping what it holds and what a person is doing in it: the
//!   focus, a selection, how far a text area is scrolled. It is moved without
//!   leaving the page where the page can (`moveBefore`). One that stands
//!   there already is not touched.
//! - **`Remove { id, dropped }`**: take the node `id` out of the page,
//!   with everything under it, and forget each id of `dropped`, `id` and
//!   every node under it.
//!
//! An event is a [`Binding`](crate::Binding): a listener of its `kind`
//! that, when it fires, reads each of its `reads` off the event, in
//! order, and sends back one [`Fired`](crate::Fired) with the binding's
//! id and what it read: a string, a finite number or a boolean as it is,
//! `undefined` or `null` as `Absent`, anything else, a number that is not
//! finite included, as `Unreadable`. It
//! calls `preventDefault` and `stopPropagation` where the binding says.
//! A binding's id is of the stream it was given in, and the next stream
//! gives the same ids to others: an event is sent as one of the stream it
//! was fired under, however long it waited, and never by its id to
//! another. It also sends back the binding's `command`, a digest of what it
//! posts. A host that is told an event of a stream before its own, as one
//! that started after a browser stopped the last, takes it where a binding
//! of its own posts exactly that
//! ([`HtmlMount::posting`](crate::HtmlMount::posting)), and refuses it
//! otherwise. An event that was sent once is never sent again, answered or
//! not: it may have been done. Until the page hears from a host again, it
//! doesn't show that, so an event that posts the same and reads nothing the
//! person entered is sent without its `command`, for another stream to
//! refuse: `move up` would be done twice. While an event waits, its control
//! keeps what it holds, over a new stream too. A page that is going sends
//! what waits at once and says that it is going. It is behind by what it
//! sent itself and can't be told the rest, so a host takes those events by
//! what they post.
//! A `Set` gives an element's bindings again: take the listeners it had
//! off first. A binding's id stays the same while its element is drawn,
//! and ends with it. The page is given no command, no field name and no
//! row value through an event; where the view is kept, the command is
//! built from the binding ([`HtmlMount::fired`](crate::HtmlMount::fired)).
//!
//! What each read is:
//! - `Target(p)` and `Current(p)`: the `value` or `checked` of
//!   `event.target` or `event.currentTarget`;
//! - `Key`: `event.key`; `Time`: `event.timeStamp`;
//! - `Submitter`: `event.submitter.value`;
//! - `Control(name)`: `event.currentTarget.elements[name].value`;
//! - `Detail(steps)`: `event.detail`, then each step's property of it.
//!
//! The page evaluates nothing: no attribute, text or field is run as
//! code, and no markup is parsed.
//!
//! What a page receives has been checked already: every attribute was
//! read under the `ui` policy where the view was defined, and every value
//! written into a URL was encoded where the row was drawn. The applier
//! sets what it is given, as given.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use dialog_notation::view::mount::RowKey;

use super::event::digest;
use super::{HtmlError, HtmlHost, HtmlNode};

/// The version of the contract a stream is in: what [`WireOp::Begin`]
/// names. Version 2 gives an attribute no value where it is not there,
/// to be removed by a `Set`; a boolean in an `aria-` or `data-`
/// attribute crosses as the text `true` or `false`. Version 3 gives an
/// element's events as bindings, an id and what to read, and the page
/// sends back what it read as a [`Fired`](crate::Fired). Version 4 says
/// in each binding whether the page sends its event back at all,
/// `posts`: a handler that only prevents the default, `{:prevent-default
/// true}` on `dragover`, posts nothing, which a version 3 applier would
/// not read, and would send back every such event. Version 5 says of each
/// element the namespace it is made in, `namespace`: SVG's for an SVG
/// drawing's elements, which a version 4 applier would make as HTML
/// elements that draw nothing.
pub const VERSION: u32 = 5;

/// A page's applier of this contract, in JavaScript, for an embedder to
/// serve as a module: `mount(root, fire)` gives an applier whose
/// `apply(ops)` applies a stream of ops, as serde writes them in JSON,
/// to `root`, and which calls `fire` with each [`Fired`](crate::Fired),
/// `{binding, data, command}`, a bound event sends back. It keeps the contract
/// above and nothing else: it knows no view, command or row value, and
/// evaluates nothing it is given.
///
/// It also gives `connect(root, transport, said)`: a page kept from a
/// host's stream, which applies the ops after where it stands and sends
/// every request one at a time, each from where the answer to the one
/// before left it, so two events fired in one turn never reach the host
/// from one place in the stream.
pub const APPLIER: &str = include_str!("applier.js");

/// A stream's nonce as it crosses to a page and back, for a field of
/// it, `#[serde(with = "dialog_html::wire::nonce")]`: decimal text, so a
/// page holds it exactly. A JSON number is a double in a page, exact only
/// up to 2^53, and a nonce drawn from the clock in nanoseconds is past
/// that: the page would send back a nonce of another stream. Read back
/// from text, or from a number a page can hold exactly.
pub mod nonce {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    /// The largest whole number a page holds exactly, 2^53.
    pub const EXACT: u64 = 1 << 53;

    /// `nonce` as decimal text.
    pub fn serialize<S: Serializer>(nonce: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&nonce.to_string())
    }

    /// A nonce written as decimal text, or as a number no larger than
    /// [`EXACT`]: one past it may already be another nonce.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Written {
            Text(String),
            Number(u64),
        }
        match Written::deserialize(deserializer)? {
            Written::Text(text) => text
                .parse()
                .map_err(|_| D::Error::custom(format!("{text:?} is no nonce"))),
            Written::Number(number) if number <= EXACT => Ok(number),
            Written::Number(number) => Err(D::Error::custom(format!(
                "{number} is past what a page holds exactly: a nonce crosses as text"
            ))),
        }
    }
}

/// One thing a page does to its tree: see the module docs for each.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WireOp {
    /// Forget every node, empty the mount root; the stream is in this
    /// version of the contract.
    Begin {
        /// The contract's version, [`VERSION`].
        version: u32,
    },
    /// Make a detached node.
    Create {
        /// Its id.
        id: u32,
        /// What it is.
        node: HtmlNode,
        /// Of the outermost node of a row, which row it is: a digest of
        /// its repeat's chain and its key, the same from every host of the
        /// view. It holds no value, though a short key could be guessed
        /// from it. None of a node within a row.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        row: Option<String>,
    },
    /// Give a node new content, not its children.
    Set {
        /// Its id.
        id: u32,
        /// What it is now.
        node: HtmlNode,
    },
    /// Put a node under a parent, before a sibling.
    Place {
        /// Its id.
        id: u32,
        /// The parent; the mount root where `None`.
        parent: Option<u32>,
        /// The sibling it stands before; last where `None`.
        before: Option<u32>,
    },
    /// Take a node out with everything under it.
    Remove {
        /// Its id.
        id: u32,
        /// Every id to forget: `id`'s and each node's under it.
        dropped: Vec<u32>,
    },
}

/// A host whose nodes are numbers and whose operations are ops to send.
#[derive(Debug)]
pub struct WireHost {
    next: u32,
    /// Each node's children, in order; the mount root's under `None`.
    children: BTreeMap<Option<u32>, Vec<u32>>,
    /// Each placed node's parent.
    parents: BTreeMap<u32, Option<u32>>,
    ops: Vec<WireOp>,
}

impl Default for WireHost {
    fn default() -> Self {
        Self::new()
    }
}

impl WireHost {
    /// A host whose first op begins the stream, in [`VERSION`].
    pub fn new() -> Self {
        Self {
            next: 0,
            children: BTreeMap::new(),
            parents: BTreeMap::new(),
            ops: vec![WireOp::Begin { version: VERSION }],
        }
    }

    /// The ops recorded since the last take, in order.
    pub fn take(&mut self) -> Vec<WireOp> {
        std::mem::take(&mut self.ops)
    }

    fn detach(&mut self, id: u32) {
        if let Some(parent) = self.parents.remove(&id)
            && let Some(siblings) = self.children.get_mut(&parent)
        {
            siblings.retain(|held| *held != id);
        }
    }

    /// `id` and every node under it.
    fn subtree(&self, id: u32) -> Vec<u32> {
        let mut found = vec![id];
        let mut at = 0;
        while let Some(node) = found.get(at).copied() {
            if let Some(children) = self.children.get(&Some(node)) {
                found.extend(children);
            }
            at += 1;
        }
        found
    }
}

impl HtmlHost for WireHost {
    type Node = u32;

    fn create(&mut self, value: HtmlNode) -> Result<u32, HtmlError> {
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| HtmlError::Host("number a node past u32::MAX".into()))?;
        self.ops.push(WireOp::Create {
            id,
            node: value,
            row: None,
        });
        Ok(id)
    }

    fn create_row(&mut self, value: HtmlNode, chain: &str, key: &RowKey) -> Result<u32, HtmlError> {
        let id = self.create(value)?;
        if let Some(WireOp::Create { row, .. }) = self.ops.last_mut() {
            *row = Some(digest([chain.as_bytes(), key.bytes()]));
        }
        Ok(id)
    }

    fn set(&mut self, node: &u32, value: HtmlNode) -> Result<(), HtmlError> {
        self.ops.push(WireOp::Set {
            id: *node,
            node: value,
        });
        Ok(())
    }

    fn place(
        &mut self,
        node: &u32,
        parent: Option<&u32>,
        before: Option<&u32>,
    ) -> Result<(), HtmlError> {
        self.detach(*node);
        let siblings = self.children.entry(parent.copied()).or_default();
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
        self.parents.insert(*node, parent.copied());
        self.ops.push(WireOp::Place {
            id: *node,
            parent: parent.copied(),
            before: before.copied(),
        });
        Ok(())
    }

    fn remove(&mut self, node: &u32) -> Result<(), HtmlError> {
        let dropped = self.subtree(*node);
        self.detach(*node);
        for id in &dropped {
            self.children.remove(&Some(*id));
            self.parents.remove(id);
        }
        self.ops.push(WireOp::Remove { id: *node, dropped });
        Ok(())
    }
}
