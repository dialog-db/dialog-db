//! A producer and mount adapter for HTML over generic tree edits.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use dialog_corpus::Value;
use dialog_repository::{Segment, TreeEdit, TreeId, TreePosition};

use crate::edits::EditedTree;

use super::plan::Plan;
use super::{Address, Content, Given, Patch, Posted, Shown, Slot};
use crate::{Error, data};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use browser::BrowserHost;

/// The local payload of an HTML node. Children are edited separately.
#[derive(Clone, Debug, PartialEq)]
pub enum HtmlNode {
    /// A text node.
    Text(String),
    /// An element with its attributes and command listeners.
    Element {
        /// HTML tag name.
        tag: String,
        /// HTML attributes.
        attributes: Vec<(String, String)>,
        /// Notation command bindings on the element.
        events: Vec<Posted>,
    },
}

fn invalid() -> Error {
    Error::Refused("invalid HTML edit payload".into())
}

fn list(value: Value) -> Result<Vec<Value>, Error> {
    data::items(&value)?.ok_or_else(invalid)
}

fn text(value: Value) -> Result<String, Error> {
    String::try_from(value).map_err(|_| invalid())
}

fn array<const N: usize>(value: Value) -> Result<[Value; N], Error> {
    list(value)?.try_into().map_err(|_| invalid())
}

impl HtmlNode {
    fn encode(&self) -> Result<Value, Error> {
        match self {
            Self::Text(text) => Ok(data::text(text)),
            Self::Element {
                tag,
                attributes,
                events,
            } => {
                let attributes = data::list(
                    attributes
                        .iter()
                        .map(|(key, value)| data::list([data::text(key), data::text(value)]))
                        .collect::<Result<Vec<_>, _>>()?,
                )?;
                let events = data::list(
                    events
                        .iter()
                        .map(|event| {
                            let fields = data::list(
                                event
                                    .fields
                                    .iter()
                                    .map(|(key, given)| {
                                        let (kind, value) = match given {
                                            Given::Value(value) => ("value", value.clone()),
                                            Given::Written(text) => ("written", data::text(text)),
                                            Given::Path(path) => {
                                                ("path", data::list(path.iter().map(data::text))?)
                                            }
                                        };
                                        data::list([data::text(key), data::text(kind), value])
                                    })
                                    .collect::<Result<Vec<_>, Error>>()?,
                            )?;
                            data::list([
                                data::text(&event.kind),
                                data::text(&event.command),
                                fields,
                            ])
                        })
                        .collect::<Result<Vec<_>, Error>>()?,
                )?;
                data::list([data::text(tag), attributes, events])
            }
        }
    }

    /// Decode the local payload sent by a watched HTML view.
    pub fn decode(value: Value) -> Result<Self, Error> {
        if let Value::String(text) = value {
            return Ok(Self::Text(text));
        }
        let [tag, attributes, events] = array(value)?;
        let attributes = list(attributes)?
            .into_iter()
            .map(|pair| {
                let [key, value] = array(pair)?;
                Ok((text(key)?, text(value)?))
            })
            .collect::<Result<_, Error>>()?;
        let events = list(events)?
            .into_iter()
            .map(|event| {
                let [kind, command, fields] = array(event)?;
                let fields = list(fields)?
                    .into_iter()
                    .map(|field| {
                        let [key, kind, value] = array(field)?;
                        let given = match text(kind)?.as_str() {
                            "value" => Given::Value(value),
                            "written" => Given::Written(text(value)?),
                            "path" => Given::Path(
                                list(value)?
                                    .into_iter()
                                    .map(text)
                                    .collect::<Result<_, _>>()?,
                            ),
                            _ => return Err(invalid()),
                        };
                        Ok((text(key)?, given))
                    })
                    .collect::<Result<_, Error>>()?;
                Ok(Posted {
                    kind: text(kind)?,
                    command: text(command)?,
                    fields,
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self::Element {
            tag: text(tag)?,
            attributes,
            events,
        })
    }
}

type Children = BTreeMap<usize, Vec<TreeId>>;
/// An instance that is an entity: its template path and its key.
type Entity = (Vec<usize>, Vec<Value>);

/// The segment an instance's slot and key make of its path.
fn instance(slot: usize, key: &[Value]) -> Segment {
    let mut bytes = Vec::new();
    for value in key {
        let value = value.identity_key();
        bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&value);
    }
    Segment {
        label: slot.to_string(),
        key: Some(bytes),
    }
}

/// The path of the instance at `address`: the view's own address of it.
fn path(address: &Address) -> Option<TreeId> {
    let mut path: Option<TreeId> = None;
    for (slot, key) in address {
        path = Some(instance(*slot, key).under(path.as_deref()));
    }
    path
}

/// The path of the text in `slot` of the element at `parent`.
fn text_path(parent: &TreeId, slot: usize) -> TreeId {
    Segment {
        label: slot.to_string(),
        key: None,
    }
    .under(Some(parent))
}

fn child_address(parent: &Address, slot: usize, shown: &Shown) -> Address {
    let mut address = parent.clone();
    address.push((slot, shown.key.clone()));
    address
}

struct Held {
    parent: Option<TreeId>,
    slot: usize,
    /// The instance's key; a text has none.
    key: Option<Vec<Value>>,
    entity: Option<Entity>,
    value: HtmlNode,
    children: Children,
}

/// Converts incremental view patches into DOM-independent edit frames.
/// Each node is named by its path in the view, so two watches of one
/// view over the same facts name every node alike.
#[derive(Default)]
pub struct HtmlEdits {
    nodes: HashMap<TreeId, Held>,
    roots: Children,
    entity_paths: BTreeSet<Vec<usize>>,
    entities: HashMap<Entity, BTreeSet<TreeId>>,
}

impl HtmlEdits {
    pub(crate) fn with_plan(plan: &Plan) -> Self {
        Self {
            entity_paths: plan.entity_paths.clone(),
            ..Self::default()
        }
    }

    /// Translate a batch emitted by a notation view initialized against
    /// an empty tree. After an error, start over with a new watch.
    pub fn edits(&mut self, patches: &[Patch]) -> Result<Vec<TreeEdit<Value>>, Error> {
        let hints = self.hints(patches)?;
        let carried: HashSet<&TreeId> = hints.values().collect();
        let mut edits = Vec::new();
        // The plan gives insertions their final sibling ranks. Detach
        // departures first so none of them can be an insertion anchor.
        for patch in patches {
            if let Patch::Remove { at } = patch {
                let id = path(at).ok_or_else(invalid)?;
                self.detach(&id)?;
                if !carried.contains(&id) {
                    self.remove(id, &mut edits);
                }
            }
        }
        for patch in patches {
            match patch {
                Patch::Insert {
                    parent,
                    slot,
                    index,
                    instance,
                } => {
                    let id = path(parent);
                    if let Some(id) = &id
                        && !self.nodes.contains_key(id)
                    {
                        return Err(invalid());
                    }
                    let address = child_address(parent, *slot, instance);
                    self.shown(id, address, *index, instance, &hints, &mut edits)?;
                }
                Patch::Remove { .. } => {}
                Patch::SetText { at, slot, text } => {
                    let id = text_path(&path(at).ok_or_else(invalid)?, *slot);
                    self.nodes.get_mut(&id).ok_or_else(invalid)?.value =
                        HtmlNode::Text(text.clone());
                    edits.push(TreeEdit::Set {
                        id,
                        value: data::text(text),
                    });
                }
                Patch::SetAttribute { at, name, value } => {
                    self.change(at, &mut edits, |attributes, _| {
                        let (_, old) = attributes
                            .iter_mut()
                            .find(|(key, _)| key == name)
                            .ok_or_else(invalid)?;
                        old.clone_from(value);
                        Ok(())
                    })?;
                }
                Patch::SetEvent { at, index, event } => {
                    self.change(at, &mut edits, |_, events| {
                        events
                            .get_mut(*index)
                            .ok_or_else(invalid)?
                            .clone_from(event);
                        Ok(())
                    })?;
                }
            }
        }
        Ok(edits)
    }

    fn entity(&self, address: &Address) -> Option<Entity> {
        let (_, key) = address.last()?;
        let template: Vec<usize> = address.iter().skip(1).map(|(slot, _)| *slot).collect();
        self.entity_paths
            .contains(&template)
            .then(|| (template, key.clone()))
    }

    /// The path each arriving instance takes its node from: the entity
    /// stood at exactly that one path before this batch and stands at
    /// exactly this one after it, and its old parent stays.
    fn hints(&self, patches: &[Patch]) -> Result<HashMap<TreeId, TreeId>, Error> {
        let mut removed = HashSet::new();
        let mut left = HashMap::<Entity, Vec<TreeId>>::new();
        for patch in patches {
            if let Patch::Remove { at } = patch {
                let id = path(at).ok_or_else(invalid)?;
                let mut pending = vec![id.clone()];
                while let Some(id) = pending.pop() {
                    let held = self.nodes.get(&id).ok_or_else(invalid)?;
                    if let Some(entity) = &held.entity {
                        left.entry(entity.clone()).or_default().push(id.clone());
                    }
                    pending.extend(held.children.values().flatten().cloned());
                }
                removed.insert(id);
            }
        }
        if left.is_empty() {
            return Ok(HashMap::new());
        }
        let mut arrived = HashMap::<Entity, Vec<TreeId>>::new();
        for patch in patches {
            if let Patch::Insert {
                parent,
                slot,
                instance,
                ..
            } = patch
            {
                self.arrivals(
                    child_address(parent, *slot, instance),
                    instance,
                    &mut arrived,
                );
            }
        }
        let mut hints = HashMap::new();
        for (entity, from) in left {
            let (Some([to]), [from]) = (arrived.get(&entity).map(Vec::as_slice), from.as_slice())
            else {
                continue;
            };
            let before = self.entities.get(&entity).map_or(0, BTreeSet::len);
            let parent_stays = removed.contains(from)
                && std::iter::successors(
                    self.nodes.get(from).and_then(|held| held.parent.as_ref()),
                    |id| self.nodes.get(*id).and_then(|held| held.parent.as_ref()),
                )
                .all(|above| !removed.contains(above));
            if before == 1 && to != from && parent_stays {
                hints.insert(to.clone(), from.clone());
            }
        }
        Ok(hints)
    }

    fn arrivals(&self, address: Address, shown: &Shown, into: &mut HashMap<Entity, Vec<TreeId>>) {
        if let Some(entity) = self.entity(&address)
            && let Some(id) = path(&address)
        {
            into.entry(entity).or_default().push(id);
        }
        let Content::Element { slots, .. } = &shown.content;
        for (slot, child) in slots.iter().enumerate() {
            if let Slot::Instances(children) = child {
                for child in children {
                    self.arrivals(child_address(&address, slot, child), child, into);
                }
            }
        }
    }

    fn children(&mut self, parent: Option<&TreeId>) -> Result<&mut Children, Error> {
        match parent {
            Some(parent) => self
                .nodes
                .get_mut(parent)
                .map(|node| &mut node.children)
                .ok_or_else(invalid),
            None => Ok(&mut self.roots),
        }
    }

    fn place(
        &mut self,
        id: &TreeId,
        parent: Option<TreeId>,
        slot: usize,
        index: usize,
    ) -> Result<TreePosition, Error> {
        let children = self.children(parent.as_ref())?;
        let before = children
            .get(&slot)
            .and_then(|children| children.get(index))
            .or_else(|| {
                children
                    .range((std::ops::Bound::Excluded(slot), std::ops::Bound::Unbounded))
                    .find_map(|(_, children)| children.first())
            })
            .cloned();
        let siblings = children.entry(slot).or_default();
        if index > siblings.len() {
            return Err(invalid());
        }
        siblings.insert(index, id.clone());
        Ok(TreePosition { parent, before })
    }

    fn detach(&mut self, id: &TreeId) -> Result<(), Error> {
        let node = self.nodes.get(id).ok_or_else(invalid)?;
        let (parent, slot) = (node.parent.clone(), node.slot);
        let siblings = self
            .children(parent.as_ref())?
            .get_mut(&slot)
            .ok_or_else(invalid)?;
        siblings.retain(|child| child != id);
        Ok(())
    }

    fn forget(&mut self, entity: Option<&Entity>, id: &TreeId) {
        if let Some(entity) = entity
            && let Some(paths) = self.entities.get_mut(entity)
        {
            paths.remove(id);
            if paths.is_empty() {
                self.entities.remove(entity);
            }
        }
    }

    fn remove(&mut self, id: TreeId, edits: &mut Vec<TreeEdit<Value>>) {
        let mut gone = vec![id.clone()];
        while let Some(id) = gone.pop() {
            if let Some(child) = self.nodes.remove(&id) {
                self.forget(child.entity.as_ref(), &id);
                gone.extend(child.children.into_values().flatten());
            }
        }
        edits.push(TreeEdit::Remove { id });
    }

    /// Rename the detached subtree at `from` to stand at `to`.
    fn carry(&mut self, from: &TreeId, to: &TreeId) -> Result<(), Error> {
        let rename = |id: &TreeId| -> Result<TreeId, Error> {
            let rest = id.strip_prefix(&**from).ok_or_else(invalid)?;
            Ok(format!("{to}{rest}").into())
        };
        let mut pending = vec![from.clone()];
        while let Some(id) = pending.pop() {
            let mut held = self.nodes.remove(&id).ok_or_else(invalid)?;
            self.forget(held.entity.as_ref(), &id);
            let new = rename(&id)?;
            if id != *from {
                held.parent = held.parent.as_ref().map(rename).transpose()?;
            }
            for children in held.children.values_mut() {
                pending.extend(children.iter().cloned());
                *children = children.iter().map(rename).collect::<Result<_, _>>()?;
            }
            if let Some(entity) = &held.entity {
                self.entities
                    .entry(entity.clone())
                    .or_default()
                    .insert(new.clone());
            }
            self.nodes.insert(new, held);
        }
        Ok(())
    }

    /// Hold `held` at `id`, `index` among its slot's instances.
    fn insert(
        &mut self,
        id: TreeId,
        index: usize,
        held: Held,
        edits: &mut Vec<TreeEdit<Value>>,
    ) -> Result<(), Error> {
        if self.nodes.contains_key(&id) {
            return Err(invalid());
        }
        let payload = held.value.encode()?;
        let at = self.place(&id, held.parent.clone(), held.slot, index)?;
        if let Some(entity) = &held.entity {
            self.entities
                .entry(entity.clone())
                .or_default()
                .insert(id.clone());
        }
        self.nodes.insert(id.clone(), held);
        edits.push(TreeEdit::Insert {
            id,
            at,
            value: payload,
            from: None,
        });
        Ok(())
    }

    fn shown(
        &mut self,
        parent: Option<TreeId>,
        address: Address,
        index: usize,
        shown: &Shown,
        hints: &HashMap<TreeId, TreeId>,
        edits: &mut Vec<TreeEdit<Value>>,
    ) -> Result<(), Error> {
        let Content::Element {
            tag,
            attributes,
            events,
            slots,
        } = &shown.content;
        let slot = address.last().ok_or_else(invalid)?.0;
        let id = path(&address).ok_or_else(invalid)?;
        let value = HtmlNode::Element {
            tag: tag.clone(),
            attributes: attributes.clone(),
            events: events.clone(),
        };
        if let Some(from) = hints.get(&id) {
            let at = self.place(&id, parent.clone(), slot, index)?;
            self.carry(from, &id)?;
            let held = self.nodes.get_mut(&id).ok_or_else(invalid)?;
            held.parent = parent;
            held.slot = slot;
            held.value = value.clone();
            edits.push(TreeEdit::Insert {
                id: id.clone(),
                at,
                value: value.encode()?,
                from: Some(from.clone()),
            });
            return self.reconcile(&id, address, shown, hints, edits);
        }
        let held = Held {
            parent,
            slot,
            key: Some(shown.key.clone()),
            entity: self.entity(&address),
            value,
            children: Children::new(),
        };
        self.insert(id.clone(), index, held, edits)?;
        for (slot, child) in slots.iter().enumerate() {
            match child {
                Slot::Text(text) => {
                    let held = Held {
                        parent: Some(id.clone()),
                        slot,
                        key: None,
                        entity: None,
                        value: HtmlNode::Text(text.clone()),
                        children: Children::new(),
                    };
                    self.insert(text_path(&id, slot), 0, held, edits)?;
                }
                Slot::Instances(children) => {
                    for (index, child) in children.iter().enumerate() {
                        let at = child_address(&address, slot, child);
                        self.shown(Some(id.clone()), at, index, child, hints, edits)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Bring the subtree a hint carried to `id` in line with `shown`.
    fn reconcile(
        &mut self,
        id: &TreeId,
        address: Address,
        shown: &Shown,
        hints: &HashMap<TreeId, TreeId>,
        edits: &mut Vec<TreeEdit<Value>>,
    ) -> Result<(), Error> {
        let Content::Element {
            tag,
            attributes,
            events,
            slots,
        } = &shown.content;
        self.set(
            id,
            HtmlNode::Element {
                tag: tag.clone(),
                attributes: attributes.clone(),
                events: events.clone(),
            },
            edits,
        )?;
        for (slot, child) in slots.iter().enumerate() {
            let old = self
                .nodes
                .get(id)
                .and_then(|held| held.children.get(&slot))
                .cloned()
                .unwrap_or_default();
            match child {
                Slot::Text(text) => {
                    let text_id = old.first().ok_or_else(invalid)?;
                    self.set(text_id, HtmlNode::Text(text.clone()), edits)?;
                }
                Slot::Instances(children) => {
                    let remaining: HashSet<_> = children.iter().map(|child| &child.key).collect();
                    let mut kept = HashMap::new();
                    for child in old {
                        let key = self
                            .nodes
                            .get(&child)
                            .and_then(|held| held.key.clone())
                            .ok_or_else(invalid)?;
                        if remaining.contains(&key) {
                            kept.insert(key, child);
                        } else {
                            self.detach(&child)?;
                            self.remove(child, edits);
                        }
                    }
                    // Instances in a slot are in key order, so surviving
                    // children are already in the right relative order.
                    for (index, child) in children.iter().enumerate() {
                        let at = child_address(&address, slot, child);
                        if let Some(existing) = kept.get(&child.key) {
                            self.reconcile(existing, at, child, hints, edits)?;
                        } else {
                            self.shown(Some(id.clone()), at, index, child, hints, edits)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn set(
        &mut self,
        id: &TreeId,
        value: HtmlNode,
        edits: &mut Vec<TreeEdit<Value>>,
    ) -> Result<(), Error> {
        let current = &mut self.nodes.get_mut(id).ok_or_else(invalid)?.value;
        if *current != value {
            edits.push(TreeEdit::Set {
                id: id.clone(),
                value: value.encode()?,
            });
            *current = value;
        }
        Ok(())
    }

    fn change(
        &mut self,
        at: &Address,
        edits: &mut Vec<TreeEdit<Value>>,
        update: impl FnOnce(&mut Vec<(String, String)>, &mut Vec<Posted>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let id = path(at).ok_or_else(invalid)?;
        let held = &mut self.nodes.get_mut(&id).ok_or_else(invalid)?.value;
        let HtmlNode::Element {
            attributes, events, ..
        } = held
        else {
            return Err(invalid());
        };
        update(attributes, events)?;
        edits.push(TreeEdit::Set {
            id,
            value: held.encode()?,
        });
        Ok(())
    }
}

/// The operations a mounted HTML receiver requires from its host.
/// Implementations apply content as text and attributes, never markup.
pub trait HtmlHost {
    /// A handle to the existing mounted object.
    type Node: Clone;
    /// Create a detached node.
    fn create(&mut self, value: HtmlNode) -> Result<Self::Node, String>;
    /// Change local content without replacing the node or its children.
    fn set(&mut self, node: &Self::Node, value: HtmlNode) -> Result<(), String>;
    /// Insert or move a handle. A missing parent denotes the mount root.
    fn place(
        &mut self,
        node: &Self::Node,
        parent: Option<&Self::Node>,
        before: Option<&Self::Node>,
    ) -> Result<(), String>;
    /// Detach an entire subtree.
    fn remove(&mut self, node: &Self::Node) -> Result<(), String>;
}

/// Applies edits directly to a mounted HTML host. On an application
/// error discard the mount and seed a new one.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    mounted: EditedTree<H::Node>,
}

impl<H: HtmlHost> HtmlMount<H> {
    /// Start with an empty root.
    pub fn new(host: H) -> Self {
        Self {
            host,
            mounted: EditedTree::default(),
        }
    }

    /// The host after the applied edits.
    pub fn host(&self) -> &H {
        &self.host
    }

    fn node(&self, id: &str) -> Result<H::Node, String> {
        self.mounted
            .value(id)
            .cloned()
            .ok_or_else(|| format!("missing HTML node {id}"))
    }

    /// Apply one ordered batch from a trusted notation producer. An
    /// insert that names the path its node came from keeps that node,
    /// with what it holds.
    pub fn apply(&mut self, edits: Vec<TreeEdit<Value>>) -> Result<(), String> {
        for edit in edits {
            let (node, at) = match edit {
                TreeEdit::Insert {
                    id,
                    at,
                    value,
                    from: None,
                } => {
                    let node = self
                        .host
                        .create(HtmlNode::decode(value).map_err(|error| error.to_string())?)?;
                    self.mounted
                        .apply(TreeEdit::Insert {
                            id,
                            at: at.clone(),
                            value: node.clone(),
                            from: None,
                        })
                        .map_err(|error| error.to_string())?;
                    (node, at)
                }
                TreeEdit::Insert {
                    id,
                    at,
                    value,
                    from: Some(from),
                } => {
                    let node = self.node(&from)?;
                    let value = HtmlNode::decode(value).map_err(|error| error.to_string())?;
                    self.mounted
                        .apply(TreeEdit::Insert {
                            id,
                            at: at.clone(),
                            value: node.clone(),
                            from: Some(from),
                        })
                        .map_err(|error| error.to_string())?;
                    self.host.set(&node, value)?;
                    (node, at)
                }
                TreeEdit::Move { id, to } => {
                    let node = self.node(&id)?;
                    self.mounted
                        .apply(TreeEdit::Move { id, to: to.clone() })
                        .map_err(|error| error.to_string())?;
                    (node, to)
                }
                TreeEdit::Remove { id } => {
                    let node = self.node(&id)?;
                    self.mounted
                        .apply(TreeEdit::Remove { id })
                        .map_err(|error| error.to_string())?;
                    self.host.remove(&node)?;
                    continue;
                }
                TreeEdit::Set { id, value } => {
                    let node = self.node(&id)?;
                    self.host.set(
                        &node,
                        HtmlNode::decode(value).map_err(|error| error.to_string())?,
                    )?;
                    continue;
                }
                TreeEdit::Reset => {
                    let roots: Vec<H::Node> = self
                        .mounted
                        .children(None)
                        .map(|id| self.node(id))
                        .collect::<Result<_, _>>()?;
                    for root in &roots {
                        self.host.remove(root)?;
                    }
                    self.mounted = EditedTree::default();
                    continue;
                }
            };
            let parent = at.parent.as_deref().map(|id| self.node(id)).transpose()?;
            let before = at.before.as_deref().map(|id| self.node(id)).transpose()?;
            self.host.place(&node, parent.as_ref(), before.as_ref())?;
        }
        Ok(())
    }
}
