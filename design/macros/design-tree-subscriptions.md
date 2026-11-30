# Subscribe to tree edits

The first poll seeds a tree. Each later poll describes the change to
that tree as an ordered batch of inserts, local value updates,
reorders and removes. Both a record consumer and a view host can use
these edits. A renderer can map a node ID to a mounted instance.

For a notebook, run standing queries for its notebooks, cards and
tags. Project a changed answer to one or more local nodes. The
notebook contributes the root, a card contributes its title and its
placement under the notebook, and a tag contributes a leaf under
the card. An empty notebook or card still has a node of its own.

## A node is its path

A node's ID is its path from the root (the maintainer's decision of
2026-11-30). Each segment is a pair: the field or template slot, and
the entity or value under it. A title field, a tag value `"urgent"`,
an `[:h2 ?name]` slot, and one entity appearing twice under one
parent through two fields all get distinct IDs. The same entity
under two parents is two nodes. IDs are a function of the data: two
subscriptions over the same facts, one built before the commits and
one after, name every node alike.

A contribution is an edge: the key of its parent, its segment, its
own key when it is an entity others stand under, a sort key and a
value. The projection publishes an edge under every path its parent
key is published at, reference-counts identical contributions and
refuses two different contributions at one segment of one parent and
a node standing under itself. A contribution whose parent is not
published stays dormant until it is. Because an entity's children
are found by its key, a record reached through two parents shares its
fields: the notation refuses a collected record whose fields read the
parent it is joined by.

Since a path names a parent, a node changing parents changes ID: it
is a removal and an insertion. When one batch removes an entity at
the one path it stood at and inserts it at one other, and the old
path's parent stays, the insert names the old path (`from`). The
receiver then keeps the node and its subtree, renaming each
descendant's ID by replacing the old prefix; the edits after it
change what differs. When the entity stood at more than one path
before or stands at more than one after, nothing is named and the
node is rebuilt. The rule reads only the trees before and after the
batch. `Move` remains for a reorder under the same parent.

A batch the projection refuses is not retried, since retrying it
would refuse it again. The subscription evaluates its feeds afresh
and answers `Reset` followed by the fresh tree.

The producer indexes edges, published paths and sibling order. Each
parent an edge changed under is reconciled at each of its paths,
shallow paths first. Removals come first, then inserts and reorders,
siblings right to left so each anchor is in place, then value
changes. The receiver keeps sibling links, so the position of an
unchanged sibling need not be recomputed on insert.

Use `Branch::subscribe_tree` or `Stack::tree_subscription` to combine
sources of one query type, such as `ConceptQuery`. The generic local
payload can carry a scalar, the kind of container, or the attributes
of a renderable node. The existing nested fold remains useful for a
single assembled answer.

## Notation and HTML

`Live::standing_tree` lowers a keyed record select into separate
concept subscriptions for its required rows and distinct collections.
A nested call must return a record containing its entity key and link
to its parent through one named field. Only the selected roots and
their descendants are published. The output applies to an
`EditedTree<Value>`; `RecordNode::decode` describes the local value
as a record, a set, or a scalar. Unsupported forms are refused by
the tree API and can still use the ordinary select API.

`Live::watch_html` adapts the existing incremental view patches to
the same edit operations, naming each node by its view address: the
slot and key of each instance from the root, and the slot of a text.
An instance at a template position keyed by the view's own entity is
that entity, and the same rule names its old path when it moved; a
value-keyed instance, such as a tag chip, is rebuilt. `HtmlMount`
applies edits to an `HtmlHost`, keyed by the paths it is given; the
WASM `BrowserHost` applies them to the DOM and delegates command
listener binding to the embedder. An insert naming its old path
places the existing DOM node, children kept. A batch that cannot be
translated watches the view afresh and answers `Reset`. Only mount
frames from a trusted notation producer.

`EditedTree`, `HtmlMount` and the codec live in `dialog-notation`
beside the renderers that use them. `dialog-repository` produces edits.

## Binary frames

Keep one `EditEncoder` and `EditDecoder` per stream. Each versioned
frame has a sequence number and an operation count. Short strings
and IDs receive dense dictionary indices and can be referenced in
later frames, including strings inside local composites. The
dictionary stops growing at its bound; larger or unregistered
strings can travel inline. This uses corpus scalar encodings and
no JSON. A truncated frame or sequence gap leaves the decoder
unchanged. Reconnect by replaying the missing frames in order,
or restart both endpoints with an empty mount and dictionary.
A host failure during application calls for a new seed.

The comparison test uses the same 512-card notebook for a tree
subscription and a nested fold. A tag addition must project one tag
row, emit one insert, and give the same answer as the fold and a
fresh select. Reparenting the card emits one insert naming its old
path, and the receiver keeps its tags.
The native test also prints an alternating-order poll comparison for
16 tag additions and retractions.
