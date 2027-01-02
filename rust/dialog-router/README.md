# dialog-router

Opens the pages of a Dialog space by address. A page is a view, its path is a
fact about the page's name, and the router says which page an address opens and
what the parts of the address are.

## A page

```clj
(concept :note/title :the demo.note/title :as text)
(view/route (?tab :notes/page ?view)
  (?tab :route/path [:notes (entity ?note)])
  (?note :note/title ?title)
  (?view = [:h1 ?title]))
```

`?tab` is the tab the page is open in. `:route/path` is the path it has open,
and it is a condition like the others: the page is drawn where the tab's path is
that list. A route without one is refused when it is written.

`view/route` is a rule about syntax, in the document `DOCUMENT`, which a space
holds. It writes two things: the view, and the fact
`(:notes/page :page/path '[:notes (entity ?note)])`, which the router reads.

## Paths

A path is one flat list, and each item is what stands between two slashes. A
text is the exception: it stands beside its neighbours as it is written, with no
slash.

| In the path | Takes |
|---|---|
| `:notes` | itself |
| `?day` | one part, never a slash |
| `(entity ?note)` | an entity, slashes included |
| `(text ?name)` | a text, slashes included |
| `... ?rest` | the parts that are left, as a list, none among them |
| `(option ?day)`, at the end | the same as `?day`, or nothing |

| The path | Opens for |
|---|---|
| `[:notes ?day]` | `/notes/monday` |
| `[?item "@" ?model]` | `/milk@list` |
| `[(text ?item) "@" ?model]` | `/shop/milk@list` |
| `["my page/" ?day]` | `/my%20page/monday` |

A bare variable is one part, and a variable with a type takes a whole value of
that type. An entity or a text may hold slashes, so `(text ?day)` opens where
`?day` would not.

A variable takes up to the first occurrence of the text after it, and the last
one the rest: for `[(text ?item) "@" (text ?model)]` the address
`/a@b@c` gives `a` and `b@c`.

The most literal path wins: one that takes nothing past a slash, then the one
with more text of its own, then the one with fewer variables. Of two as literal
the one stored later wins, by the commit that stored it first, so storing a page
again takes no address back. Of two stored in one commit it is the one whose
page's name sorts later.

`view/route` refuses a path that no address would open, such as
`[:notes [?day]]` or `[:notes (integer ?day)]`, where it is written. One that
reached the branch another way, from another device or as a plain fact, opens
nothing and keeps no other path from being read. `Paths::unread` names it.

## An embedder

```rust,no_run
use dialog_notation::live::Reader;
use dialog_repository::{Branch, StackEnv};
use dialog_router::{Paths, RouterError};

async fn open<E: Reader + StackEnv>(
    branch: &Branch,
    env: &E,
) -> Result<(), RouterError> {
    let paths = Paths::of(branch, env).await?;
    if let Some(opened) = paths.open("/notes/note:1") {
        println!("{} is open at {:?}", opened.page.name, opened.at);
    }
    Ok(())
}
```

The embedder applies `DOCUMENT` once, asks for the page when an address
changes, writes `opened.at` on the tab in the session,
`(assert (tab:1 :route/at '[:notes note:1] :in :session))`, and draws the page
for that tab. A page may be a plain concept with its view apart, which is the
embedder's to find: `opened.page.view` is `false` for it, and it opens for as
long as its concept is declared, whether or not there is a view.
