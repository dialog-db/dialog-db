# Pages by Address

Bob's list is one page. With three shops on it that is a long page to scroll in an aisle, and there is no way to send Alice to the bakery's part of it. Bob wants a page for each shop, and an address for each page.

An address is one more thing a person can ask for, and what it opens follows from the stored facts like the rest of the app. So a page with an address is a view with one more condition.

## A page has a path

The first page is a list of the shops, each a link:

```clj
; The first page: every shop, as a link to its own.
(view/route (?tab :grocery/home ?view)
  (?tab :route/path [])
  (?shop :shop/name ?where)
  (?view = [:main
            [:h1 "Groceries"]
            [:ul ... (distinct [:li [:a {:href ["/shop/" ?shop]} ?where]])]]))
```

`?tab` is the tab of the browser the page is open in: the page is a fact about the tab. `:route/path` is the path the tab has open, and `[]` is the path of `/`, which has nothing between its slashes. It is a condition like the one under it: the page is what this tab shows while its path is `[]`.

A list as an attribute's value is one text, its parts one after another, so each link's `:href` is `/shop/` followed by the shop's entity, `/shop/shop:bakery`. (In the markup it stands as a browser writes it, `/shop/shop%3Abakery`, and both open the same page.) The page it leads to reads that entity back out of the path:

```clj
; A shop's own page.
(view/route (?tab :shop/page ?view)
  (?tab :route/path [:shop (entity ?shop)])
  (?shop :shop/list {:html ?list})
  (?view = [:main [:a {:href "/"} "All shops"] ?list]))
```

A path is a list of what stands between the slashes. `:shop` stands for itself, and `(entity ?shop)` for whichever entity is there, so in the conditions below it `?shop` is the bakery. The third line asks for the bakery's list, the view of the [last chapter](./view.md#a-list-is-rows-spread), and the page is that list under a link back:

```html
<main>
  <a href="/">All shops</a>
  <section>
    <h2>Bakery</h2>
    …
  </section>
</main>
```

One rule is the page of every shop. When Bob adds a shop, its page is there, and so is the link to it. `/shop/bakery` is no address of this page, since `bakery` is no entity. `/shop/shop:closed` is one, and as long as no shop is called that, the conditions are not met and the page shows nothing.

The path is the one condition every page has, and a page may have no other. `view/route` asks for it: a page written without one is refused where it is defined, with the message "a route needs its path as a condition". So is a path with something else in it than keywords, texts and variables, which no address would open. The last variable may be written `(option ?day)`, and the address then opens the page without that part too.

## What a variable takes

A bare variable takes one segment, what stands between two slashes. This page says where Bob gets a thing, by its name:

```clj
; Where to get what is called this.
(view/route (?tab :grocery/called ?view)
  (?tab :route/path [:called ?name])
  (?item :grocery/item {:name ?name :shop ?where})
  (?view = [:main [:h1 ?name] [:ul ... (distinct [:li ?where])]]))
```

`/called/Rye%20bread` opens it with `?name` as the text `"Rye bread"`. A segment is always a text here, `/called/7` too. `/called/Rye/bread` has a segment too many, and is no address of this page.

A variable with a type takes a whole value of that type. An entity's name may hold slashes, and so may a text, so `(entity ?shop)` and `(text ?name)` take them. That matters for tags, which Bob writes as `fruit/citrus`:

```clj
; Everything with a tag, slashes in the tag included.
(view/route (?tab :grocery/tagged ?view)
  (?tab :route/path [:tag (text ?tag)])
  (?item :grocery/tag* ?tag)
  (?item :grocery/name ?name)
  (?view = [:main [:h1 ?tag] [:ul ... (distinct [:li ?name])]]))
```

`/tag/fruit/citrus` opens this page with the tag `"fruit/citrus"`. The type is what lets the slash in: `[:tag ?tag]` would open for `/tag/fruit` and not here. So a type here does more than say what kind of value it is: write `(text ?tag)` only where a slash belongs in the value, and the bare variable everywhere else.

## Text in a segment

Bob prints a shop's list, and gives the printed page the shop's address with `.print` after it:

```clj
; A shop's items, for paper.
(view/route (?tab :shop/print ?view)
  (?tab :route/path [:shop (entity ?shop) ".print"])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name)
  (?view = [:main [:h1 ?where] [:ul ... (distinct [:li ?name])]]))
```

A text in a path is written into the address as it is, right beside what stands next to it. A slash goes between keywords and variables, and none beside a text. So this path is `/shop/shop:bakery.print`.

A variable takes everything up to the first place where the text after it occurs. With `[?item "@" ?shop]`, the address `/a@b@c` gives `a` and `b@c`.

The address `/shop/shop:bakery.print` also fits the shop's own page, for a shop named `shop:bakery.print`. The more literal path wins, and `.print` makes this one more literal:

1. a path without variables wins, and then one whose variables take a segment each, over one with a variable that may take slashes;
2. then the one with more text of its own wins, and of two with as much, the one with fewer variables;
3. then the one whose path was stored later wins, by the [commit](./history.md) that stored it first, so an app that stores its pages again takes no address back;
4. and of two stored in one commit, the one whose page's name sorts later.

All four are read from the stored facts, so two devices that hold the same facts open the same page.

## One view at two addresses

The list is worth two addresses to Bob, `/shop/shop:market` and the short `/market`. `view/route` gives a page one path, so each address is a page, and what they show is a view both read:

```clj
; The market, at an address short enough to type.
(view/route (?tab :market/page ?view)
  (?tab :route/path [:market])
  (shop:market :shop/list {:html ?list})
  (?view = [:main ?list]))
```

The list is still written once. A tap in it comes round the same way at either address.

## What is stored

`view/route` is a rule about syntax, the subject of the chapter on [metaprogramming](./metaprogramming.md), and it writes two forms in Bob's place. One is a `view/html` with the same conditions. The other is a fact about the page's name, `:shop/page`, which is an entity as every name is:

```clj
(assert (:shop/page :page/path '[:shop (entity ?shop)]))
```

So the addresses of an app can be asked for as its groceries can. With the first three pages of this chapter defined:

```clj
(select (?page :page/path ?path))
```

```clj
(:grocery/home :page/path [])
(:shop/page :page/path [:shop (entity ?shop)])
(:grocery/called :page/path [:called ?name])
```

Another app can add a page to this list without touching Bob's: it writes a view and its path.

## Opening an address

What turns an address into a page is the **router**, a part of the app beside the view layer. It gives each tab an entity, as `tab:1` here. When Bob follows a link the router reads the paths, picks the page, and writes one fact about the tab:

```clj
(assert (tab:1 :route/at [:shop shop:bakery] :in :session))
```

It is the page's path with the address's own values in it. The concepts `:page/path`, `:route/at` and `:route/path` and one rule come with `view/route`, in the router's own document: the rule deduces `:route/path` from this fact. So the condition of the shop's page is now met, with the bakery as `?shop`. The view layer then asks for that page of that tab, and draws the answer:

```clj
(select (tab:1 :shop/page {:html ?page}))
```

`:in :session` keeps the fact on this device, in the layer that [Layers](./layers.md) is about: where Bob is looking is not part of the list. A second tab is a second entity with a path of its own, so each tab shows its own page.

When Bob goes back, the router writes `[]` in place of the old path. The bakery's page no longer follows for this tab, and the first page does. For an address that is no page's, the router answers that there is none, and what to show then is the app's choice. A page at `[(text ?address)]` is one way: it takes what no more literal path does.

So far there is one phone and one person. The next chapter brings in Alice.

## The forms so far

| Form | What it does |
|---|---|
| `(view/route (?tab :name ?view) (?tab :route/path PATH) condition…)` | A view with an address, and the fact that says which |
| `(?page :page/path PATH)` | The stored path of a page, by the page's name |
| `(?tab :route/at PATH :in :session)` | The path a tab has open, written by the router |

| In a path | What it takes |
|---|---|
| `:shop` | Itself |
| `?name` | One segment |
| `(entity ?shop)`, `(text ?tag)` | A whole entity or text, slashes included |
| `".print"` | Itself, with no slash beside it |

<div class="aside">

**Implementations.** The router and the document that defines `view/route` are [`dialog-router`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-router): an app applies the document once, asks `Paths` what an address opens, and writes the fact about the tab. Its README lists all that a path may hold. The examples of this chapter are run by its `tests/guide_routes.rs`, in the chapter's order.

</div>
