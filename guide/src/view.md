# The View

Bob's list has a [data model](./model.md) and [commands](./commands.md) that change it, and he still works it by typing. This chapter puts it on a page.

Dialog has no code that walks the data and builds a page, and none that works out what to rebuild when the data changes. What is on the page is one more thing that follows from the stored facts, so it is one more rule.

The list as the last chapter left it has butter from the market, and rye bread and flour from the bakery.

## A row is a value

A line of the list on a page is a list element with a checkbox and a name. In the notation, markup is a value: a tuple that starts with the element's name, then a record of attributes if it has any, then what is inside it.

```clj
[:li [:input {:type "checkbox" :checked false}] "Butter"]
```

A value can be what a rule deduces. `view/html` writes such a rule:

```clj
; An item as a line with a checkbox.
(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))
```

It has the shape of the rules in the data model: a fact, and the conditions under which it holds. The condition reads an item's line, and the fact is the item's row, with the name and the `done` of that line set into the markup. A view is what a rule with markup in it is called. Asking for it shows there is nothing more to it:

```clj
(select (item:4 :grocery/row ?row))
```

```clj
(item:4 :grocery/row
  {:html [:li
          [:input {:type "checkbox" :checked false
                   :onchange (:grocery/toggle! {:item item:4})}]
          "Flour"]})
```

The row is a derived fact about the flour. Its value is a record with the markup under `:html`, which is where `view/html` puts it. No page exists yet, and nothing has been drawn. This is data, and any question or rule can read it.

`view/html` does one more thing a plain rule would not: it checks the markup while the view is defined. An element that HTML does not have is refused there, with a message that names it, and so is an attribute a page must not be handed. A view may draw too: `[:svg …]` holds the shapes, text and gradients of SVG, and is refused if anything in it runs, animates or loads. An `:id` there belongs to the whole page, so a row that refers to its own gradient by `url(#…)` writes the row into the name, `:id ["sky-" ?x]`. A style whose values come from facts is a record, `{:style {:--col-w [?wide "px"]}}`: each value stays with its own property, and one that could load something, such as `url(…)`, is left out where it is drawn. A view needs no concept, since `view/html` knows what its relation holds. It brings one, which is stored beside it, so another device can ask for the view by its name.

## A handler is a fact

The checkbox has `:onchange`, and its value is not code. It is the command of the last chapter, written out with this row's item in it:

```clj
:onchange (:grocery/toggle! {:item ?item})
```

In the answer above it reads `(:grocery/toggle! {:item item:4})`. Nothing has invoked it. It says which fact to write when this checkbox changes. The page will be told that there is something to do on a change, and when it happens, the command is built from the row and invoked. The page never holds the command, and cannot send one the view did not write.

`view/html` checks a handler against the command's concept. A handler that leaves out `:item`, or names a member the command does not have, is refused where the view is defined. So is a string, `:onclick "alert(1)"`, since a handler is a command and nothing else.

## A list is rows, spread

A shop's part of the page is a heading and the rows of its items:

```clj
; A shop: the items to get there, a field to add one, and a button to clear.
(view/html (?shop :shop/list [:section
                              [:h2 ?where]
                              [:ul ... (distinct ?row)]
                              [:form {:onsubmit {:assert (:grocery/add! {:name .currentTarget.elements.name.value
                                                                         :shop ?shop})
                                                 :prevent-default true}}
                               [:input {:name "name" :placeholder "Add an item"}]]
                              [:button {:onclick (:grocery/clear! {:shop ?shop})} "Clear the basket"]])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/row {:html ?row}))
```

Three things are new.

**A view reads a view.** The last condition asks for each item's row, as it would ask for any fact, and takes the markup out of the record. The row is defined once, and every list that shows an item uses it.

**`... (distinct ?row)` spreads.** The conditions are met once for each item of the shop, and each time `?row` is another row. The spread puts all of them inside the `<ul>`, one after another. A shop with no items still has its section, with an empty list: a condition that binds nothing outside the spread, as the two about `?item` do, decides how many rows there are, and not whether there is a shop.

**A handler can read what was typed.** The form's handler gives the command's `:shop` from the row and its `:name` from the event: `.currentTarget.elements.name.value` is the text in the field called `name`. A handler may read a short, fixed set of such paths, the value of a field among them, and any other is refused. A view is data that someone else's device may have written, and it cannot read a cookie. `:prevent-default true` keeps the browser from sending the form anywhere.

**`distinct` is a set.** Each row is there once, by what it shows, and the rows stand in the order of that. In `[:ul ... (distinct [:li ?name])]` two items called "Milk" are one line, which goes when the last of them does. The rows here send their item from a button, so two of one name are two lines, and each stays the same element when its item is called something else. It is the same around a list inside a row: two shops called "Corner" are one row with the items of both. To keep them apart, show the shop itself in the row, or place a view of the shop, `... (distinct ?card)`: each card has the items of its own shop. (Such cards have one limit: two that are alike to the last item are drawn twice.) For another order, name what to order by: `... {?name ?row}`.

The page is the shops, spread the same way:

```clj
; The whole page.
(view/html (app:grocery :grocery/page [:main [:h1 "Groceries"] ... (distinct ?list)])
  (?shop :shop/list {:html ?list}))
```

It is a fact about one entity, `app:grocery`, which Bob made up to have something for the page to be about.

## What may be missing

Bob does not always say how many he needs, so an item's `quantity` [may be missing](./definitions.md#what-may-be-missing). A condition reads it with `(option ?n)`, and the markup says with the same mark what to do without it:

```clj
; An item with how many to get, where Bob said.
(view/html (?item :grocery/line [:li ?name (option [:b ?n])])
  (?item :grocery/name ?name)
  (?item :grocery/quantity (option ?n)))
```

```clj
(select (?item :grocery/line {:html ?line}))
```

```clj
(item:1 :grocery/line {:html [:li "Oat milk" [:b 2]]})
(item:2 :grocery/line {:html [:li "Eggs"]})
```

The mark goes around what should be gone when the value is:

| In the markup | An item with no quantity |
|---|---|
| `[:li ?name (option [:b ?n])]` | `<li>Eggs</li>` |
| `... (distinct (option [:li ?name [:b ?n]]))` | the item has no row |
| `[:li ?name [:b (option ?n)]]` | `<li>Eggs<b></b></li>` |
| `[:li {:title (option ?n)} ?name]` | the attribute is left out |
| `[:li {:title (option ["Get " ?n])} ?name]` | the same, with the text around it |
| `(:grocery/note! {:item ?item :n (option ?n)})` | the command is invoked without `:n` |
| `{:onclick (option (:grocery/note! {:item ?item :n ?n}))}` | there is no handler |

What is marked is left out as a whole when any plain variable in it has no value. A mark further in speaks for its own part only: `(option [:b ?n (option ?unit)])` needs `?n`, and shows the unit where there is one.

A plain `?n` is refused here as it is in a condition, with a message that says what to write. When Bob adds the quantity, the page gets one edit, and the item's row stays the element it was.

## Drawing it

Three views are defined, and still nothing is on a screen. The part of an app that draws is the **view layer**. It is given one question, a select of a view, and a place to draw:

```clj
(select (app:grocery :grocery/page {:html ?page}))
```

The view layer asks the question and draws the answer. This is the first frame, indented here to be read:

```html
<main>
  <h1>Groceries</h1>
  <section>
    <h2>Bakery</h2>
    <ul>
      <li><input type="checkbox">Rye bread</li>
      <li><input type="checkbox">Flour</li>
    </ul>
    <form><input name="name" placeholder="Add an item"></form>
    <button>Clear the basket</button>
  </section>
  <section>
    <h2>Market</h2>
    <ul>
      <li><input type="checkbox">Butter</li>
    </ul>
    <form><input name="name" placeholder="Add an item"></form>
    <button>Clear the basket</button>
  </section>
</main>
```

There are no handlers in the HTML. The page was told only that seven elements have an event to listen for: three checkboxes, two forms and two buttons.

Then the view layer keeps the question standing. It does not ask again and compare two pages. The question is a [subscription](./queries.md#subscriptions), which knows what part of the stored facts its answer was read from. When a commit changes something there, it works out which rows of the answer changed, and the view layer is handed those as **edits**.

## One tap, all the way round

Bob taps the checkbox next to the butter.

1. The page says that the butter's checkbox changed. It says which element, and nothing about what that means.
2. The view layer finds the handler of that element's row and builds its command: `(:grocery/toggle! {:item id:2m1Z…})`. It is invoked.
3. The toggle [rule](./commands.md#a-rule-that-writes) receives it, reads the butter's line, and writes one fact: the butter is done.
4. That fact is in what the subscription read. The butter's line follows from it, the butter's row from the line, the market's list from the row, and the page from the list.
5. Of all that, one thing is different: the `done` in one row. The view layer gets one edit, *set `done` to true in the butter's row of the market*.
6. The page sets `checked` on one checkbox.

<figure class="dg">
<svg class="dg" viewBox="0 0 730 170" width="730" height="170" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="A tap on the page becomes a command, a rule writes a fact, rules derive the view from it, and one edit goes back to the page">
<defs><marker id="view-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="44" width="100" height="36" rx="4"/>
<text x="60" y="67" text-anchor="middle">page</text>
<rect class="attribute" x="165" y="44" width="100" height="36" rx="4"/>
<text x="215" y="67" text-anchor="middle">command</text>
<rect class="attribute" x="320" y="44" width="100" height="36" rx="4"/>
<text x="370" y="67" text-anchor="middle">rule</text>
<rect class="value" x="475" y="44" width="100" height="36" rx="4"/>
<text x="525" y="67" text-anchor="middle">stored fact</text>
<rect class="entity" x="620" y="44" width="100" height="36" rx="4"/>
<text x="670" y="67" text-anchor="middle">rules, views</text>
<line x1="110" y1="62" x2="163" y2="62" marker-end="url(#view-arrow)"/>
<line x1="265" y1="62" x2="318" y2="62" marker-end="url(#view-arrow)"/>
<line x1="420" y1="62" x2="473" y2="62" marker-end="url(#view-arrow)"/>
<line x1="575" y1="62" x2="618" y2="62" marker-end="url(#view-arrow)"/>
<text class="label small" x="137" y="34" text-anchor="middle">a tap</text>
<text class="label small" x="292" y="34" text-anchor="middle">arrives</text>
<text class="label small" x="447" y="34" text-anchor="middle">writes</text>
<text class="label small" x="597" y="34" text-anchor="middle">is read by</text>
<text class="small muted" x="215" y="96" text-anchor="middle">one turn, not stored</text>
<text class="small muted" x="525" y="96" text-anchor="middle">in a commit</text>
<text class="small muted" x="670" y="96" text-anchor="middle">derived</text>
<polyline points="670,80 670,134 60,134 60,82" marker-end="url(#view-arrow)"/>
<text class="label small" x="365" y="152" text-anchor="middle">one edit: what is different in the answer</text>
</svg>
</figure>

No step of this is code that Bob wrote to keep a page up to date. He wrote what a row is, and what a toggle means.

The other commands go round the same way, and each comes back as small as what it changed:

| Bob | The command | The edits |
|---|---|---|
| ticks the butter | `(:grocery/toggle! {:item id:2m1Z…})` | set `done` in one row |
| types "Jam" in the market's field | `(:grocery/add! {:name "Jam" :shop shop:market})` | insert one row in the market's list |
| clears the market's basket | `(:grocery/clear! {:shop shop:market})` | remove the butter's row |

The jam's row is inserted, and the butter's row beside it is not touched, so a field Bob is typing in keeps its text and the page keeps its scroll.

An edit does not have to start with a tap. The market is renamed with a plain `(assert (shop:market :shop/name "Farmers market"))`, typed by Bob or synced from someone else's device, and the page gets one edit: set the heading of that shop's section. The view layer does not know where a change came from, and does not need to.

## What a view is

A view is a rule that deduces a tree. The view layer is whatever keeps a select of that tree standing and applies its edits to something a person can see. For `view/html` the tree is HTML, and the view layer is a page. The rule, the subscription and the edits are not about HTML at all: they are the rules of the [data model](./model.md) and the subscriptions of the [Queries](./queries.md#subscriptions) chapter, used for one more thing.

So the app is not a program that walks the data and paints it. It is the rules that say what follows from the groceries, three of them deducing markup, the rules that say what a request means, and a page that applies edits.

A view is stored and synced as every rule is. A phone that never read Bob's text can [ask for the list and draw it](./sharing.md#what-arrives): the view layer finds the view among the synced facts, checks its markup and its handlers as it checks one written there, and draws it with the same edits. A view with markup the page does not allow is not drawn. The select still answers it, with a warning that says why.

So far the app is one page. The next chapter gives it several, each with an address.

## The forms so far

| Form | What it does |
|---|---|
| `(view/html (?e :name MARKUP) condition…)` | A rule whose fact holds markup, checked as HTML, under `:html` |
| `[:tag {attributes} inside…]` | An element. The record of attributes may be left out |
| `{:style {:PROPERTY value…}}` | A style whose values may come from facts, `[?wide "px"]` among them |
| `... (distinct ?x)` in markup | Every `?x` the conditions give, each once, one after another |
| `(option FORM)` in markup | Left out where a plain variable in it has no value |
| `(?e :name {:html ?x})` as a condition | The markup of another view |
| `:onclick (:command! {…})` | When the event happens, invoke the command, built from this row |
| `:onsubmit {:assert (:command! {…}) :prevent-default true}` | The same, and keep the browser from doing what it would |
| `.target.value`, `.currentTarget.elements.NAME.value` | In a handler: what was typed, read from the event |

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_view.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_view.rs), in the chapter's order. `view/html` is read in `dialog-notation/src/phase/view.rs`. A view kept standing, and its edits, are in `dialog-notation/src/view/`. The page's side is [`dialog-html`](https://github.com/dialog-db/dialog-db/tree/feat/notation-integration/rust/dialog-html): its `policy.rs` says which elements and attributes a view may write, and `event.rs` which paths a handler may read.

</div>
