# Queries

[The Data Model](./model.md) asked a question after nearly every fact it wrote, because a model is good when the questions an app has are easy to ask of it. This chapter stays with those questions. It gathers what a question can say, and then follows one into Dialog to see how it is answered: which index it reads, what happens when two values compete, where rules come in, and how an answer is kept up to date.

Dialog's query language is in the family of [Datalog](https://en.wikipedia.org/wiki/Datalog). A question is a set of patterns with blanks in them, and the answer is every way of filling the blanks from the facts.

The list is as the last chapter left it: oat milk and eggs from the market, both in the basket, and bread and flour from the bakery. The eggs are tagged for breakfast, and for this chapter Bob tags them for baking once more.

## Patterns over facts

The smallest question is one fact with blanks:

```clj
(?item :grocery/name ?name)
```

It matches every fact of the relation `demo.grocery/name` and fills `?item` and `?name` from each one, so it answers with four names.

`_` is a blank with no name. In the place of the entity it means any, and the answer still shows which:

```clj
(_ :grocery/tag* "baking")
```

```clj
(item:2 :grocery/tag* "baking")
```

A question of several patterns is a `query`. It says first the fact that an answer is, in `(deduce …)`, and the patterns follow. This asks for what is bought at the bakery:

```clj
(query
  (deduce (?item :my/at-bakery ?name))
  (?item :grocery/name ?name)
  (?item :grocery/shop shop:bakery))
```

```clj
(item:3 :my/at-bakery "Bread")
(item:4 :my/at-bakery "Flour")
```

Both patterns say `?item`, so a name counts only where the same entity has the bakery as its shop. That is all a join is. Nothing declares that items belong to shops, and no key ties two tables together. Two patterns share a blank, and any two relations can be asked about together this way, whoever wrote them.

A pattern can also follow a value. Where the value of one fact is an entity, the same blank can stand as the value in one pattern and as the entity in the next:

```clj
(query
  (deduce (?item :my/bought {:name ?name :shop ?where}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where))
```

```clj
(item:1 :my/bought {:name "Oat milk, 1 L" :shop "Market"})
(item:2 :my/bought {:name "Eggs" :shop "Market"})
(item:3 :my/bought {:name "Bread" :shop "Bakery"})
(item:4 :my/bought {:name "Flour" :shop "Bakery"})
```

The first pattern names two relations of one entity, which is short for two patterns that share `?item`.

## What an answer is

A query is a [rule](./model.md#a-rule) that is asked once and not kept. Its `(deduce …)` means what it means in a rule: the fact is filled in from the patterns, once for each way they hold. A query worth keeping becomes a rule by writing `rule` in place of `query`, and giving what it deduces a concept.

Nothing of a query is stored. The relation it answers with, `:my/at-bakery`, is its own. It needs no concept, and no other question sees it. Where a query uses the name of a relation there is, its answer holds what the query deduces and none of the facts stored under that name.

Every answer is a fact, so it is about an entity, and a plain name says one value of it, as everywhere. A star says every one. A shop sells several things:

```clj
(query
  (deduce (?shop :my/sells* ?name))
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name))
```

```clj
(shop:bakery :my/sells* "Bread")
(shop:bakery :my/sells* "Flour")
(shop:market :my/sells* "Eggs")
(shop:market :my/sells* "Oat milk, 1 L")
```

Without the star this query is refused, and the message says to write it. Equal answers are one answer: `(query (deduce (?shop :my/used true)) (_ :grocery/shop ?shop))` gives each shop once, however many items it has.

A query gathers as a rule does. `(count ?item)` is how many there are for the entity in front, here for each shop:

```clj
(query
  (deduce (?shop :my/items (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop))
```

```clj
(shop:bakery :my/items 2)
(shop:market :my/items 2)
```

The pattern `(?shop :shop/name _)` says which shops there are, whether or not they have items, so a shop with none would be there with `0`. Without such a pattern the query is refused, and the message shows one to add. [Definitions](./definitions.md#the-rule-and-the-view) has the whole rule.

`(distinct ?x)` gathers the set, and `(max ?x)` and `(min ?x)` give the greatest and the least. A count of everything is about no item, so it names an entity of its own: `(query (deduce (list:all :my/items (count ?item))) (?item :grocery/name _))` counts them all.

## One value, or every one

An item has one name, and may have several tags. Dialog stores both the same way, as facts, and a question says which it means where it names the relation.

A plain name asks for one value. If two are stored, because Alice and Bob each wrote a name before they synced, the read runs the **election** of the [Sync](./sync.md#when-both-change-the-same-thing) chapter and gives the winner. Every replica elects the same one.

A star asks for every value:

```clj
(item:2 :grocery/tag* ?tag)
```

```clj
(item:2 :grocery/tag* "baking")
(item:2 :grocery/tag* "breakfast")
```

`(item:2 :grocery/tag ?tag)`, without the star, gives one of the two, the last written.

Between one and all, a question can pick by rank. `(max ?x)` in what it concludes takes the greatest of the values its conditions find and `(min ?x)` the least:

```clj
(query
  (deduce (my:row :my/row* {:tag (max ?tag)}))
  (item:2 :grocery/tag* ?tag))
```

```clj
{:tag "breakfast"}
```

The relation keeps every fact, and the `select` says which value it wants. [When Both Change Something](./converging.md#how-many) uses this for an amount two people both have a say in.

A number is compared the way the relation's type reads it (see [Facts](./facts.md#numbers)). A question for a quantity of `2` through a relation whose concept says `natural` also finds a stored `2.5`, because that is what a reader of the relation sees there.

A condition can also ask for an order, `(?quantity > 2)` or `(?one < ?other)`. Two numbers of any types have one, and so do two texts and two entities. A text is never before or after a number, so a question that compares the two is refused, and the error says what each side is.

A value can be a set itself, and a pattern takes it apart by its members. `#{?a ?b}` is met by a set of two, whatever they are, and by no other:

```clj
(concept :grocery/pair :the demo.grocery/pair :as any)
(assert (item:2 :grocery/pair #{"flour" "yeast"}))
(query
  (deduce (item:2 :grocery/either* [?a ?b]))
  (item:2 :grocery/pair #{?a ?b}))
```

```clj
(item:2 :grocery/either* ["flour" "yeast"])
(item:2 :grocery/either* ["yeast" "flour"])
```

A set has no order, so each of the two is `?a` once. With one written out, `#{"flour" ?b}`, there is one answer. `#{"flour" ... ?rest}` is met by a set of any size that has `"flour"` in it, and `?rest` is the set of the others.

`collection-member` gives each member, or each item of a tuple, a row of its own: `(?tags collection-member ?tag)`. A record there is read as in a fact, so `(?tags collection-member {:name ?name})` takes every member with a `:name`, whatever else it holds.

## What may be missing

A pattern asks for a fact, so an item without that fact is not in the answer. Bread and flour have no `:grocery/done`:

```clj
(?item :grocery/name ?name :grocery/done ?done)
```

```clj
(item:1 :grocery/name "Oat milk, 1 L" :grocery/done true)
(item:2 :grocery/name "Eggs" :grocery/done true)
```

Storage never records that a relation has no value (see [Facts](./facts.md#nothing-is-ever-null)). So a question says what it means about a value that may not be there. `(option ?done)` keeps the item either way, and the answer leaves the value out where there is none:

```clj
(?item :grocery/name ?name :grocery/done (option ?done))
```

```clj
(item:1 :grocery/name "Oat milk, 1 L" :grocery/done true)
(item:2 :grocery/name "Eggs" :grocery/done true)
(item:3 :grocery/name "Bread")
(item:4 :grocery/name "Flour")
```

`(unless …)` asks for the opposite, that nothing matches:

```clj
(query
  (deduce (?item :my/missing ?name))
  (?item :grocery/name ?name)
  (unless (?item :grocery/done true)))
```

```clj
(item:3 :my/missing "Bread")
(item:4 :my/missing "Flour")
```

[Definitions](./definitions.md#what-may-be-missing) has the whole of it, with a concept that says a relation may be missing.

## Planning

Before running a question, Dialog decides how to match its patterns. Each pattern has a cost, and the cost depends on which of its parts are already known. A pattern with only its relation known has to scan a whole run of AEV. A pattern whose entity is known is a short lookup in EAV. At each step, the planner picks the cheapest pattern it can run given the blanks filled so far. The order the patterns were written in plays no part.

Which index a pattern reads follows directly from the [Keys](./keys.md) chapter: if the entity is known, EAV; if not, but the value is, VAE; otherwise AEV. For `(?item :grocery/name ?name :grocery/done ?done)`, both patterns know only their relation, so both are AEV scans. AEV sorts each relation's run by entity, so Dialog walks the two runs side by side and joins them on the entity, like a zipper. In the figure the oat milk holds two names, as it did after the merge in [Sync](./sync.md#when-both-change-the-same-thing):

<figure class="dg">
<svg class="dg" viewBox="0 0 640 244" width="640" height="244" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Two AEV scans sorted by entity, walked in step and joined on the entity">
<defs><marker id="p-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="10" y="20">1. two scans of AEV, both sorted by entity</text>
<text class="title" x="400" y="20"></text>
<text class="small muted" x="10" y="40">01 demo.grocery/name …</text>
<text class="small muted" x="420" y="40">01 demo.grocery/done …</text>
<rect class="entity" x="10" y="50" width="70" height="22"/>
<text class="entity" x="45.0" y="65" text-anchor="middle">item:1</text>
<rect class="value" x="84" y="50" width="130" height="22"/>
<text class="value" x="149.0" y="65" text-anchor="middle">&quot;Oat milk, 1 L&quot;</text>
<rect class="entity" x="10" y="76" width="70" height="22"/>
<text class="entity" x="45.0" y="91" text-anchor="middle">item:1</text>
<rect class="value" x="84" y="76" width="130" height="22"/>
<text class="value" x="149.0" y="91" text-anchor="middle">&quot;Soy milk&quot;</text>
<rect class="entity" x="10" y="102" width="70" height="22"/>
<text class="entity" x="45.0" y="117" text-anchor="middle">item:2</text>
<rect class="value" x="84" y="102" width="130" height="22"/>
<text class="value" x="149.0" y="117" text-anchor="middle">&quot;Eggs&quot;</text>
<rect class="entity" x="420" y="50" width="70" height="22"/>
<text class="entity" x="455.0" y="65" text-anchor="middle">item:1</text>
<rect class="value" x="494" y="50" width="60" height="22"/>
<text class="value" x="524.0" y="65" text-anchor="middle">true</text>
<rect class="entity" x="420" y="76" width="70" height="22"/>
<text class="entity" x="455.0" y="91" text-anchor="middle">item:2</text>
<rect class="value" x="494" y="76" width="60" height="22"/>
<text class="value" x="524.0" y="91" text-anchor="middle">true</text>
<line class="dashed" x1="218" y1="61" x2="416" y2="61"/>
<line class="dashed" x1="218" y1="113" x2="416" y2="87"/>
<text class="small muted" x="318" y="140" text-anchor="middle">walk both runs in step,</text>
<text class="small muted" x="318" y="154" text-anchor="middle">matching on the entity</text>
<text class="title" x="10" y="158">2. rows out</text>
<text class="small muted" x="10" y="176">item:1 has two names; a name has one value, so the election picks one</text>
<rect class="entity" x="10" y="186" width="70" height="22"/>
<text class="entity" x="45.0" y="201" text-anchor="middle">item:1</text>
<rect class="value" x="84" y="186" width="130" height="22"/>
<text class="value" x="149.0" y="201" text-anchor="middle">the elected name</text>
<rect class="value" x="218" y="186" width="60" height="22"/>
<text class="value" x="248.0" y="201" text-anchor="middle">true</text>
<rect class="entity" x="10" y="212" width="70" height="22"/>
<text class="entity" x="45.0" y="227" text-anchor="middle">item:2</text>
<rect class="value" x="84" y="212" width="130" height="22"/>
<text class="value" x="149.0" y="227" text-anchor="middle">&quot;Eggs&quot;</text>
<rect class="value" x="218" y="212" width="60" height="22"/>
<text class="value" x="248.0" y="227" text-anchor="middle">true</text>
</svg>
</figure>


When one pattern is much narrower than the other, as `(?item :grocery/shop shop:bakery)` was above, the planner drives from that pattern instead and looks up each row's other relations in EAV. Either way, every step is a range scan over sorted keys, streamed. A question never loads a whole index. On a phone that has fetched only part of the tree, a question fetches the nodes along the ranges it reads, and never the whole tree.

## Rules

A rule derives facts from other facts. The data model has three, and a question reads what they deduce as if it were stored:

```clj
(?item :grocery/left true)
```

```clj
(item:3 :grocery/left true)
(item:4 :grocery/left true)
```

Nothing stores `:grocery/left`. When the question is asked, Dialog finds the rules that deduce that relation, and their conditions become more patterns to plan: what is left reads a line of the list, and a line reads a name, a shop and whether the item is done. The answer is worked out from the stored facts each time, which is why it cannot fall out of step with them.

What a rule derives is a fact in a relation, like the ones an app asserts. So any question or rule that reads the relation sees the derived values beside the stored ones, and not only the one the rule was written for.

Rules are stored as facts in the tree, under `dialog.rule/`. So a rule syncs with the data like everything else. When Bob's phone pulls Alice's rule, his questions start using it.

A rule is named by a hash of what it means, not of the text its author wrote. Before hashing, its variables are renamed by where they appear and its patterns are put in order. Two people who write the same rule with different variable names store one rule. That canonical form is what is stored and run, and the names an author chose are no part of it (see [Definitions](./definitions.md#compiling)).

These rules deduce, and what they deduce is worked out when a question is asked. A rule can also write, and its writes are part of a commit. The [next chapter](./commands.md) is about those.

### Rules that say "not"

A rule can ask for something to be absent with `unless`. An optional read, and a pick like `max`, ask the same kind of question, since "the greatest one" means "this one, and nothing greater". So does reading an attribute that holds one value at a fixed value, such as "done is true": it asks which value won, and so that no other did.

An `unless` takes one fact, and that fact may say several things of its entity. The two spellings below ask different questions of the same words:

- `(unless (?t :item/tag "breakfast" :item/done true))` is one fact. It leaves out an item that is tagged breakfast *and* done, and keeps one that is only one of them.
- `(unless (?t :item/tag "breakfast")) (unless (?t :item/done true))` are two. An item that is *either* is left out.

Two facts in one `unless` are refused, and the error shows both spellings to choose from.

A query is the rule it would be, so an `unless` takes no record or list apart in either: `(unless (?x :shop/place {:city "Oslo"}))` is refused, and the error shows what to write, `(?place = {:city "Oslo"}) (unless (?x :shop/place ?place))`, or a rule to ask for it in.

Absence is only well defined once everything that could be there has been derived. Usually that is easy: Dialog derives what a rule tests in full before running the rule. It stops being possible when rules form a loop through such a test, where a rule tests for the absence of something that depends on what the rule itself deduces. No single author has to write that loop. Alice and Bob can each write rules that are fine alone and close a loop when their replicas merge.

Dialog refuses a commit that closes such a loop, with an error that names the attributes on it and the test. It cannot refuse what arrives by sync. There it sets one rule of the loop aside instead, and evaluates the rest. It picks the rule stored last. Last goes by the commits that stored the rules, not by when they reached a replica, so every replica picks the same one. So replicas with the same history set aside the same rule and agree on every answer. A rule that is set aside comes back by itself once the loop is broken, and a question can ask which rules are set aside by reading `dialog.rule/quarantined`.

## Subscriptions

A list on screen should update when the data does. A subscription keeps a question live. It remembers which key ranges the last evaluation read. Each time the app polls it after the branch's head moves, it compares the old and new trees, again skipping every subtree whose hash matches, and looks at whether any change falls inside those ranges. If none does, the list stays as it is and nothing is run again. If some do, it derives again only the entities that changed when the question allows it, and runs the whole question again when a rule changed. The app receives what was added and what was removed.

So when Alice's merge arrives on Bob's phone, the difference between the two roots is small, the list's ranges catch the renamed milk, and one row updates. [The View](./view.md#drawing-it) draws a page from exactly this.

## Asking from Rust

A program that embeds Dialog can hand it the notation as text, as every example above does. It can also ask in Rust, with types in place of names. There a relation is an **attribute**, and a named shape of several attributes of one entity is a **concept**:

```rust
mod grocery {
    /// The name of a grocery item.
    #[derive(dialog_query::Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
    #[domain("demo.grocery")]
    pub struct Name(pub String);

    /// Whether the item has been picked up.
    #[derive(dialog_query::Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
    #[domain("demo.grocery")]
    pub struct Done(pub bool);
}

#[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Item {
    pub this: Entity,
    pub name: grocery::Name,
    pub done: grocery::Done,
}
```


The domain comes from `#[domain]` and the name from the type, kebab-cased, so `grocery::Name` is an attribute over the relation `demo.grocery/name`. The doc comment becomes its description and the wrapped type its value type: a `String` declares `text`, a `bool` declares `boolean`, and a Rust number declares the number type of its own width, so a `u8` declares `natural:8`. An attribute reads one value, the newest, unless it says `#[cardinality(many)]`, which is the star of the notation said once for the type. A field can be optional, `quantity: Option<grocery::Quantity>`, which is `(option ?quantity)`.

Each field of the concept is one pattern, and `this` is the entity they share. Querying for `Item` with blanks in every field is the two-pattern question the planner zipped above:

```rust
use dialog_query::query::Output;

let items: Vec<Item> = branch
    .query()
    .select(Query::<Item> {
        this: Term::var("this"),
        name: Term::var("name"),
        done: Term::var("done"),
    })
    .perform(&operator)
    .try_vec()
    .await?;
```


A concept is a way of reading facts, not a table. The facts do not know which concepts they belong to. Any entity with a `demo.grocery/name` and a `demo.grocery/done` is an `Item`, and a second app can declare its own concept over the same relations without asking the first. Writing an `Item` asserts its facts, one for each field. A rule written in Rust that derives a concept derives one fact for each field too, where a `deduce` in the notation names one relation, whose value may be a [record](./model.md#a-rule).

Attributes and concepts have identities of their own. An attribute is named by a hash of what it means: the relation it reads, its type and its cardinality. A concept is named by a hash of the attributes its fields hold, and whether each is optional. Descriptions and field names are left out, so rewording a description or renaming a field changes no name. The names are entities, written `the:…` and `concept:…`, so two apps that declare the same attribute have declared the same thing.

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_queries.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-notation/tests/guide_queries.rs). The query engine is [`dialog-query`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-query): concepts in `src/concept`, the planner in `src/planner.rs`, rules in `src/rule.rs`, and the identities of attributes, concepts and rules in `src/identity.rs` and `src/rule/canonical.rs`, built on [`merkle-reference`](https://github.com/dialog-db/dialog-db/tree/main/rust/merkle-reference). The attribute and concept derives are in [`dialog-macros`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-macros). Choosing an index for a pattern is `selector_range` in [`dialog-corpus/src/tree.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-corpus/src/tree.rs). Subscriptions are [`branch/subscription.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-repository/src/repository/branch/subscription.rs) in `dialog-repository`.

</div>
