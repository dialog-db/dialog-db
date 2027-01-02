# Facts

Everything Dialog stores is a fact. A fact is one small statement about one thing, and it always has the same three parts:

<figure class="dg">
<svg class="dg" viewBox="0 0 640 120" width="640" height="120" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="A fact: the demo.grocery/name of item:1 is Oat milk">
<text class="label muted" x="20" y="52">the</text>
<rect class="attribute" x="50" y="30" width="200" height="34"/>
<text class="attribute" x="150" y="52" text-anchor="middle">demo.grocery/name</text>
<text class="label muted" x="266" y="52">of</text>
<rect class="entity" x="292" y="30" width="100" height="34"/>
<text class="entity" x="342" y="52" text-anchor="middle">item:1</text>
<text class="label muted" x="408" y="52">is</text>
<rect class="value" x="430" y="30" width="150" height="34"/>
<text class="value" x="505" y="52" text-anchor="middle">"Oat milk"</text>
<path class="wire" d="M50,74 v4 H250 v-4"/>
<text class="label small" x="150" y="96" text-anchor="middle">attribute</text>
<path class="wire" d="M292,74 v4 H392 v-4"/>
<text class="label small" x="342" y="96" text-anchor="middle">entity</text>
<path class="wire" d="M430,74 v4 H580 v-4"/>
<text class="label small" x="505" y="96" text-anchor="middle">value</text>
</svg>
</figure>

Read aloud, it is a sentence: *the grocery name of item 1 is "Oat milk"*. Dialog's own vocabulary follows that sentence. The attribute is called `the`, the entity `of`, and the value `is`.

A grocery list is a pile of such sentences. Alice's list, after she adds two items, looks like this:

| the | of | is |
|---|---|---|
| `demo.grocery/name` | `item:1` | `"Oat milk"` |
| `demo.grocery/done` | `item:1` | `false` |
| `demo.grocery/name` | `item:2` | `"Eggs"` |
| `demo.grocery/done` | `item:2` | `false` |
| `demo.grocery/tag` | `item:2` | `"breakfast"` |

There are no tables and no rows here. An item is whatever facts share its entity. Adding a new kind of information, a quantity say, means writing facts with a new attribute. Nothing else has to change first.

## Entities

An entity is the thing a fact is about. It is named by a URI. Dialog usually derives an entity from the data a thing starts out with: it hashes that data with BLAKE3 and writes the hash as a `did:key:z6Mk…` URI. It has the shape of a public key, but it is only a hash, and no one holds a private key for it. The same starting data always gives the same entity.

Those URIs are long, so this guide writes short ones such as `item:1` instead. Any URI the standard URL parser accepts works as an entity, and Dialog stores it in its normalized form.

An entity carries no data of its own. It exists only as long as some fact mentions it.

## Relations and attributes

The middle part of a fact says what the fact is about the entity. What a fact stores there is a name, like `demo.grocery/name`, and that name is called a **relation**: the set of all the facts that share it. It is written as a domain and a name, separated by a slash:

- **The domain** says whose vocabulary the relation belongs to. It is written in reverse domain notation, like the domain authority of an [AT Protocol NSID](https://atproto.com/specs/nsid): `demo.grocery` stands for `grocery.demo`. Two apps that both say `name` do not collide, because their domains differ. A domain is lowercase letters, digits, hyphens and dots.
- **The name** is lowercase kebab-case: letters, digits and hyphens, starting with a letter, like `name` or `picked-up-at`.

The whole relation is at most 64 bytes. This guide uses the domain `demo.grocery`.

A relation is a name and nothing more. It does not say what type its values have, or how many of them an entity has. An app says that when it declares an **attribute**, which is a relation together with how to read it:

- a **description**, for people reading the data;
- the **value type**, such as `text:` or `boolean:`;
- a **cardinality**: how many of an entity's facts in the relation the attribute holds.

The cardinality an attribute gets unless it says otherwise is one: a read returns the newest fact, so the attribute reads one value. Cardinality many reads every fact, so the attribute reads many. A grocery item has one name and one done flag, and any number of tags: the name and the done flag have cardinality one, the tags cardinality many. A read can also pick by rank, the greatest or the least (see [Queries](./queries.md#one-value-or-every-one)).

Two apps can declare different attributes over the same relation, one reading a quantity as a whole number and another as it is. The facts do not change. Most of this guide can say attribute for both, since the grocery list reads each relation one way. The indexes in the next chapter do too: the relation's place in a key is called the attribute, which is where EAV, AEV and VAE get their A.

Domains that start with `dialog.` are reserved. An app must not assert or retract facts in them, and Dialog rejects a transaction that tries. They are reserved so that Dialog can keep its own things in the same tree as an app's data, as facts, with no risk that the two collide: rules, the record of each commit, stored assets, and other bookkeeping the later chapters describe.

> ℹ️ If you are building something that Dialog itself might adopt one day, do not put it in a `dialog.` domain. Put your own name in front, as in `myorg.dialog.`, so the relation reads `myorg.dialog.presence/cursor`. The facts are yours and cannot collide with anything Dialog adds later, and the name still shows where the idea is meant to end up.

## Values

A value is one of eight types. Each type has a number, and that number is written into every key that holds the value (see [Keys](./keys.md)):

| Type byte | Type | Example |
|---|---|---|
| `00` | `bytes:` | raw binary data |
| `01` | `entity:` | `item:2`, to point at another thing |
| `02` | `boolean:` | `false` |
| `03` | `text:` | `"Oat milk"` |
| `07` | `record:` | opaque structured bytes |
| `08` | `symbol:` | `'demo.grocery/done`, a name used as a value |
| `09` | `number:` | `2`, `-3`, `1.5` |
| `16` | `composite:` | `{:name "Eggs" :done false}`, a map, a tuple, a list or a set of values |

The types are themselves identified by entities. `text:` is a URI like `item:1`, one that happens to have nothing after its scheme, and it names the type everywhere a type is written down: in an attribute's declaration, in a rule, and in the hash that gives an attribute its identity. So a type is something facts can be about, like anything else. In Dialog's notation a type is written as a word, `text` for `text:` and `natural8` for `natural:8` (see [Definitions](./definitions.md)).

Composite values are new in 0.6, and a replica on an older release cannot read a fact that holds one.

An entity value is how facts link things together. If Bob adds `the demo.grocery/store of item:2 is store:corner-shop`, the item now points at a store, and the store can have facts of its own.

### Symbols

A name written plainly, such as `demo.grocery/done`, refers to something: a relation, a formula or a constraint. A quote before it makes the name itself the value, a symbol, and so does a backtick:

```clj
(concept :shop/sorted-by :the demo.shop/sorted-by :as symbol)

(assert (list:1 :shop/sorted-by 'demo.grocery/quantity))
```

An answer shows it with the quote. The three spellings that look alike are three values: `:demo.grocery/quantity` is an entity, `'demo.grocery/quantity` a symbol and `"demo.grocery/quantity"` a text. A plain name where a value stands is refused.

### Forms

Text in Dialog's notation is made of forms, such as `(shop/buy item:2 2)`, and a form can be a value. A backtick before it says so, under an attribute that takes `any` value:

```clj
(concept :shop/request :the demo.shop/request :as any)
(concept :shop/wanted :the demo.shop/wanted :as entity)

(assert (note:1 :shop/request `(shop/buy item:2 2)))
```

A variable in the form is the value it is bound to. Where a form is read, a variable takes the part that stands in its place, and `... _` takes the parts after it:

```clj
(rule (deduce (?note :shop/wanted ?item))
  (?note :shop/request `(shop/buy ?item ... _)))
```

A form is a list: `` `(1 2) `` is the list of `1` and `2`, and `[1 2]` is a tuple, another value. A name in a form, such as `shop/buy`, is a symbol, and needs no quote of its own there.

A record and a tuple are values without a backtick, so one before them says nothing of its own. Under `any` or a record type, `` `{:name "Eggs"} `` finds what `{:name "Eggs"}` finds: every record with that name, whatever else it holds. The record alone, with nothing beside the name, is `(?item :shop/info ?all) (?all = {:name "Eggs"})`. A record inside the parentheses of a form is a part of the form and is matched whole, unless it says `... _`.

After a quote, `'(shop/buy ?item)`, a variable stands for itself. An answer shows a form this way: `(note:1 :shop/request '(shop/buy item:2 2))`.

### Numbers

Numbers in Dialog have one universal representation, and it can hold a number of any precision. There is no stored integer `2` next to a stored float `2.0`. There is the number two, and `2`, `2.0` and `+2` are three ways of writing it. NaN is not a number, and Dialog refuses it wherever a value comes in.

Types like `integer:`, `decimal:` and `float:` say how an attribute reads the numbers in its relation.

| Type | How it interprets a number |
|---|---|
| `number:` | as it is |
| `decimal:` | as a finite decimal, including whole numbers, at full precision |
| `decimal:2` | rounded down to two places after the decimal point |
| `integer:` | as a whole number |
| `natural:` | as a whole number that is not negative |
| `float:` | as the nearest 64-bit float |
| `natural:8` to `natural:128`, `integer:8` to `integer:128` | the same, fitted to a width |

> ℹ️ A float has no size. For fewer digits, use a decimal with the places you need.

A type has a range, and a number outside it does not fit the attribute's definition. For that attribute the number does not exist, even though it exists in the relation and another attribute over the same relation may read it. Through `natural:8`, a stored `300` or `-1` is simply not there.

A number inside the range is viewed at the precision of the type. A relation holding `4.3` is observed as `4` by an attribute that reads it as `integer:`, and as `4.3` by one that reads it as `float:`. An integer attribute rounds down, so it reads `-4.3` as `-5`.

> ℹ️ Writes go through the same lens. Under cardinality one, asserting `4` through an `integer:` attribute does nothing when the value observed through that attribute is already `4`, so a stored `4.3` stays `4.3`. Asserting `5` replaces the `4.3` with `5`.

A calculation takes its inputs as their types read them. Whole numbers and decimals are added, subtracted and multiplied exactly. Floats are rounded at each step to the nearest 64-bit float, and the next step starts from the rounded number:

| | with `decimal:` | with `float:` |
|---|--:|--:|
| `0.1` + `0.2` | `0.3` | `0.30000000000000004` |
| `10000000000000000` + `1` − `10000000000000000` | `1` | `0` |

So an amount of money is a decimal, and a measured temperature can be a float.

A rule's result goes through the lens of the field it is written into. A result outside the field's type is not concluded and not written, so no reader of the relation sees it, through any lens. If `?x` is a `natural8` read of `200`, then `(deduce {:when #{(?p :a/n8 ?x) ([?x 100] math-sum ?r)} :assert #{(?p :total/n8 ?r)}})`, where `:total/n8` is a `natural8` field, concludes nothing for that row: `300` is no `natural8`. Nothing wraps around to `44`, and nothing is clipped to `255`. The rule simply has no result for that row, as a division by zero has none.

Every natural is an integer, so arithmetic of a `natural:` and an `integer:` is arithmetic of integers, and so is that of a `natural:` and a negative number written out. What it makes is an integer, which a `natural:` field does not take.

A formula of two numbers takes them as a list, in the order you would say them: `([?total ?paid] math-difference ?left)` is the total minus what was paid, and `([?total ?people] math-quotient ?share)` is the total divided by the people. With `?n`, a `natural:`, at `7`, and `?i`, an `integer:`, at `-3`:

| formula | result |
|---|--:|
| `([?n ?i] math-sum ?r)` | `4` |
| `([?n ?i] math-difference ?r)` | `10` |
| `([?i ?n] math-difference ?r)` | `-10` |
| `([?n ?i] math-product ?r)` | `-21` |
| `([?n ?i] math-modulo ?r)` | `1` |
| `([?i ?n] math-modulo ?r)` | `-3` |

The remainder `math-modulo` gives has the sign of the number that is divided:

| | by `3` | by `-3` |
|---|--:|--:|
| `7` | `1` | `1` |
| `-7` | `-1` | `-1` |

An integer has 128 bits and a sign, so it ends at 2^127 - 1. A result past either end is no result for that row, and neither is one of a natural above that end and an integer.

The size of a type is how its numbers are read, and not how they are computed. The `300` of `200`, read as a `natural8`, and `100` is the number `300` wherever no sized field holds it: in the rows of an answer, in a field of `any`, and in the next formula. What a formula makes is compared by its value with what another premise reads, so where `:a/n8` reads a stored `0.5` as `0`, `(?p :a/n8 ?r)` does not hold with a formula that makes `0.5`.

Sized types do not mix this way yet: a `natural:8` and an `integer:` in one formula are refused when the rule is checked.

Each read of a variable sees a number through its own attribute's lens, and two reads of one variable meet where what they see is one number. An attribute whose type is not declared, read as `any`, has no lens: it gives each number as it is stored, whatever else reads the variable. So where `:a/any` holds `4.3` and `:a/n`, a `natural:`, holds `4`, `(?p :a/any ?v) (?p :a/n ?v)` does not hold: `4.3` is not `4`. Where `:a/any` holds `4.0` it does. The type the other read gives still says which kinds of value `?v` can be: a text in `:a/any` matches nothing there. Nor does the field a rule writes `?v` into decide whether they meet: it sees, through its own lens, the number they met in. `(rule (deduce (?p :a/n ?v)) (?p :a/any ?v) (?p :a/other ?v))` with `3.5` in both concludes `3`, and with `3.5` in one and `3` in the other concludes nothing. Two variables tied by `=` meet as one variable does. The order the premises are written in does not matter. Arithmetic of such a variable, and a number written out tied to it, are accepted beside a `float:`; beside an `integer:` or a `natural:` they are refused when the rule is checked, for now. A variable that nothing gives a lens reads values as they are stored. Uses that cannot share a lens, such as a variable read through `float:` and through `integer:` in one arithmetic formula, or `0.5` added to a variable read as an `integer:`, are refused when the rule is checked, before anything is stored.

The type belongs to the variable, not to the premise it is written in. It chooses among the values an attribute holds before one of them is elected, wherever the rule reads the variable, under `unless` too. Say `:c/one`, a one-valued attribute typed `any`, was given `"x"` and then `5`. `(?t :c/one ?v)` alone reads `5`. In `(deduce {:when #{(?t :c/any (text ?v)) (?t :c/one ?v)} :assert #{(?t :out/v* ?v)}})` the variable is text, so `:c/one` is read as text too and answers `"x"`, whichever premise comes first. Another variable tied by `(?v = ?w)` is the same value, so it is text as well. A type written outside an `unless` reaches inside it, so `(unless (?t :c/one ?v))` fails exactly where `(?t :c/one ?v)` in its place would hold: with `(?t :c/any (text ?v))` beside it, it asks whether `"x"` is the text of `:c/one`, though `5` is newer. One written inside does not reach out: it says nothing of the rows that are left. To ask whether the current value is text, read the current value in a rule of its own, where nothing gives it a type, and read what that rule concludes: with `(deduce {:when #{(?t :c/one ?v)} :assert #{(?t :out/current* ?v)}})`, the premises `(?t :c/any (text ?v)) (?t :out/current* ?v)` answer nothing for `t`.

A variable can also be typed by the cases it may be, `(?t :todo/state (#[:done :todo] ?state))`. `#[:done :todo]` is the type of a value that is one of these, and is short for `(variant :done :todo)`, as `'x` is for `(quote x)`. A concept declares it the same way, `(concept :todo/state :the demo.todo/state :as #[:done :todo])`. It is a type like any other: the value is chosen among the listed cases before one is elected. The order the cases are written in ranks them (see [below](#the-order-of-a-choice)). A value written out is different: it has a type too, and is compared with the value elected among those of its type. If two replicas each set the state of a card, one to `:draft` and one to `:published`, and `:published` is elected, then `(?t :x/state (#[:draft] ?v))` answers `:draft`, while `(?t :x/state :draft)` answers nothing. Had the other been the text `"draft"` instead, under an attribute typed `any`, each written out would be found, since a text and a keyword do not compete there. A type or a listing on a member of a record does not choose yet: `(?t :x/card {:state (#[:draft] ?v)})` elects the record first, and answers nothing where the elected one's state is `:published`. The listing is part of the rule that is stored, so the rule answers only those cases on every replica, whatever another concept stores under the attribute.

Such a type can also stand as a condition of its own, beside the one that reads the value. `(?t :todo/state ?state) (#[:doing :todo] ?state)` finds what is doing or to do, and `(?t :x/note ?note) (text ?note)` the notes that are text. It gives the variable no value, so something else has to read it. Under `unless` it says which values to leave out: `(unless (#[:doing :todo] ?state))`.

#### The order of a choice

The cases of a choice are written from the least to the greatest. With

```clj
(concept :todo/state :the demo.todo/state :as #[:open :doing :done])
```

`(?state > :open)` holds of `:doing` and `:done`, `(max ?state)` is `:done` wherever there is one and `(min ?state)` is `:open`, and the list `[... (list ?title :by ?state)]` has what is open first. `<`, `<=` and `>=` go by the same order. A case the choice does not list, `(?state > :dnoe)`, is refused. So is a comparison of two choices that list the cases they share in two orders; one that lists some cases of the other, in the same order, compares with it.

Cases can also be written where a value is read, `(?todo :todo/state (#[:open :done] ?state))`. Where the concept lists no cases, as one typed `any` does, they rank as they are written there. Where it does, its order is the one that ranks. Written in another order, `#[:done :open]`, they still say which cases to read, and `(?state > :open)` beside them is refused, since there would be two orders to go by.

The concept keeps the order, so a text that only uses `:todo/state` goes by it too. Write the concept with its cases in another order and that order takes the place of the one before, with a warning. It is the same concept, and its facts stay as they are.

A rule keeps the order it was written with. When you add a case to the concept, or move one, apply each rule that ranks by it again. Until then it goes by the cases it knew.

Two replicas may write one concept in two orders without having heard of each other. Once they have synced, neither order is the concept's: on both, a text that ranks by it is refused and says so, until one of them writes the concept again. Everything else about the concept works as before, and so does every rule that is stored.

#### What a rule writes into a choice

A rule that writes a variable into a concept listing its cases reads it by those cases, as if the listing were written on the read. Say the concept of `:out/state*` lists `#[:done :todo]`. Then `(rule (deduce (?t :out/state* ?v)) (?t :todo/state ?v))` is the same rule as `(rule (deduce (?t :out/state* ?v)) (?t :todo/state (#[:done :todo] ?v)))`, and concludes no other case, whatever a peer stores under `:todo/state` later. The same goes for what a rule asserts, and for a value of an attribute typed `any`. One read as an `entity` or a `keyword` is refused, though: it was given a type, and the type is wider than the listing. What a rule retracts is not narrowed for you: where the variable is read as `any`, or by a concept that lists more, the rule is refused. In both cases you write the listing on the read.

A case the listing does not have counts as missing, so a `coalesce` gives its fallback for it. With `(?t :todo/state (option ?s)) ({:value ?s :default :todo} coalesce ?v)`, a card whose stored state is `:huge` is concluded as `:todo`. To tell such a card from one with no state, read the state in a rule that writes into no listing. A value can also be typed as a record, `(?t :c/any ({:title text :note (option text)} ?card))`: a record that has a text under `:title`, and under `:note` a text or nothing. A concept that says it holds a record is read whole by that type, without your writing it, and what is stored there of another type is no match. A record with more members is a match.

A question for the state itself, `(?t :todo/state ?s)`, leaves out a card whose state the listing does not have. So does one that reads a listed member of a record by its name, `(?t :x/card {:state ?s})`. A member the pattern does not name is held to nothing: `(?t :x/card {:title ?title})` answers whatever the state is. To see what is stored, unlisted cases too, read the attribute through a concept that says `any`.

Dialog works this way so that apps using different lenses on the same relation can share it. An app with lower precision does not destroy detail that an app with higher precision cares about, because writing back what it read changes nothing. And the app with lower precision still observes the data at the level of precision it is able to handle, instead of failing on a number it did not expect.

#### Decimal amounts

Say Alice keeps track of what a litre of oat milk costs. The price at the corner shop this week is `4.369`. Alice wants to compare prices down to a tenth of a cent. Bob keeps a shopping list in dollars and cents.

| the | of | is |
|---|---|---|
| `demo.grocery/price` | `item:1` | `4.369` |

Alice's app reads the price as `decimal:` and gets `4.369`. Bob's reads it as `decimal:2` and gets `4.36`. The `2` counts places after the decimal point. It puts no limit on how many digits come before it. Bob's app rounds down, just as an app reading whole numbers does. It reads `-4.369` as `-4.37`.

The price has cardinality one. If Bob writes back the `4.36` he read, Alice still sees `4.369`. If he changes the price to `4.50`, both see the new price. And if he tries to assert `4.369` himself, Dialog refuses the assertion. He can only assert a price in whole cents.

A decimal type reads every finite number with up to 271,291 places after the point. `decimal:` reads it as it is, and `decimal:2` rounds it down to two places. Two kinds of number are not there for an attribute declared `decimal:` or `decimal:2`, the way `300` is not there through `natural:8`. One is infinity, which has no decimal. The other is a number with more places than that. Dialog refuses to commit one an app writes, so it arrives from a peer, or from a rule that copies a peer's, and every decimal app reads it the same way: as not there. An attribute that reads the price as `integer:` leaves it out too, while one that reads it as `float:` sees it.

> ℹ️ In JSON, Alice can write the price as `{"decimal:": "4.369"}`. That way the digits reach Dialog without a JSON reader first rounding the number to a float.

#### Dividing a price

Say the shop sells eight eggs for a dollar. A [rule](./queries.md#rules) that works out the price of one egg divides `1` by `8` and gets `0.125`. That fits `decimal:3` exactly. At `decimal:2` the rule has a choice to make. Is an egg worth `0.12` or `0.13`?

Now say the shop sells three eggs for a dollar. However many places the rule keeps, there is always another `3`. And if the rule reads the number of eggs from a fact, Dialog cannot tell ahead of time which division it will have to do. In either case, as with the half cent above, Dialog refuses to compile the rule until it says how to round.

Here is the part of a rule that works out the price of an egg when three cost two dollars. It is written in JSON, since the notation has no spelling for decimals yet. The rule declares `price` as `decimal:2`, so it already says *where* to round. The division says *how*.

```json
{
  "assert": "decimal/quotient",
  "where": {
    "of": 2,
    "by": 3,
    "round": "nearest",
    "is": { "?": { "name": "price" } }
  }
}
```

The price comes to `0.67`. With `"floor"` it would come to `0.66`. The difference between rounding down and dropping the extra digits shows up when the number is negative.

| How to round | `0.125` to cents | `-0.125` to cents |
|---|---|---|
| `"nearest"`, with ties away from zero | `0.13` | `-0.13` |
| `"floor"`, down | `0.12` | `-0.13` |
| `"truncate"`, toward zero | `0.12` | `-0.12` |

A rule can also say where to round an intermediate result by putting `"places": 2` alongside `"round": "nearest"`. The same choice comes up with `decimal-sum`, `decimal-difference` and `decimal-product` whenever the result might have more places than the field allows. Each formula takes its first number as `of`, its second under its own name, and gives its result as `is`:

| Formula | Computes | Second number |
|---|---|---|
| `decimal-sum` | `of` + `with` | `with` |
| `decimal-difference` | `of` − `subtract` | `subtract` |
| `decimal-product` | `of` × `times` | `times` |
| `decimal-quotient` | `of` ÷ `by` | `by` |

Where Dialog can prove the exact result fits, the rule needs no rounding. Adding two `decimal:2` prices fits `decimal:2`, and their product fits `decimal:4`. Where the field is plain `decimal:`, it says nothing about where to round, so a rule that rounds into it gives `"places"` as well as `"round"`.

A query that uses `decimal-avg` to find the average price adds up the prices exactly and rounds just once, when it divides by the count. It gives both choices together, as in `"apply": {"decimal-avg": {"places": 2, "round": "nearest"}}`.

## Saying things: assert and retract

An app never edits a fact in place. Facts cannot change. Instead, an app asserts and retracts whole facts:

- **Assert** says *"this is true."* It adds the fact.
- **Retract** says *"this is no longer true."* It removes the fact.

What an assertion does to the facts already there depends on the attribute's cardinality. Under many, the new fact joins the others. Under one, the new fact supersedes one fact: the newest, the one a read would have returned. Asserting that the eggs are done removes the fact that they were not.

Here is item 2 changing under two assertions and a retraction. Each panel shows the item's facts after the change above it:

<figure class="dg">
<svg class="dg" viewBox="0 0 720 232" width="720" height="232" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Item 2 under two assertions and a retraction">
<text class="title" x="10" y="18">Assert tag "dairy-free"</text>
<rect class="shade" x="10" y="30" width="220" height="150" rx="4"/>
<text x="20" y="56">name  "Eggs"</text>
<text x="20" y="80">done  false</text>
<text x="20" y="104">tag   "breakfast"</text>
<rect class="value" x="16" y="113" width="208" height="24"/>
<text x="20" y="130">tag   "dairy-free"</text>
<text class="small muted" x="20" y="200">Tags can have many values:</text>
<text class="small muted" x="20" y="214">both stay.</text>
<text class="title" x="250" y="18">Assert done true</text>
<rect class="shade" x="250" y="30" width="220" height="150" rx="4"/>
<text x="260" y="56">name  "Eggs"</text>
<rect class="value" x="256" y="65" width="208" height="24"/>
<text x="260" y="82">done  true</text>
<text x="260" y="104">tag   "breakfast"</text>
<text x="260" y="128">tag   "dairy-free"</text>
<text class="small muted" x="260" y="200">Done has one value:</text>
<text class="small muted" x="260" y="214">false is superseded.</text>
<text class="title" x="490" y="18">Retract tag "breakfast"</text>
<rect class="shade" x="490" y="30" width="220" height="150" rx="4"/>
<text x="500" y="56">name  "Eggs"</text>
<text x="500" y="80">done  true</text>
<text class="muted" x="500" y="104" text-decoration="line-through">tag   "breakfast"</text>
<text x="500" y="128">tag   "dairy-free"</text>
<text class="small muted" x="500" y="200">Only the named fact goes.</text>
</svg>
</figure>

The stored facts carry no cardinality of their own. It comes from the attribute's declaration, and Dialog applies it twice: when an assertion is written, and again when a query reads the attribute (see [Queries](./queries.md)). A write follows the read. Whatever a reader of the attribute would have seen is what the assertion supersedes, and nothing else. If two devices had each given the eggs a done flag without seeing the other's, a read elects one of the two, and the next assertion supersedes that one. The other stays stored. A read under cardinality one never notices it, and a read under many can still find it.

Retracting a fact that is not there does nothing. Asserting a value that a read already returns writes nothing at all. Asserting a fact that is already there does not make a second copy: two writers asserting the same entity, attribute and value share one stored fact.

## Nothing is ever null

Storage holds only facts that exist. If Bob has not given the eggs a quantity, there is no `demo.grocery/quantity` fact for `item:2`. There is no null, and nothing is written to say a value is missing. Absence is something a query can ask about, not something storage records.

## When a fact became true

The three parts above say what a fact means. A stored fact also carries temporal information: the version of the data that asserted it. That is what lets two replicas tell which change came first, and which facts a retraction or a superseding assertion was meant to remove. It is covered in [Commits and History](./history.md).

<div class="aside">

**An older field.** A stored fact can also have an optional `cause`: the hash of a fact this one was meant to supersede. Older design notes lean on it heavily. Today Dialog uses it only to break ties that versions cannot order, and the real record of what superseded what lives in the history described in [Commits and History](./history.md).

</div>
