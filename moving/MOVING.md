# From the YAML notation to Dialog 0.6's

What each thing the old notation says becomes. Every pair of examples is run by a
test, and both answer the same.

## Before the first example

**Where to write it.** Write the text into a file that ends in `.clj` and run
`tonk eval pets.clj`. It checks every form first, and writes nothing if one is
wrong. In a notebook, a block fenced as `clojure` is a cell.

**A text is a list of forms**, `(what …)`. `;` starts a comment. A variable starts with
`?`, and `_` stands for one nobody needs. An entity is written as its address,
`c:1`.

**Names.** A concept has two, `(concept :person/name :the xyz.tonk.person/name …)`.
The short one, `:person/name`, is what you write everywhere else. The one after
`:the` is what its facts are stored under: keep the one your data has. Write
the long one only where a concept is itself a value, as in a route:
`:route/concept :xyz.tonk.tasks/console`.

**Three words make rules.**

| Word | For what | When it holds |
|---|---|---|
| `(rule (deduce …) …)` | a fact that follows from others. The old `rule!:` with `assert:` | as long as its premises do. Nothing is stored |
| `(induce {:when … :assert …})` | a change. The old `rule!:` with `assert!:` or `retract!:` | once for each time its premises come to hold. It is stored |
| `(view/html …)` | what to draw. The old `view!:` | as `deduce` |

**Where a fact is.** Nothing written means the memory: stored, and synced to
others. `:in :session` is this device until the page is closed: the site's path,
what is open. `:in :channel` is one moment: a command, and its answer. `:in _`
reads all of them. A fact read in another place than it was written is not found,
and nothing says so.

## A concept

Old: a name, and under `with` its fields, each an attribute with its type. New:
**each field is a concept of its own**, and one more for the whole, with a rule
that says where its fields come from.

```yaml
concept!: &person
  description: Someone
  with:
    name: { description: Their name, the: xyz.tonk.person/name, as: text }
  maybe:
    age: { description: Their age, the: xyz.tonk.person/age, as: natural }
```

```clojure
; Their name
(concept :person/name :the xyz.tonk.person/name :as text)
; Their age
(concept :person/age :the xyz.tonk.person/age :as natural)

; Someone
(concept :tonk/person :the xyz.tonk/person :as {:name text :age (option natural)})
(rule (deduce (?this :tonk/person {:name ?name :age (option ?age)}))
  (?this :person/name ?name)
  (?this :person/age (option ?age)))
```

| Old | New |
|---|---|
| `with:`, a field that has to be there | a premise of the rule |
| `maybe:`, one that may be missing | `(option …)` in the type, the rule's head and its premise |
| `description:` | a comment above |
| `attribute!: &person/name` | the same `(concept :person/name …)`: a field has a name already |
| `as: text`, `entity`, `boolean`, `natural`, `bytes` | the same word |
| `as: float:64`, `natural:64` | `float`, `natural` |
| `as: {[symbol]: text}` | `:as {text text}`, below |
| `as: {[position]: entity}`, a list | `:as {position entity}` |
| `pick: :all`, many values | nothing where it is declared. A star where it is used, `:person/tag*` |
| `in: "session:"`, `in: "control:"` | nothing where it is declared. `:in :session`, `:in :channel` where it is used |
| `this: tonk:person`, a concept with an address of its own | none: where a concept is a value, it is the name after `:the`, `:xyz.tonk/person` |

## Writing and removing facts

```yaml
person!:
  this: p:1
  name: "Ann"
  age: 41

person!:
  this: p:2
  name: "Zoe"
```

```clojure
(assert (p:1 :person/name "Ann" :person/age 41))
(assert (p:2 :person/name "Zoe"))
```

The fields are written and not the whole: `:tonk/person` follows from its rule.

An entity without `this:` got an address from its content. Write the address.

## Reading

| Old | New |
|---|---|
| `tonk query person` | `(select (?p :tonk/person ?person))` |
| `person: { this: p:1 }` | `(select (p:1 :tonk/person ?person))` |
| `person: { name: "Ann" }` | `(select (?p :person/name "Ann"))` |

The old concept with no `in:` read everywhere. `(?p :person/name ?name)` reads the
memory alone.

## Many values, and a field that is a collection

```yaml
concept!: &note
  with:
    tag: { description: Its tags, the: xyz.tonk.note/tag, as: text, pick: :all }

concept!: &widget
  with:
    part:
      description: Its parts
      the: "xyz.tonk.widget.part"
      as: {[symbol]: text}

---

note!:
  this: n:1
  tag: "red"

note!:
  this: n:1
  tag: "blue"

widget!:
  this: w:1
  part: { head: "round", tail: "long" }
```

```clojure
(concept :note/tag :the xyz.tonk.note/tag :as text)
(concept :widget/part :the xyz.tonk.widget.part :as {text text})

(assert (n:1 :note/tag* "red"))
(assert (n:1 :note/tag* "blue"))
(assert (w:1 :widget/part {"head" "round"}))
(assert (w:1 :widget/part {"tail" "long"}))
```

To read them:

```clojure
(select (?n :note/tag* ?tag))
(select (?w :widget/part {?key ?value}))
```

The first gives a row for each tag. Without the star, `(?n :note/tag ?tag)`, it gives
one row, with one of them, and a write without it replaces them. **This is the
easiest thing to lose in a move:** a rule that wrote `tag` under a concept with
`pick: :all` needs the star too. The second gives a row for each key, where the
old concept gave one for the whole collection.

## A command and the rule that answers it

Old: a fact for each field, and a rule that reads any of them. New: **one record,
invoked with `!`**. The rule is an `induce`.

```yaml
attribute!: &count
  description: The counter's current value
  the: xyz.tonk.counter/count
  as:  natural

concept!: &counter
  with:
    count: count

command!: &increment
  with:
    subject:
      description: The counter to increment
      the: xyz.tonk.counter.increment/subject
      as:  entity

rule!:
  assert!: counter
  when:
    - assert: increment
      where: { subject: ?this }
    - assert: counter
      where: { this: ?this, count: ?old }
    - assert: math/sum
      where: { of: ?old, with: 1, is: ?count }
```

```clojure
; The counter's current value
(concept :counter/count :the xyz.tonk.counter/count :as natural)

(concept :counter/increment :the xyz.tonk.counter/increment :as {:subject entity})
(induce {:when   #{(_ :counter/increment! {:subject ?this})
                   (?this :counter/count ?old)
                   ({:of ?old :with 1} math-sum ?count)}
         :assert #{(?this :counter/count ?count)}})
```

Invoked by hand: `increment!: { subject: c:1 }` becomes
`(:counter/increment! {:subject c:1})`.

| Old | New |
|---|---|
| `assert!: counter`, every field of the head | under `:assert` the facts that change, and no others |
| `retract!: todo` | under `:retract` the facts to remove |
| `unless:` | `(unless (…))` among the premises |
| `assert: ==` | `(?a = ?b)` |
| a field of the command under `maybe:` | `(option text)` in its type. The rule reads `(option ?why)`, and with `(text ?why)` beside it fires only where there is one |
| the command's own `this`, for a new entity | the same: `(?new :post/publish! {…})`, one entity for one content |

Two commands built from the same attributes were one to a rule. Each is its own now.

## A formula

What goes in stands left as a record, what comes out right.

| Old | New |
|---|---|
| `math/sum { of, with, is }` | `({:of ?a :with ?b} math-sum ?is)` |
| `math/difference { of, subtract, is }` | `({:of ?a :subtract ?b} math-difference ?is)` |
| `math/product { of, times, is }` | `({:of ?a :times ?b} math-product ?is)` |
| `math/quotient { of, by, is }` | `({:of ?a :by ?b} math-quotient ?is)` |
| `math/modulo { of, by, is }` | `({:of ?a :by ?b} math-modulo ?is)` |
| `text/concatenate { first, second, is }` | `({:first ?a :second ?b} text-concatenate ?is)` |
| `text/like { text, pattern, is }` | `({:text ?a :pattern "A*"} text-like ?is)` |
| `text/length`, `text/upper-case`, `text/lower-case` | `(?a text-length ?is)`, and so on |

## A view

Old: HTML text with `{field}`, under the concept it shows, a template for each
facet. New: **a tree of lists, `[:p …]`, given by a rule**, and each facet a
concept of its own with the type `{:html any}`.

```yaml
attribute!: &todo/title
  description: What to do
  the: xyz.tonk.todo/title
  as: text

concept!: &todo
  with:
    title: todo/title
  maybe:
    done: { description: Whether it is, the: xyz.tonk.todo/done, as: boolean }

event!: &on/rename
  type: "submit"
  prevent-default: true
  where:
    todo: "{this}"
    title: ".currentTarget.elements.title.value"

command!: &todo/rename
  with:
    todo: { description: Which, the: xyz.tonk.todo.rename/todo, as: entity }
    title: { description: To what, the: xyz.tonk.todo.rename/title, as: text }

view!:
  this: todo
  show:
    ui: |
      <li><input type="checkbox" checked={done}><form on:rename=todo/rename><input name="title" value={title}></form></li>
    directory: |
      <section><h2>Tasks</h2><tonk-display model=todo view=ui></tonk-display></section>
```

```clojure
; What to do
(concept :todo/title :the xyz.tonk.todo/title :as text)
; Whether it is
(concept :todo/done :the xyz.tonk.todo/done :as boolean)

(concept :todo/rename :the xyz.tonk.todo/rename :as {:todo entity :title text})

(concept :todo-view/ui :the xyz.tonk.todo.view/ui :as {:html any})
(view/html (?this :todo-view/ui
             [:li
               [:input {:type "checkbox" :checked (option ?done)}]
               [:form {:onsubmit {:assert (:todo/rename! {:todo ?this :title .currentTarget.elements.title.value})
                                  :prevent-default true}}
                 [:input {:name "title" :value ?title}]]])
  (?this :todo/title ?title)
  (?this :todo/done (option ?done)))

(concept :site/repo :the xyz.tonk.site/repo :as text)
(concept :todo-view/directory :the xyz.tonk.todo.view/directory :as {:html any})
(view/html (?site :todo-view/directory [:section [:h2 "Tasks"] ... (distinct ?row)])
  (?site :site/repo _ :in :session)
  (?todo :todo-view/ui {:html ?row}))
```

**A view is found by its name.** Take the long name of the concept it shows, write
its slash as a dot, and add `.view/` and the facet:

| It shows | Its `ui` is `:the` | Its `directory` is `:the` |
|---|---|---|
| `xyz.tonk/todo` | `xyz.tonk.todo.view/ui` | `xyz.tonk.todo.view/directory` |
| `xyz.tonk.workspace/shell` | `xyz.tonk.workspace.shell.view/ui` | `xyz.tonk.workspace.shell.view/directory` |

A view under any other name is accepted and never shown. The short name,
`:todo-view/ui`, is yours to choose. A `directory` shows what every row of it holds, so
one that is a list stands on one entity, here the site.

Most handlers are shorter: `:onclick (:todo/complete! {:todo ?this})`, the command
alone. The long form above is for one that also stops what the page would do.

| Old | New |
|---|---|
| `{title}` | `?title`, bound by a premise |
| a field under `maybe:` | `(option ?done)` where it is drawn too |
| `event!:` with `type: "submit"` | none: the handler stands on the element, `:onsubmit` |
| `on:rename=todo/rename` | the command itself, with its fields |
| `"{this}"`, `"{name}"` in an event | a variable of the view |
| `".currentTarget.value"` | `.currentTarget.value`, without quotes |
| `prevent-default`, `stop-propagation` | beside the command, which then stands under `:assert` |
| `on:click`, `on:change` and the others built in | `:onclick`, `:onchange`, and the fields written out |
| `<tonk-display entity={author} model=person view=label>` | a premise, `(?author :person-view/label {:html ?label})`, and `?label` in the tree |
| `<tonk-display model=todo>`, every instance | `(?todo :todo-view/ui {:html ?row})` and `... (distinct ?row)`. Name the subject, not `_`, where the row has a handler that sends it |

## What has no counterpart, or means something else

- **An entity never comes from an event.** `list: ".currentTarget.dataset.list"`
  into a field `as: entity` is refused. Take the entity from the view's
  premises and put the handler on the row that has it. Where only text can
  come, the field is `text`, and who answers the command makes the entity.
- **A rule needs no command.** One without was refused. It now writes every
  match again whenever something under a name it reads changes, and so puts back
  what a person changed by hand ([dialog #2128](https://github.com/dialog-db/dialog-db/issues/2128)).
  Give it a command where a person starts it. One that writes what it reads, a counter without its command,
  is warned of where it is checked and does not run.
- **A cell of a notebook asks and does not write**, as before. Its query is a
  `(select …)`. The fence `dialog-yaml` becomes `clojure`.
- **A view is one element.** A template with several, or with words alone, gets
  one around it: `[:div …]`, `[:span …]`.
- **No `<style>`, `<script>` or `<link>` in a view.**
- **A view belongs to an entity.** A page of a list, or one with nothing in it yet,
  stands on the site: `(?site :site/repo _ :in :session)`.
- **A view reads the branch it is drawn on.** `<tonk-display with="main@…">` for
  another one stays an element of tonk's.
- **`{dom.host/model}` and `{dom.host/with}`** are gone: a view knows no host. Name
  the concept.
- **`4` and `4.0` are one number** to a reader: a query for either finds both.
