# Quote and syntax-quote

**Superseded in part, 2026-12-27** (#1550, #1573). The maintainer decided that a list and a tuple are two values ("follow clojure here and separate list from vec", 2026-12-24), that a form is allowed as a value "just like in the view we allow a view tree" (2026-12-25), and that a form shown as a value has its backtick (2026-12-26). The section below is what is built; what follows it is the record of what stood before.

## A form as a value

| written | value |
|---|---|
| `"text"`, `42`, `true`, `todo:1`, `:open` | itself |
| `app/greet`, `?who`, `_` | the symbol |
| `(app/greet ?who 1)` | the list of `app/greet`, `?who` and `1` |
| `[1 ?x]` | the tuple |
| `{:a 1}` | the map, its key the text `a` |
| `#{1 2}` | the set |
| `... ?rest` | the symbol `...` and what follows it |
| `@name :x` | the symbol `@name` and what follows it, last in its list. `Syntax::value` gives it; a document says `@name` of a definition alone |

- **`'form`** is that value. A variable in it is the symbol.
- **`` `form ``** is that value with what each variable is bound to in its place. Written, it is built; read, it is a pattern, and a variable takes the part that stands where it does. `_` is any part, `... ?rest` the parts not named, as a list in a list and as a tuple in a tuple. There is no `~`: a variable is filled in, and a form after a quote inside the backtick is not. Under a key `(option ?x)` marks an entry that may be missing; `(option 1)`, with nothing to fill in, is that list, and `'(option ?x)` is the quoted list.
- **A map after a backtick is closed**, read or written, as a pattern of a rule about syntax is. So the pattern a form is matched by is the form it was built by.
- **What stays refused.** Parentheses with neither mark; a second backtick inside the first, with a variable in it; a variable for the key of a map; and what no value holds, a key or a member said twice.
- **An answer says a list after a quote**, `'(app/greet person:ada "Hello")`, since there is nothing in it to fill in, and it reads back as the value answered.

It is the value a stored rule about syntax already holds its patterns in, and the value the engine's own definitions are kept as (`dialog_query::definition`), so there is one encoding of a form in a space.

The rules that rules about syntax are lowered to still evaluate over a map for each node (`syntax_rules/node.rs`). A rule there has to tell what a user's text says from what the rule itself says, the keyword key `:a` from the text `"a"` among them, which the value above does not. That map is made and read in one compile, and is never stored or answered.

## Before

**Decided, by the maintainer, 2026-11-26.** Both quotes, as a Lisp user expects them:

- `'form` is the form as data, and a `?x` in it is a literal variable.
- A backtick is the form as data, with `~?x` replaced by the value `?x` is bound to, and `~@` splicing if it comes for free.
- `[ ]` is the only spelling of a list.

The type, the coordinating session's call, which he delegated: a quoted form is the value `syntax/read` gives for that text.

**Built, 2026-11-30**, the quote alone (`'`), from #911's change to the walker and nothing else of #911: `compile.rs` (`shape`) takes a quoted form where a value stands to the form's own value, `Syntax::value`. Pinned by `it_reads_a_quoted_form_as_the_form_as_data` (`tests/notation.rs`): a quoted form kept joins `syntax/read`'s tree of the same text; its `?t` is literal; `'(1 2 3)` and `[1 2 3]` do not match each other; a quote holds one form. The syntax-quote, a backtick with `~`, is not built.

## What changes from today

2026-11-14 decided that a quoted `( )` where a value stands is a list: `'(1 2 3)` is the list of three numbers (`walk` in `compile.rs`). A variable in it binds, as a list pattern does: `'(1 ?x)` matches a list whose second item is anything. Under the decision, both readings go:

- **`'(1 2 3)` is a form,** the application of `1` to `2 3`, as data. It is not the list `[1 2 3]`, and the two are not equal: the form is a map node, `{:type :application :operator … :operand …}` (`Syntax::value`), and the list is a list. A Lisp has them equal because its code is lists. Here code is a tree of maps, so they cannot be.
- **`'(1 ?x)` matches nothing it matched.** `?x` in it is a variable node, a literal, so it equals only a form that holds that variable by that name.

To migrate, every list written `'( )` becomes `[ ]`. Done for the tests that took `'( )` apart as a list (`it_keeps_a_list_and_takes_it_apart_by_its_first_items`, and the kept tuple of `syntax.form`): they say `[ ]` alone now, inverted, not deleted. The fixtures and the prelude had none. A quoted form where a list is matched is no error: it is a form, and matches no list.

## The value a quoted form is

It is what `syntax/read` gives under `tree` for the same text: `Syntax::value` of the tree, a composite. It is a plain value, not an entity, and nothing of it is stored by quoting.

- **Equal by content.** Two composites are equal when their trees are. A tree holds no source positions: spans, the order labels were written in, whether `of:` was written, and comments are kept beside it, in `Written`. So `'(todo ?t)` equals the read of `"(todo ?t)"` wherever that text stands, and `'(todo of: ?t)` equals `'(todo ?t)`.
- **Its type in a query** is the composite's, a map. No line can say so today: the eight types a line takes (`primitive::TYPES`) are scalars, so a field that holds a form is read untyped. Whether a line can say "a composite", or "a form", is open.
- **What takes it.** `syntax/analyze` takes a form, so a quoted form can be analyzed without parsing, and later evaluated. Evaluating one from a rule waits on rules holding the supplied formulas (`crate::supplied` in dialog-query).

## Syntax-quote

A backtick builds the form from the row: `` `(todo ~?t title: "x") `` is the form with `?t`'s value in its place. In a query this is a composite built from bound values, which the engine already does for a pattern a head builds (`Pattern::build`). `~@?items` splices a list's items into the items of an application. That needs a list's items placed among a node's, which a pattern does not do today: it does not come for free, and is left out until asked for.

## What the reader needs

The reader reads `'` alone (`form.rs`). A backtick, `~` and `~@` are not tokens today, and are taken by nothing else in the notation, so adding them collides with nothing written.

## From #911, not built here

Ported 2026-11-30 from `origin/feat/notation-query-pipeline` at `dbfe4d922` (#911), documents only. #911 changed two lines of this note:

- For "Not built; this note is what building it has to settle": "Apostrophe quoting is implemented. Syntax-quote with interpolation remains open." The poc built the same quote change (`65fcb2c93`), so this holds here too.
- For the "What takes it" bullet: "`syntax/analyze` accepts a form or an ordered list of forms. A query can read a saved form and analyze it directly. A host can prepare a saved analyzed value with `check_analyzed` and run it through the regular driver." Not here: the poc has no `syntax/analyze` and no `check_analyzed`. Superseded in part by "Proposed, 2026-11-30: three typed names" in `design-pipeline.md`.

