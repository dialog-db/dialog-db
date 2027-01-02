# What a name in a template means

2026-12-26. Status: built. From finding B1 of the review of
#1776. The maintainer, 06:32Z: "there's no right or wrong here and perhaps it's
should be possible to express either choice". Read so, his to overturn: a name a
template writes is its author's (what this note builds), and a macro that is to
use the name of its user takes the relation as a part of its form,
`(app/greet-as :app/greeting ?who ?text)`, which works today.

## The question

```clj
; one author
(concept :app/greeting :the demo.app/greeting :as text)
(rule (deduce (?form :syntax-expansion* `(assert (?who :app/greeting ?text))))
  (?form :syntax-form `(app/greet ?who ?text)))

; another author, another document
(concept :app/greeting :the other.app/salute :as text)
(app/greet person:ada "Hello")
```

Before this, the use wrote `other.app/salute`: the template kept the short name
`:app/greeting`, and the document that used the macro said what it means. In a
document with no such claim the use was refused, `Undeclared`.

The other meaning: the names a template writes are the author's, and mean what
the author's claims say, wherever the macro is used. A name the form passes,
`(app/set ?who :todo/title "x")`, is the user's, and means what the user's
document says. It is the rule the guide has for a definition: "Once resolved,
the choice is part of the rule. A claim that arrives later cannot change it."

It has to be settled before a release stores a macro, since the entity of a
stored macro is of its value, and every approval names the entity.

## Why the template cannot just be rewritten

Putting the relation in place of the name where the rule is stored is right for
the name of a relation and wrong for a keyword that is data, and a template does
not say which one a keyword is:

- `` `(assert (?who :app/state :app/greeting)) ``: the first is a relation and
  the second is a value, though a claim is called so.
- `` `(app/set ?who :app/greeting ?text) ``: another macro decides what
  `:app/greeting` is, and may match on it.

Only the compiler knows, once the form is made of core forms alone.

## What was planned

1. **The rule carries what its names mean.** Beside the template the stored
   rule keeps one entry for each keyword of its templates that a claim of the
   author's declares: the name, the relation, one or many, and the type.

   ```clj
   (deduce {:version "1"
            :names {:app/greeting {:the :demo.app/greeting :as text}}
            :when … :assert …})
   ```

   It is in the value, so it is in the identity: the same template under two
   claims is two macros, as it means two things. The short name stays in the
   identity too, since a template may use it as data. The consequence: two
   authors who write one macro with two short names for one relation still have
   two entities, and a use of both warns. That part of the review's finding this
   does not cure, and curing it needs the template to say which keyword is data.
2. **A name in an expansion knows its rule.** When the driver reads a conclusion
   back it marks each keyword that came from the template with the rule, and
   leaves one that came from the form unmarked. The engine builds a template's
   constant part and a part taken from the form in different places already
   (`lower/whole.rs`, `template`), so the mark is put on where the template is
   lowered. It has to pass through a second macro that takes the form apart, and
   be no part of what two forms are compared by, or a pattern would not fit a
   form a macro made.
3. **The compiler asks the mark first.** `Relations::claims(name)`, which 14
   places of the notation ask, answers from the rule's `:names` for a marked
   name, and from the document for any other.
4. **What is shown says the relation.** An error or a printed expansion of a
   marked name shows the short name, with the relation where the document claims
   the name for another.

Not needed: storing claims (#1484). The macro carries what it needs, so a
replica with no claim can use it. What #1484 has to agree on is the shape of an
entry, `{:the … :as …}` and one or many, so that a claim taken from a macro and
one taken from the database are one claim. Its stored claim (#1558) is a map of
the relation in full, one or many, and the type: the same three.

## As built

A stored rule has one more key, left out where it would be empty:

```clj
(deduce {:version "1"
         :names   {app/greeting #{{:the :demo.app/greeting :many false :type text}}}
         :when …  :assert …})
```

An entry has the shape of the stored claim of #1558. A rule told as text says
the same by claims, `:names #{(concept :app/greeting :the demo.app/greeting :as text)}`,
which an author has no need to write.

The mark of 2 is in the name itself while a text is checked,
`:app/greeting<hash>`, the hash of what the claims say. So two rules whose
authors mean one thing make one form, and two that mean two things make two,
which warns as any two expansions do. The marked name is claimed for that check
beside the document's, so no place that asks what a name means had to change.
It is taken off where the document's own claim says the same, off every name
that stands as a value, and off all that is shown.

The calls taken, each to confirm:

1. **A relation a template names that its author claims nowhere is refused where
   the macro is written** (`Error::Unclaimed`, which says the claim to write),
   by "close world on claims". Before, it silently meant what each document that
   used the macro claimed. A name is refused only where the template says that it
   is a relation: in a fact within Dialog's own words, `assert`, `retract`,
   `effect`, `concept`, `view/html`, `unless`, `select`, `deduce` and `induce`,
   or a fact that is the whole expansion. So is the command that a handler in
   the markup of a page posts, `{:onclick (:app/post! {…})}`: under an attribute
   named `on…` a page takes a send and nothing else.

   Not refused, and the user's as before where nobody claims it: a keyword that
   is a value, `(?p :app/state :app/greeting)`; one in another macro's form,
   `(app/set ?who :app/greeting ?text)`, which may take it for data; one
   elsewhere in the markup of a page; and one in a rule that
   concludes something other than an expansion. A name the template claims, or
   defines as the head of a concept or a view, needs no other claim. Where
   another macro's form stands beside the template's own forms nothing is
   refused, since that form may expand to the claim.

   A rule already stored without the claim, by a peer or an older build, is not
   set aside: it runs and means what it did.
2. **A form that holds one name with two meanings is refused where a pattern
   says the name** (`Error::TwoMeanings`). A pattern that says `:app/greeting`
   fits the name whoever wrote it, since two forms are compared as they are
   written, so nothing would say which of the two the rule meant. A name the
   document claims as the author does has one meaning, whoever wrote it. Only
   the rules the form leads to are asked: those that read a form of its operator
   or of any, and those that read what one of them concludes. A rule about
   another form changes nothing of this one.
3. **A page that posts the author's command needs the document to claim it**
   (`Error::Posted`, which says the claim to write). A button posts text,
   `(:app/post! {…})`, and that text is read later with the claims of the
   document it is posted to. Not taken: posting the relation in full, which
   changes what a page posts for every view.
4. **A refusal shows the short name, and the author's claim after it** where the
   document claims the name as another relation.
5. **A name that a claim makes the relation of approvals is refused where the
   rule is written** (`Error::Approves`), as the relation itself is. It was
   found only at the use.

What it does not cover:

- A rule is told apart by the claims its document knows when it is stored. The
  same text run where the author's earlier document, the one with the claim, was
  not run is another rule, until claims are stored (#1484).
- A keyword the template does not say is a relation (call 1) means what the
  user's document claims, where the author claims it nowhere, and nothing is
  said of it. There is no warning, since one at every keyword that is data would
  teach people to pass over it (#1881).
- The type of a claim is a part of what a name means, so an author who changes
  `text` to `any` and submits the macro again has two macros, and a warning at
  each use until the first is retracted. Any edit of a stored macro does this;
  how one replaces another is #1774.

## Size, as it was planned

One to two days of this session's kind of work, most of it in 2: the mark has to
survive `value()` and `tree()`, being taken apart by a pattern, and the
comparison of forms. 1 is an addition to the grammar of #1669, before the first
release that stores a rule, so it moves nobody's entity.

## What it does not do

- A name a macro makes the claim of is resolved where the macro is used, as
  today.
- A rule about syntax still finds other macros by their operator, which is a
  name of the space and not of a document.
