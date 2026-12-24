# Macros: how matching clauses combine, where errors land, what a macro reads

An implementation decision of the macros topic ([macros.md](../macros.md)). Phase: Designing.

## Decided (Irakli, 2026-12-21)

- **Everything is expressed as relations** (Irakli: "I also think everything expressed as relation is the coherent approach we should take"). A form is an entity with facts about it, and an expansion and a diagnostic are relations rules deduce; `(expand P)` and `(syntax T)`, if kept, are spellings of those relations. Builds on the forms already kept as `syntax.form` records (`design-forms.md`).
- **Macros are to be aligned slowly, one question at a time** (Irakli: "I think we need to consider macros slowly and align, I feel like lot has just came without much deliberation and seems like a mess"). Much of today's prelude vocabulary, the shape tests such as `(:map ?m)` and `(:send ?s)` and the `send` rule among them, came with agent-written changes (last moved in #1097, 2026-12-19) and was not decided by him. The section "Can the prelude be written so?" below takes that vocabulary as given, and so is not an argument for anything until the vocabulary is reviewed.

> I think perhaps we run all matches and if there are multiple conflicting expansions we raise it at the expansion and allow user to handle either by defining precedence or by retracting one of them.

- Every clause that matches a form is applied. Written order decides nothing.
- Expansions that are the same once variables are renamed are one expansion. Two different expansions of one form are a conflict, raised at that form with both clauses named, and the form is refused at the check.
- The author resolves a conflict by retracting one of the clauses, or by declaring precedence between them. How precedence is spelled is not decided. It can come after the first release without changing any accepted document, since it only resolves conflicts that are refused until then.
- Several forms from one use are written as one clause concluding several `(syntax …)`, as the prelude's `concept` already does, so no starred `syntax*` is needed.
- Diagnostics are conclusions rules deduce: `fail` and `warn` (Irakli: "we could have fail and warn as conclusions rules can deduce to provide diagnostics, where fail prevents compilation"). A `fail` from any matching clause refuses the form, at the part it names; a `warn` is reported and blocks nothing. Today's `(refusal …)` is the `fail`.
- Expansion happens at compile time, so a macro added or changed later, a peer's included, does not change forms already compiled (Irakli: "we expand at compile time so more macros or changes in them don't affect compiled forms").
- The prelude has to be written under this rule. If it cannot be, cleanly, the decision is revisited (Irakli).

## Working model, from source text (Irakli, 2026-12-21; being worked out)

Decided by Irakli:
- Relations about whole forms; a form stays one value, as decided 2026-11-11 (option 1, "I meant 1st").
- "If form is in two places that is separate relation representing a location of the form and rest should be shared." A form is named by its content; where it was written is a relation of its own.
- `:syntax/at` points into `source:H`, an entity named by the hash of the text ("a"). A span is exact for that text and never goes stale; an edit gives a new `source:` and new `at` facts, and every form not touched keeps its entity. The text is not stored: `source:H` only names it ("b"). The tree and the mapping decided 2026-11-12 stay the source of truth, a failing form is printed back from its tree, and storing the text can be added later without moving a name.

The tree is the one decided 2026-11-11 (`design-forms.md`, "The syntax tree"). `(app/greet person:ada "Hello")` is

```clj
{type: :application
 operator: {type: :reference name: app/greet}
 operand: {type: :parameters
           items: [{type: :constant value: person:ada} {type: :constant value: "Hello"}]}}
```

The pipeline, step by step (the agent's draft over the three phases decided 2026-11-12, `design-pipeline.md`):

| Step | Takes | Gives, as relations | Done by |
|---|---|---|---|
| 1. read | text | each top-level form `form:F` with `:syntax/form` its tree, and `:syntax/at` where it was written | a formula: parsing text is not a rule |
| 2. expand | `form:F` | `:syntax/expansion`, the tree it becomes (itself a form, expanded in turn until it is a core form); `:syntax/fail` and `:syntax/warn` at a path in the tree | rules: macros |
| 3. verdict | the relations of step 2 | a form is refused where a `fail` holds, where two expansions differ, or where nothing applies | rules over step 2's relations |
| 4. compile | a core form | what dialog runs, with its sites back to the form (#1185) | a formula; its result recorded, so later macros change nothing compiled |

Irakli, on how a part is pointed at: "I think one thing I'm thinking about is how clojurescript reader and anlyzer work which I copied in https://github.com/wisp-lang/wisp specifically reading produced just lists but because clojure allows adding metadata to anything analysis where metadata I think in dialog we can do same as relations". Checked in wisp's `src/reader.wisp` and `src/analyzer.wisp` (master, 2026-12-21): `read-form` attaches `{:uri :start {:line :column} :end {:line :column}}` with `with-meta` to every form but booleans, nil and keywords; the analyzer reads `(meta form)` into its nodes (`analyze-special`, `analyze-identifier` and others) and `syntax-error` reads it for the error's line and column. So: data is plain, and where it was written rides beside it as metadata.

Irakli, on how much of it is stored: "I think we don't need store all metadata but we could have it in :session or somewhere temporary during compilation and it can perhaps drop after compilation. That said (ii) could be ok if that is more visible." Taken: the metadata is one occurrence per top-level form, `occ:O :syntax/of form:F`, `:syntax/in source:H`, and `:syntax/written`, a value mapping each path in the form to where it sits (the "written" mapping of 2026-11-12); it is held in a temporary layer while the document is compiled, and dropped after.

Irakli, reconciling: "Source maps should be retained. What I meant earlier is if add metadata to each from that could be done in temp layer. Like we need some info during analysis but probably not after just like wisp compiler needs some info during compilation but not after". So:
- Kept after compilation: the source maps (#1185's names, and what printing back as written needs, decided 2026-11-12).
- Held in a temporary layer while a document is analysed, then dropped: the occurrences and their metadata, and with them what analysis deduces about forms, `:syntax/expansion`, `:syntax/fail`, `:syntax/warn` and what macros read (types and the like). What compilation gives, with its source map, is kept. This also settles whether `:syntax/expansion` is live or recorded: it lives only while the document is analysed.
- Irakli, refining it: "I guess they need to be deductions that way we compute as needed but don't retain". Expansions, diagnostics and what macros read are deduced, never asserted: computed when asked for, kept nowhere. Only what the reader gives, the forms and their occurrences, is asserted, into the temporary layer.

How a macro is written. Irakli: "I think I'd do B as expanded version and have macro in prelude like we have view/html or something more like macros in lisp not sure". Read as three layers, the agent's reading to confirm:
1. the relations, `(?f :syntax/form …)` and `(?f :syntax/expansion …)`, which a rule about syntax means;
2. the rule about syntax as written today, `(deduce {:when #{(expand P)} :assert #{(syntax T)}})`, the form a macro definition expands to ("B as expanded version");
3. a word of the prelude that defines a macro, as `concept` defines a relation over `claim` and `deduce`, in the manner of Lisp's macro definitions. Its spelling is not decided ("not sure").

Irakli, next: "overall it seems like perhaps sugar could be deferred". Taken: the first build writes a macro as the relations, layer 1; `expand`/`syntax` and a defining word are spellings added later. Irakli, on writing syntax in a value position: the unquoted relations were "most obvious, just desugared version is base and we can define prelude macros so simple case stays simple":

```clj
(deduce (?f :syntax/expansion (assert (?who :app/greeting ?text)))
  (?f :syntax/form (app/greet ?who ?text)))
```

Taken: no quote. What is written where `:syntax/form` or `:syntax/expansion` holds its value is read as a form, because the relation holds forms. A variable a premise binds is filled in; any other variable in an expansion is the expansion's own and is named apart at each use, as a template's are today (`primitive.md`). A form written there is syntax all the way down: `(max ?r)` or `(option ?n)` inside it is the form, not an election or an optional read. Prelude macros keep simple cases short.

Then, asked whether "form" is a type a claim declares so that the compiler knows to read a value as a form, Irakli: "I'm onboard with backticks". The agent's reading, to confirm: the base spelling quotes syntax with the backtick decided 2026-11-26, so the quote, not the relation, says a value is a form, and no form type is needed to read it:

```clj
(deduce (?f :syntax/expansion `(assert (~?who :app/greeting ~?text)))
  (?f :syntax/form `(app/greet ~?who ~?text)))
```

This replaces the unquoted spelling above, if confirmed.

Irakli, on narrowing: "It would be nice to have a way to narrow things in premises though something like `(text ?text)` … I'm not sure quasi quotes match here though but point is to be able to describe forms and add more constraints".

```clj
(deduce (?f :syntax/expansion `(assert (~?who :app/greeting ~?text)))
  (?f :syntax/form `(app/greet ~?who ~?text))
  (text ?text))
```

Three kinds of narrowing, the agent's sorting:
1. Inside the pattern: a constant written in it must be there, `(app/greet ~?who "Hello")`.
2. What kind of thing a part is: `(text ?text)`. Today's prelude spells these `(:keyword ?k)`, `(:vector ?v)` and so on, nine of them, an agent's spelling Irakli did not decide.
3. What other rules deduced about the form: `(?f :syntax/type …)` and the like, ordinary premises since `?f` is an entity.

Decided, Irakli: "reuse type names, (text ?x) in any rule". The value types a claim declares (`text`, `natural`, `integer`, `float`, `boolean`, `entity`, `bytes`, `symbol`, the sized numbers) are tests usable in any rule's premises. Taken with it: a part of a form that is a constant binds its value, so `(text ?text)` tests it as any value; a part that is not a constant binds the form, tested by kinds forms add (a variable, an application, a list; spelling to settle). The backtick spelling is taken as confirmed by Irakli writing it in his example.

Irakli: "We already use that spelling in type refinement like :foo/bar (text ?t)". Checked: a read refines the type of its value in place, `(select (?p :a/any (text ?x)) (?q :a/n ?x))` (`tests/joined_reads.rs`), and so does an `induce`'s premise (`tests/phases.rs`). The test is that spelling; Decided, Irakli ("A is fine"): it is written in place, in the form's pattern, as a read refines its value: `` (?f :syntax/form `(app/greet ~(entity ?who) ~(text ?text))) ``. Inside a backtick, `~( … )` marks the refinement as the rule's own, as `~?x` marks a variable.

Spelling, settled with Irakli 2026-12-22, superseding the `~` marks above:
- Inside a backtick a variable is written plainly, `?x`, as Racket's `syntax-parse` writes pattern variables. In a pattern every `?x` binds; in an expansion every `?x` is filled from what the premises bound. The rest of a run stays `... ?x`.
- A variable the expansion introduces is bound by a premise too (Irakli: "?invocation could be actually got bound by some premise that assigns it new variable"): `(:invocation syntax/fresh ?invocation)`, as Racket's `generate-temporaries`. A variable in an expansion that no premise binds is refused at the check. The fresh name derives from the form's content and the hint, never from order or arrival (agent's, to confirm).
- Superseded later on 2026-12-22, the premise for a variable the expansion introduces. Building #1234 found its cost: 42 such variables in 24 of the 160 rules that exist, one premise each. Irakli asked for a short form, then about quoting new variables or `(? :x)` in the template, then "Should we embrace quasi quote more and use ~?foo forms perhaps ?". The counts against the last: `~` would mark 326 filled-in variables in expansions to save 42 declarations. The agent proposed a fourth option: a variable that only the expansion names is the expansion's own with nothing declared, as `syntax-rules` has it, and one named only once refuses the rule, as Prolog warns of a singleton. Decided, Irakli: "I like \"A fourth option (my proposal, not in the design)\" lets do it. We can revisit it if it ends up a pitfall. Maybe we can also trial with lowest tier models to assess if they get it right or make mistakes". What the check misses and what it refuses although meant is in specification 001, "Variables an expansion introduces". The name each use derives now hangs on the variable's name in the rule, where the hint was apart from it. Open.
- A part's type is a premise of its own beside the form (Irakli: "the type as its own premise, like (keyword ?r)"), replacing the in-place `~(text ?t)` taken earlier. With it the backtick holds no `~` at all: it says only that its value is syntax.

```clj
(deduce
  (?f :syntax/expansion
      `(deduce {:when   #{... ?premises}
                :assert #{(?s ?r ?v)}
                :name   ?r}))
  (?f :syntax/form
      `(concept (?s ?r ?v)
         ... ?premises))
  (keyword ?r)
  (unless (relation ?r)))
```

One expansion or several (open; agent's analysis, 2026-12-22). (a) one `:syntax/expansion` per form, its value possibly a list, and two different values a conflict; (b) several, each one form, all kept.
- Flaw of (b), a wrong answer with no error: `(concept (?p :app/latest {:at (max ?t)}) …)` matches the plain clause and the `:max-field` clause. Kept together they are two rules for `:app/latest`, one electing the latest `?t` and one asserting every `?t`; the union answers every timestamp. Under (a) the form is refused, naming both clauses. Under (b) each clause has to exclude the other by hand, with nothing telling the author when they forget.
- Also of (b): any namespace adding a clause to a word changes what every form of it compiles to (question 5); a clause cannot replace another's output, only add to it.
- Cinch is (b) plus keys: union by default, and a table that must be unique declares `#[check-conflicts]` or a `Const` lattice, so two different values for one key are `E-META-CONFLICT` (prior-art-metaprogramming.md, Q1). (b) without keys is Cinch with the coherence checks removed; Cinch with a key on every output is (a).
- Shen is (a) plus order: a macro is a function returning one form, all macros are composed in definition order and applied to a fixpoint, the first to change a form wins, children before parents. (a) is Shen with the order replaced by a refusal.
- Moving (a) to (b) later only accepts what (a) refused; the reverse refuses what was accepted.

Minimal macros for 0.6. Irakli: "lets move things that can while we're figuring these out. We can also do minimal macros we need in a way that we'll be able to evolve". Checked: only the prelude defines macros (29 clauses in `phase/prelude.clj`, plus two test fixtures); tonk's library defines none. So 0.6 needs the prelude's words to work in every order, and nothing more. The plan, the agent's, to confirm:
- Today's expander runs every clause that matches a form, expands each candidate fully, compares complete expansions by canonical rule identity, keeps one when they agree and refuses the form at the check naming both when they differ. That is the decided meaning; only where it runs (an expander, not rules over `:syntax/*`) differs, and moving it later changes no accepted document's meaning.
- The prelude is rewritten so its clauses are disjoint or agree, with the three needs found above (complete expansions compared; a formula classifying a concept's head; a test for an absent labelled part), and the notation suite passes with the prelude's clauses reversed.
- Deferred: the relational spelling and the backtick, the sugar. (Withdrawn 2026-12-22: this line also deferred stored macros, which the agent wrote without a decision; Irakli: "I expect the opposite". Rules about syntax are stored and synced in 0.6, milestone "0.6 · Macros as data", R33–R36. This whole minimal plan is superseded by the part-by-part design above.)

Decided, Irakli, on #1179: "unnamespaced form are reserved for dialog itself", so a document's macro for a word with no namespace is refused (`Error::Unnamespaced`), kept; and "Drop refusal": two definitions of one word are not refused (`Error::Definitions` goes). Two clauses of one word are refused only when they expand the same form to different results.

Calls the agent takes to unblock, to confirm:
- Expansion that does not end (a macro whose expansion holds itself) is refused at the check by a bound on the work a form may take, the same in every order, as today's expander bounds it.
- Two expansions of one form differ when what they compile to differs, compared by canonical rule identity, which already ignores names and order and closes a rule over its equalities.

Open, one at a time: how a part of a form is pointed at (a path in the tree); whether step 2 runs as rules in the store or as today's in-memory expander, which is a question of cost to measure.

## Iterating: everything in Cinch's style, transformation included (2026-12-22, being worked out)

Irakli: "I'm intrigued by Cinch style, I'm not sure I love it exactly but there is certain simplicity about it makes me also wonder if perhaps there is a way to express transformation also in the same style. Separately I was already thinking that two expansions one that derives claim and other that derives rule aren't really at conflict … this :syntax/word :syntax/head etc... makes me think of it also as in deriving different things. I think we need to iterate more on this."

Sugar for authoring macros, Irakli's sketch (layer 3, a prelude word), reading like `deduce`, its head what is derived and `(source …)` the form matched:

```clj
(syntax (deduce {:when   #{... ?premise}
                 :assert #{(?s ?r ?v)}
                 :name   ?r})
  (source (concept (?s ?r ?v) ... ?premise))
  (keyword ?r)
  (unless (relation ?r)))
```

The agent's sketch, to examine: a form's parts are facts, and every macro derives the parts of the form it means, part by part. The compiler builds a rule from `:rule/*` facts and a claim from `:claim/*` facts.

```clj
;; read: a deduce, one fact per part
(form:R :syntax/word   :deduce)
(form:R :deduce/when   (?i :grocery/item ?x))
(form:R :deduce/when   (unless (?i :grocery/done true)))
(form:R :deduce/assert (:grocery/toggle {:item ?i}))

;; a plain premise
(deduce (?f :rule/premise ?p)
  (?f :deduce/when ?p)
  (fact ?p))

;; unless
(deduce (?f :rule/negated ?n)
  (?f :deduce/when (unless ?n)))

;; a plain head
(deduce (?f :rule/head (?s ?r ?v))
  (?f :deduce/assert (?s ?r ?v)))

;; a send in the head: a head and a premise
(deduce (?f :rule/head (?invocation ?r ?v))
  (?f :deduce/assert (?r ?v))
  (keyword ?r)
  (:invocation syntax/fresh ?invocation))

(deduce (?f :rule/premise ({:relation ?r :payload ?v} entity/from ?invocation))
  (?f :deduce/assert (?r ?v))
  (keyword ?r)
  (:invocation syntax/fresh ?invocation))
```

What follows from it:
- Transformation is per part: each part is translated by the rule its shape matches. A plain head has three parts and a send two, so the rules are disjoint by shape, with no negation and no order. `unless` and `send` are independent rules, so gap 3 and the 2ⁿ intermediate forms are gone: nothing rewrites a whole form.
- A macro composes by deriving another word's parts, so its output is translated by that word's rules (Silver's forwarding, attribute grammars):

```clj
(form:C :syntax/word     :concept)
(form:C :concept/head    (?i :grocery/item {:name ?n}))
(form:C :concept/premise (?i :grocery/name ?n))

(deduce (?f :deduce/assert ?h)  (?f :concept/head ?h))
(deduce (?f :deduce/when ?p)    (?f :concept/premise ?p))
(deduce (?f :rule/name ?r)      (?f :concept/head (?s ?r ?v)))
(deduce (?f :claim/declared {:the ?r :value ?v})
  (?f :concept/head (?s ?r ?v))
  (relation ?r))
```

- A claim and a rule from one concept are outputs into different relations, so they never conflict (Irakli's point). Gap 1 is gone with it: conflict is per output relation, as its claim's cardinality says, as Cinch's tables say.
- Decided, Irakli, on 2026-11-11's "a form is a record": "My main point there was that I did not wanted a compiled rule to get mutated in place if someone asserted or retracted something about it. Here it seems that would be happening at compile time and doing it then is kind of the goal. Compiled form however should still be an atomic record". So while a document is compiled, its forms are facts, one per part, in the temporary layer, and rules derive them part by part. What compilation gives, a rule or a claim, is one atomic record, as stored today, and no fact about it changes it.
- Irakli: "I do see a pitfall that two independent definitions may define some premises that then later will end up as an incoherent set." Agent's analysis: rewriting a whole form keeps each expansion coherent, since one clause wrote all of it, and overlap shows as two expansions; deriving part by part merges parts from different clauses silently, so the `max` overlap returns as one rule mixing two readings. Attribute grammars meet this with well-definedness: each attribute of a node is defined by exactly one equation for its production (Silver's modular well-definedness analysis checks it per extension). Proposal, to examine: a translation is one clause, which may conclude several parts (`send` concludes a head and a premise in one `deduce`); each part of the input is translated by one clause, and two clauses translating the same input part are a conflict unless they agree; every part of the output names the input part it came from, so a part no input part gives, a library's premise added to every rule, is not a translation (question 5).
- Authoring, iterated with Irakli (2026-12-22). A clause is written with the `syntax` sugar: `(syntax OUTPUT (source PATTERN) premise…)`. Irakli: "I feel like unchanged parts should still be stated to distinguish between forms that have them and ones that don't." Taken, the agent's reading to confirm: a pattern is closed, so a key or member it does not write is absent, and the parts a clause does not change are taken by a rest, `... ?premises`, and written back. A part a pattern names is translated by that clause; a part taken by a rest and written back unchanged is carried. Two clauses translating one part differently conflict; carrying never does, so `send` and `unless` on one `deduce` merge part by part: each part takes the translation of the clause that named it, or is kept as carried.
- Electors and aggregators (Irakli: "Sounds like we need to figure out aggregators / electors like (max ?t) or (distinct ?t)"): `design/notation-integration.md` §3 specifies `(distinct ?x)`, `(count ?x)`, `(max ?x)`, `(min ?x)`, `(last ?x)` and `(list ?x by: ?k)`. Today `(max ?t)` in a concept's head is lowered by a prelude macro (`syntax/max-field`), which is why the plain clause and the `max` clause compete. If electors and aggregators are terms of the compiled record, as they are of a read, no macro translates them and the conflict is gone. To decide in its own sitting.
- Decided, Irakli ("Me too", to (b)): a concept's claim and its rule come from two clauses, and two clauses conflict only when they turn the same part into the same word. A `claim` and a `deduce` from one concept are two outputs, not alternatives.
- Electors as terms of the compiled record: Irakli, "Seems like a good thing to do either way, are there tradeoffs to consider?" Agent's: an election spans every definition of a relation (A3, "across every candidate of every definition"), so it is the relation's, not one rule's; held in one rule's head, the engine has to gather every rule of that relation to elect. Rule identity and the stored rule encoding would carry it.
- Irakli, sketch: `(?e :event/at* ?t*) (?t* max ?t)` in place of `{:at (max ?t)}`, a collection variable and an aggregation over it. Agent's notes: it would make `?t*` the distinct values, and `count`, `max`, `min` formulas over it, so electors and aggregators become one idea; but an aggregate groups by the head's other variables within one rule, while A3 elects across every definition, and `max` elects a whole record (A3), so the other fields need the match the maximum came from.
- Electors belong to the relation's claim (Irakli: "Overall I agree with your points", spelling his): `(claim (:app/latest {:at (max ?t)}) :my.app/latest)`, today's claim spelling, `(claim (:short/name signature) :the.attribute)`, with the elector in the field's place. The election then applies across every definition of the relation (A3). A concept whose head holds `(max ?t)` gives it to its claim, and its rule's head holds `?t`: under (b) the claim clause keeps the elector and the rule clause leaves it out. In a hand-written claim the field holds a type, `(max integer)`; in a claim a concept gives, a variable whose type is inferred, as today.
- The reader (Irakli, 2026-12-22): it gives one form, taken apart by patterns, not a fact per part ("Not sure if reader needs to produce that type of claims or a single form that you can then take apart"); in the tree, what follows the operator is the operand ("I would call it syntax/operand"). No declared shape of a form's parts: the clauses' patterns are the shape ("I'm not sure why our syntax rules from earlier aren't enough there"). A part, for the conflict rule, is a place in the form a pattern names; a part a rest takes is carried.
- Names (Irakli): `:syntax/error` and `:syntax/warning`, in place of `:syntax/fail` and `:syntax/warn`; a diagnostic's text is `:reason`, in place of `:why`.
- A form no clause handles (Irakli: "Something like that. Simpler alternative could even be saying that written form does not match any known `concept` forms and maybe even list ones that are known."). Taken for the first build: refused at the form, saying no known form of its operator matches and listing the known ones by their patterns, in an order of their own (their canonical forms), never as written. The furthest-progress message is an improvement that can follow without changing what is refused. A `:syntax/error` a clause writes, guarded by `(unless (?f :syntax/expansion ?_))`, gives its own reason in place of the listing.
- What a macro may read. Decided, Irakli: "I think b seems like a right call and hopefully we can in the future get to c". A macro's premises read its form and the claims in force when it is compiled; types inferred from the same document's output are not read (c, later: expansion and inference run together to a fixpoint, bounded and stratified). Two replicas compiling one text with different claims in force may compile it differently; what is compiled is kept as it is.
- Clauses from peers. Decided, Irakli (2026-12-22): "New syntax rules do not affect anything that was compiled prior. Next time you write something however may hit conflicting rules at expansion / compilation and error states: 1. That you have two conflicting syntax rules now 2. New rule that got added recently that causes conflict 3. Offers to disable / retract one of the rules." There is no owner of a namespace: "Members of the db can assert rules on their replicas and once synced all those rules exist in one replica and could lead to cases where multiple concurrent assertions defined conflicting rules." Rules about syntax are stored and synced (R33, R34). The agent's options (an owner per namespace; a peer's conflicting clause set aside; a document compiling only with clauses it chose) are withdrawn. The form is refused either way; which clause is the newer informs the message only, never the verdict. Irakli, settling the message: "I'm ok with b but a is fine also. And again nothing broke at a time of defining something you just have two syntax rules and it's ambiguous which one you need. Error suggests to rename one of them to avoid this in the future". Taken: (b), the message names both rules alike, with who asserted each, the same on every replica, and no recency. It says the form is ambiguous (two rules expand it differently), not that a definition broke; it offers to retract one of the rules and suggests renaming one of them so the two no longer meet.
- Still hard: an election inside a head, `{:at (max ?t)}`. The plain-head rule copies every head; a `max` head needs different `:rule/*` parts, so the plain rule must not match it. The shape of the head has to tell them apart.
- Open: what the reader asserts. `:deduce/when` and `:concept/head` are per word; a reader knows only the tree (operator, items, labelled terms). Either each word has rules naming its parts from the generic tree (parsing as deduction), or the reader is told each word's parts.

## When two expansions conflict: compare what they end at

Decided, Irakli (2026-12-22), on proposal 1 below: "Sure I assumed we'd be expanding all they way and then comparing". It replaces the one-step comparison the agent had written as option (b), and the merging of parts and carrying sketched above, which nothing needs now. A concept's claim and its rule still come from two clauses. 
Decided, Irakli (2026-12-22), in place of proposal 2: a macro names the operator it is for, and may rewrite anything inside that form, but nothing outside it ("yes I agree with that rule"). He found the agent's proposal 2 wrong on sends: "if rule was for whale (deduce (:grocery/toggle ...) would that be not valid ?" It is valid: the head and the premises are both inside the `deduce`. The prelude's four clauses break the rule only by writing the operator as a variable, `(?core …)`; each is written once for `deduce` and once for `induce` instead. So a fact with no subject in a head stays a macro. Decided, Irakli (2026-12-22, "I'm fine with B"): a core form takes `(unless …)` as a premise, and the separate `:unless` key goes, so `unless` is no macro and several in one rule cost nothing to expand. How a stored rule keeps its negated premises is not changed by this. Open: a fact with no subject held in markup, which Rust handles today; and nothing else of this section.

Irakli (2026-12-22), on the agent's example of an `(assert …)` inside an `effect`: "no assert there isn't meant to be a macro". It is part of the `effect`'s own form. Taken: a macro reads the parts of its form as written, and what it leaves in place is expanded afterwards, the outer form first.

Decided, Irakli (2026-12-22): "yes keep assert and retract as core, drop the macros." A top-level `(assert FACT)` or `(retract FACT)` is a core form that writes once; no `induce` with an empty `:when` stands for it. The prelude's `assert`, `retract`, `assert*` and `retract*` go, and the starred forms with them. This completes his answer of 2026-12-16 (OQ8), "assert / retract meant to be prelude macros and I do think we could retire them", which had been recorded as retiring only the premised ones.

On finding an entity and writing to it once, as tonk does to update a bug: "we just define effect and assert effects". A document defines an effect and asserts its trigger; premises on a top-level `assert` stay refused.

Decided, Irakli (2026-12-22), "yes, commands only at top level, identical creates make one":

- The compiler gives a fact written without a subject its entity, derived from its relation and value (`entity/from`), in every place one is written: a rule's head, a top-level `(assert …)`, a command at the top level, a handler in markup. No macro does it. His macro for `deduce` that adds the premise stays valid, and is not needed.
- A bare form at the top level is allowed for a command only, a relation whose name ends in `!`: `(:bug/close! {:ident "BUG-15"})` sends it. A fact to store is written `(assert …)`, as he said on 2026-12-13 (R7). A bare fact there is refused.
- Two sends of one command with one payload are one entity. In one submission they count once. In two submissions the command fires twice, so a toggle flips and flips back, and a create makes nothing new, since what it makes has the same entity. To make two, the payload has to differ.
- The prelude's four `:send` clauses go: the one that takes a bare form by a pattern that is a variable, and the three that rewrite a rule around a send.

`tests/commands.rs` pins the third point today (`it_runs_the_todo_list_each_todo_under_its_own_invocation`, `it_toggles_one_grocery_item_of_two`).

Decided, Irakli (2026-12-22): "when you evaluate source change is atomic either all applies or nothing does." The specification says "source text" for what is evaluated at once, not "document", which he found unclear.

Decided, Irakli (2026-12-22, "yes"): a macro sees every claim written in the same source text, wherever it is, and an answer that depends on a claim another macro in that source produces is an error. Refined by the agent while writing it, to confirm: no error when the form that asked produces an equal claim itself. Without this, two `concept` forms for one relation, which are alternatives (R14), would refuse each other.

Taken by the agent, 2026-12-22, to confirm. Specification 001 states each:

- A tree is named by the hash of its composite value. Variable names are part of it, the written order of a map's or a set's members is not. A text that does not read is refused whole, which follows from evaluation being atomic.
- The tests for kinds of node are premises, spelled as the type tests are: `(variable ?x)`, `(application ?x)`, `(map ?x)`, `(set ?x)`, `(list ?x)`, `(fact ?x)`. The prelude has these as `(:variable ?x)` and so on. `:vector` becomes `list`, and `:send` goes.
- A fresh variable is named by the form, its path in the top-level form, and the hint. The path is needed: the same form written once as a premise and once under `unless` must not share a variable.
- The bounds: 32 expansions in a chain and 16 times the nodes plus 1,024, both as the prelude has them today, and 4,096 matches in all, which is new because every matching rule now runs.

Measured with a throwaway model of the expansion ([simulator/expand.py](simulator/expand.py), [simulator/more.py](simulator/more.py)), every case under every order of its rules.

The rule decided from the agent's option (b), "two clauses conflict only when they turn the same part into the same word", compares one step of expansion. It misses rules that mean the same kind of thing and reach it by different words:

- One member expands `acme/badge` to a `concept`, another to a `deduce`. The words differ, so nothing conflicts, and the form silently compiles to both rules: a claim and two `deduce`s.
- The prelude's own `max` clause gives a `deduce*` and a `concept`, the plain clause a `claim` and a `deduce`. No word is shared, so both are kept: the wrong answer with no error that this rule was meant to prevent.

Proposal 1. Compare what is left once everything is expanded. Each rule's output is expanded to core forms, and two rules conflict when both give core forms of one kind (`deduce`, `claim`, `induce`) and those differ. A concept's claim clause and rule clause still never conflict. Both cases above are refused. `unless` and a send rewriting one `deduce` agree, since either order ends at one form, so no merging part by part is needed.

Proposal 2. A rule about syntax takes only forms of its own operator, never the form around it. Of the prelude's clauses, four do otherwise: `unless`, and the three for a send in a rule's head. Comparing finished forms makes them agree, but the forms visited double with each `unless` (12 premises, 4,096 forms). Both can be the compiler's own reading instead: `(unless P)` among the premises is already what a core form's `:unless` means, and a fact concluded with no subject is the fact of the entity its relation and value derive. With them gone, no rule needs parts, carrying or merging.

What stays possible under both: a member's rule that adds a form of another kind, an `induce` beside a badge's `deduce`, is kept without an error.

## Forms inside a form, and a review of specification 001 (a second session, 2026-12-22)

A second session reviewed specification 001 at `f88e952` and again at `f72dfa1`, and put three questions to Irakli. What it ran is in [simulator/bound.py](simulator/bound.py).

Decided, Irakli (2026-12-22):
- "Libraries too", asked whether a library can define sugar that sits inside another form. Read with the rule above: a library's rule says what its own form becomes where it stands, and changes nothing of the form around it. The question said "as `unless` does", and `unless` moved a premise to another part of its rule, which the rule above gives no library. To confirm that in place is all he meant.
- "Complete expansions", to the question proposal 1 above answers, asked before the session had read his answer on this branch.
- "Same document", asked whether a rule that an expansion gives is in force for the document it comes from, or only for later documents. The session recommended it, for the `syntax` sugar sketched above: with it every definition of a macro is the output of an expansion, and "later only" would stop a document from defining a form and using it. Written as passes: each pass expands the document with the stored rules and the rules the pass before it gave, until a pass gives the same rules; the last pass is the document's, and one that does not settle within a bound is refused. Today's expander already walks a document in passes and takes a walk again when its rules in force changed (`phase/expand.rs` on `feat/notation-integration`).
- "I did not decide that", asked whether he decided that a concept with a short name gives only a rule, and one with a full name also a claim. The prelude does so, by its test `(:relation ?r)`, and specification 001's example under "Premises beside the pattern" still says "whose relation has a short name". What he has said of it: a concept needs no claim of its own (R55, 2026-12-14), and a concept's claim and its rule come from two clauses (above, 2026-12-22). The claims section written the same day has a concept give its claim when none is in force, which does not rest on how the name is written. So the example is to be rewritten, and `(relation ?r)` has no decided meaning or spelling.
- "Anywhere outside quote", asked where the forms inside a form are looked for. The other option, which the session recommended, was only where a core form takes a premise or a head. So an application whose operator is a reference is expanded at any depth outside a backtick, and a form that is meant as data is quoted.

Taken by the session, to confirm. Each is an "Open:" note or a changed line of specification 001:
- The bound counts the steps of one chain, and not every match that was tried. Counting matches makes the bound depend on the method. With n parts of one form, each rewritten by a match of its own, the algorithm read literally counts 64 matches at n = 4, 109,600 at 8 and 1.3 billion at 12. Expanding each distinct form once counts 32, 1,024 and 24,576. The longest chain is n. The model `expand.py` already counts a chain (`fuel`).
- Outer first is decided above ("a macro reads the parts of its form as written"). Withdrawn by the session and decided otherwise below ("No, as written only"). Was: added to it: after a form inside is expanded, the forms around it are tried again. Where no rule matches `(app/total (app/price ?x))` and `(app/price ?x)` expands to `?p`, a rule for `(app/total ?p)` applies only then.
- Two matches on one form inside are two readings of one place, compared by what the top-level form ends at under each. A form inside has no kind of its own. A premise that two libraries expand differently is then refused and never merged, which is the pitfall Irakli named ("an incoherent set").
- A form inside whose operator has rules, none of which matches, is refused as unmatched. One whose operator has no rule is left to what compiles the core form around it.
- A diagnostic of a form inside points at that form's path in the top-level form, followed by the part's path in it. A form that an expansion wrote points at the form the expansion replaced, as `Member::made` does today (`phase/core.rs` on `feat/notation-integration`).
- Every match is followed to its end, and no rule is preferred for naming more of the form: a rule that takes every form of an operator conflicts with one that rewrites some of them first. This follows from proposal 1, and keeps out the ordering by the most specific clause that option U replaced on 2026-12-21. The specification states it as a consequence, with a conformance case. Modelled while the rule for a head without a subject was still in the specification (`bound.py`, its second check): beside a plain `deduce` rule taking any head, it refused every such head.

Found by the session and not yet answered in the specification, to examine one at a time:
1. Answered above, to confirm. Was: negation is not stratified. `unless` over `:syntax/expansion` is allowed in any rule, and in a rule that concludes an expansion it says `p` holds when `p` does not. The algorithm gives it only to rules that conclude an error or a warning.
2. Answered above ("Same document"). Was: which rules about syntax are in force for the document that defines them, above all a rule that an expansion of the same document gives.
3. Answered below ("claims defined on dialog.syntax/expansion"). Was: a stored fact of `:syntax/expansion` or `:syntax/error`. `form:F` is named by content, so a peer can assert one about a form it knows. Nothing says these relations are read only from the temporary layer and from deduction.
4. `:at ?part` binds a node and not a place: in `(f 1 1)` it cannot say which `1`.
5. See "I did not decide that" above. Was: `(relation ?r)`. The prelude's test is of a shape, "a relation written in full, a dotted domain and a name" (`phase/prelude.clj`). The specification calls it a claim in force, and under that reading a concept compiles differently once its claim exists.
6. The reader has no grammar. The tree has no node for a set, though `#{}` is used, and none for the backtick. No labelled term is shown, and `?_` is written beside `_`.
7. "Two core forms are equal when they compile to the same record" rests on a specification of the core forms that is not written, and specification 001 builds only on 000.
8. `expand.py`'s `lift_unless` returns the first `unless` only, so no case ran two bindings of one rule, and no case has a form inside a form.
9. Answered below ("Refuse it for now"). Was: a rule that gives a rule holds a backtick inside a backtick. The specification does not say that `?x` is filled in there too, nor how the inner rule's own variable is written: `?f` in `` `(deduce (?f :syntax/expansion `?output) (?f :syntax/form `?pattern) ... ?premises) `` is a variable that no premise binds, which is refused, unless `syntax/fresh` gives it. The `syntax` sugar above is such a rule, so it is the test.

Decided, Irakli (2026-12-22), on the two answers that met. To the session he had said a rule that an expansion gives is in force for its own source text ("Same document"). To the other session he had said a claim that an expansion gives is not, and that a test it would change is an error ("yes", above). Told of the difference, he said: "Claim provided by expansion perhaps should also be considered, not sure if there is a reason not to." The session gave the one reason it found, a test that a claim is absent: a rule that gives a claim only when none is in force gives it, then does not, without end. It proposed, and he took ("I'd take your proposal"):
- A claim that an expansion gives is in force for its own source text, as a rule is, found by the same passes. This supersedes the "not in force, and an error" of the same day, which is kept above as it was said.
- A rule that concludes an expansion may test that a claim is in force, and may not test that one is absent. A rule that concludes an error or a warning may test either, since it is judged on the last pass.
- A `concept` gives its claim every time, and two equal claims are one. Told as its cost: a `concept` beside a written claim now gives its own claim too, and what holds when the two differ is for the specification of claims. The three conformance cases the other session wrote with `concept` are rewritten with `app/label` and `app/kind`, since specification 001 does not define `concept`.

Taken by the session with it, to confirm: a rule that concludes an expansion may not negate `:syntax/expansion` either. It is the same turn, a rule that gives an expansion when there is none, and the algorithm already gave that negation only to rules that conclude an error or a warning. This answers finding 1 below.

10. A correction by the session of what it told Irakli with the proposal above: "so the passes settle" was too strong. Barring a test of absence removes one cause of passes that alternate, not every cause. A rule that a source text gives can still refuse one of that source's own forms, by an error or by a second reading that makes it ambiguous, and the specification does not say whether a refused form gives its rules and claims to the next pass. The bound on passes catches it either way. It is an "Open:" note in the specification.

Decided, Irakli (2026-12-22): "Refuse it for now", asked whether a rule may hold a backtick inside a backtick, with variables filled in at every depth. The session had recommended filling at every depth, and offered refusal as the safer choice. Told to him as what refusal means: a library cannot write a defining word, Dialog's own `syntax` sugar would be built into the compiler when it comes, and the refusal can be lifted later. This answers finding 9. What follows from it, written by the session:
- No expansion gives a rule about syntax, since such a rule holds a backtick. "Same document" above now serves a rule that is written out in its source text, and a claim that an expansion gives. The `app/define` example and its conformance case are replaced by a written rule for `app/greet`.
- The conformance case of a source text that does not settle is removed. Its example, `app/flip`, needed a rule that gives a rule. The session knows no other example that does not rest on finding 10, and has not proved there is none. The bound on passes stays as a guard, with an "Open:" note.
- Finding 10 is now a proposal in an "Open:" note, to confirm: errors, warnings and ambiguity are judged on the last pass only, and a form gives the claims of each of its expansions in every pass. It is in line with "judged on the last pass", which he took with the proposal above.

Irakli, on reading that his `syntax` sugar could then be no prelude rule: "hmm inability to define syntax rule as prelude rule may be a reason to change my choice there". Not a decision. What he has said before bears on it: a macro is defined by "macro in prelude like we have view/html or something more like macros in lisp", and "we can define prelude macros so simple case stays simple" (both above). The session had named the consequence when it offered refusal, and had not set it beside those words. Checked since, on a small model of patterns and expansions (`simulator/nested.py`, not the expander): with a fill that goes inside a backtick, and `syntax/fresh` for the produced rule's own variable, the sugar is one rule about syntax, the rule it gives expands a use, and an author's variable of the same name as the sugar's is not captured. So lifting the refusal later needs no mark beyond the backtick, on that model.

Irakli (2026-12-22), asked whether a plain fact that states an expansion or an error of a form is refused: "I would imagine those being claims defined on dialog.syntax/expansion etc.. and since dialog. prefix is reserved you can't assert them". Written into specification 001 as the section "The relations of syntax are reserved". It uses the reservation he already decided (R39 in `notation-requirements.md`: "Layers should be written under dialog. prefixed domain which should be rejected even at compile time by everything"), in place of the new rule the session had proposed. Three things it raises, each an "Open:" note there:
- R39 as recorded also refuses "a rule's conclusion" that names a `dialog.` relation (its criterion 15). A library's rule about syntax is a rule with such a conclusion. So `dialog.syntax/expansion`, `/error` and `/warning` need an exception for a `deduce`. Taken by the session, to confirm: without it no library could define a form. The reason he gave for R39, that "rules should not be able to move pointers", does not reach these three, which only the compiler reads.
- As claims they fall under the star (R56, and R14: "alternatives that must all be visible are starred"). An unstarred `dialog.syntax/expansion` would hold one elected expansion of a form. That is the silent winner he rejected on 2026-12-21 ("run all matches, raise conflicting expansions"). Asked of him next.
- Whether the short `:syntax/expansion` stands for the full name. The session found no decision on how a short name reaches a `dialog.` domain.

His earlier message, on the backtick inside a backtick, stands unanswered: whether the `syntax` sugar is part of the first build. The refusal is unchanged.

Decided, Irakli (2026-12-22): "ok we can allow it in core rules that is unnamespcade ones". Read by the session as his answer on the backtick inside a backtick, which it had left with him twice: it is allowed in a rule for an operator without a namespace, which only an implementation's own rules are, and refused everywhere else. This changes "Refuse it for now" above for Dialog's own rules and keeps it for a library's and a peer's. Written into specification 001 under "Patterns and expansions", with the fill at every depth, no second reading of what is filled in, and `syntax/fresh` for the produced rule's own variable. What follows, written by the session:
- His `syntax` sugar can be a prelude rule. The specification shows it as an example and does not define the form.
- A rule that an expansion gives is back, so "Same document" serves it again, and its conformance case is restored with the sugar.
- A library can still define a form that defines forms, by expanding to Dialog's sugar with one backtick. The session had not seen this when it told him that refusal stops a library's defining word.
- A source text can fail to settle again. On the model (`simulator/nested.py`), a library's rule that expands `(app/gen ?n)` to `(syntax (app/gen (s ?n)) (source (app/tick)))` gives 1, 2, 3, 4, 5, 6, 7 rules in seven passes for the source `(app/gen z)`, `(app/tick)`, and a `syntax` form beside its use settles in two. So the bound on passes is needed, and its conformance case is restored with that example.

On the star, asked the turn before: the session had asked him to check whether election reaches what a `deduce` concludes. It could check that itself. R14 says several definitions of one unstarred name are alternatives, "one elected whole", and its state names a test on `feat/layered-todo-m1` (`an_unstarred_concept_of_two_definitions_elects_one_whole_record`). So it does, and the question of the star stands.

Decided, Irakli (2026-12-22): "Starred", asked whether `dialog.syntax/expansion` carries a star so that every expansion of a form is kept. The other option was an unstarred name exempt from election. So the relations a rule about syntax concludes are `:syntax/expansion*`, `:syntax/error*` and `:syntax/warning*`, by his own rule that "alternatives that must all be visible are starred" (R14). `:syntax/form` stays unstarred, the session's call: a form has one tree. Specification 001 and `simulator/nested.py` are respelled. The other simulators (`expand.py`, `more.py`) and the text of this file above keep the spelling they were written with.

Decided, Irakli (2026-12-23): "Conflict plus narrowing", asked what happens to a plain word, one without a star, when two rules give it different results. The three answers that are the same on every replica were put to him: a conflict, as he decided on 2026-12-22; the newest rule wins, as a plain fact's newest value is read; the more specific rule wins. He had said of the last, "I was leaning towards this previously but honestly at this point after so many turns we're still discussing this and I wonder if maybe things got overcomplicated", and of refusing, "Just refusing has downside of having no way of rewriting a rule narrowing such that it will work". So the conflict stands, and a rule can say a shape its form does not have, ``(unless (?f :syntax/form `pattern))``, the agent's proposal for the narrowing. Neither recency nor specificity decides anything. Measured the same day with a probe in the expander, over 13 test targets: a form was taken by more than one rule 9,949 times, nearly all by Dialog's own rules for `concept` (two or three of them) and `effect` (up to five), which are written special case first, then the general case, then a refusal for anything else. They are rewritten apart under #1235. Open, the agent's: a third party cannot add a special case to another author's word without that author's general rule naming its shape.

Direction, Irakli (2026-12-23, later the same day): rules about syntax are regular rules. After a run of the repository's own `app/do` rules showed that the same rules in the opposite order compile a form to an `induce` that writes nothing, and after a list of rules, phases as ranked variants, a rule naming the rule it yields to and a chain of operators were each tried or sketched, he proposed that a rule derive facts about the form and a separate rule pull them: "we could be just asserting something like ?f :mymacro/assert ?fact and ?f :mymacro/retract ?r etc.. and have separate macro that pulls those and produces actual macro". Then: "I think this is more inline with what cinch does and what diagnosticts should be doing with warn and error. I also think syntax rules should be regular rules not something made to look like them". And on where those facts live: "If needed we could assign them custom :meta layer that has own lifetime tied to compilation lifetime". Other words of his from the same sitting: "I don't like calling it fuel, I think budget is a better term" (renamed in code and messages, `205cf6d7`); of a list of rules, "I don't like list because it requires defining them all at once"; and of where things stood, "I find the whole thing bit way to complicated".

What a rule about syntax ends at, Irakli (2026-12-23, after "Measure first"): "I also think this gives us perhaps better framing than syntax/expansion rule could deduce syntax/claim, syntax/deduction syntax/induction all having concrete form that can be then compiled. Syntax rules can produce whatever intermediate relations to get there". The agent's reading, to confirm: the results of compiling a form are relations of the form, one for each kind of core form, and no rule has to conclude a form that is expanded again. What follows from it, the agent's:
- A claim and a rule from one form are values of two relations, so they stand together with nothing said (invariant 3 of specification 001, and his point of 2026-12-22).
- One operator building on another shares its intermediate relations and concludes no form of it: `app/assert-each` derives the facts `app/do` pulls. So a rule need not derive facts about a form it made, the fourth lack listed below.
- Open: a form inside another, `(app/overdue ?t)` among a rule's premises, ends at none of the three. It stands for a premise, so it needs a relation of its own that the rule for the form around it pulls.
- Open: whether each of the three holds a whole core form, which a rule must then collect many facts into (the third lack below), or its parts, which the compiler assembles into the one atomic record, as he decided of compiled forms on 2026-12-22. #1340 tries the first on the engine.
- Open: whether the three carry a star. A plain one holds one value of a form, and two rules that give different ones are his conflict of 2026-12-22 without a rule written for it.

What that sitting ran, all on the repository's `tests/fixtures/core-form.clj` and none of it committed:
- The seven `app/do` rules written in the opposite order take a form by `do/write` first, and it compiles to `(induce {:when #{…}})` with no error. This is today's behaviour.
- With every matching rule run and expansions compared at the form, the same rules are refused as ambiguous in both orders; with ten `unless` premises added to six of them they compile alike in both orders.
- A chain of operators, `app/do` to `app/do+assert` to `app/do+assert+retract` to `induce` (his), with one rule each, takes no form today, because a set pattern cannot take every member of one shape and leave the rest. A prototype of that pattern, `#{... (assert ?fact) ... ?effect}`, 26 lines in `pattern.rs`, makes it compile alike in both orders, with no member of the shape as well. The patch is kept by the session, not on a branch.
- A rule that concludes `(?f :mymacro/assert* ?fact)` from `(?f :syntax/form …)` is refused today: ":syntax/form is a relation no claim declares". `:syntax/form` is a premise the expander reads itself, and no relation.

What the engine has for it, by reading the code on 2026-12-23 and running nothing (`rust/dialog-query`, `rust/dialog-repository`):
- Negation that is checked for cycles over the whole rule set, a rule closing a cycle set aside (`session/dependencies.rs`); recursion by a semi-naive fixpoint (`concept/query/fixpoint.rs`). So "an error where no rule expands the form" and an order derived from what each rule reads are the engine's already.
- A memory-backed line of facts, `Ephemeral` (`repository/ephemeral.rs`), read with rules added and not stored (`QueryLayer`). It is what a `:meta` layer with the lifetime of a compilation could be.
- A form as a value and as an entity, `Syntax::value()`, `Syntax::entity()`; a form stored as a fact and read by pattern is in tests only (`tests/notation.rs`). `design/macros/design-forms.md` decided "a form is a record" on 2026-11-11.

What it lacks, the agent's list:
1. The check is not asynchronous and runs no query; the engine's evaluation is asynchronous.
2. A premise that takes a syntax value apart by the notation's patterns, with `...` and sets. The engine's own map pattern matches a map of exactly its keys.
3. ~~Collecting every match into one value in a rule.~~ Wrong, corrected by the measurement below: the notation accepts `(distinct ?a)` and `(count ?n)` in a rule (`phase/fold.rs`). What is refused is the engine's own `reduce` clause on a deductive rule (`ReduceInOpenRule`, `rule.rs`).
4. An expansion is a form that needs facts of its own, so rules derive facts about entities they make, bounded by a budget.
5. The cost. `design-forms.md` lists "asking dialog for an expansion is cheap enough" as hypothesis H3, not measured.

Measured (2026-12-23, #1340, branch `spike/syntax-rules-on-engine`, test `spike_engine`; he chose "Measure first" over revising the specification). Debug profile, one machine, the numbers of one run; the raw lines are in #1340.
- It works with no change to the engine. The form is stored whole as one value under `syntax.form/is`; ordinary `deduce` rules written in the notation take it apart with the engine's map and list patterns, give one fact of the form for each assert and each retract, and one rule collects them with `(distinct ?a)`. The result equals the expander's, and is the same with the rules installed in the opposite order.
- H3 of `design-forms.md` fails as measured. A query bound to one form costs 0.23 ms with 10 rules deriving one relation, 2.2 ms with 100 and 175 ms with 1000, with the operator as a plain fact as well, and with one form held as with 1000. `design-forms.md` says what follows from that: "syntax needs to be found by head name". Why it grows was not profiled.
- One query for every form, with the operator as a plain fact, costs 0.06 to 0.2 ms a form with as many rules as forms (10, 100, 1000), which is near the expander's 0.2 to 0.4 ms. With the operator read out of the whole value it costs 5.9 ms a form at 1000.
- A form costs 10 to 12 times the expander's as built: 2.4 to 4.1 ms against 0.21 to 0.41 ms. About four fifths is `Syntax::value()` run twice. The queries alone are about twice the expander. The engine's side builds no `induce`, so the two are not like for like.
- "Some member of a set" needs a helper relation and a recursive rule over every suffix, since the engine's list pattern matches a prefix only. This is the second lack above, in the form it takes.
- A pattern that spells the operator wrongly gives no rows and says nothing. The derived relations answer differently by layer (`:memory`, `:session`); not investigated.
- Not shown by it: a compiler path that writes the facts, a layer with the lifetime of a compilation, rules held in memory, an `induce` built by a rule, rules of more than one premise at scale.

Two follow-ups the same day (#1340, second comment), after he asked for an assessment of the direction and "whether it could be made as efficient", and said of two authors' rules: "seems like this also something we'd be able to report simply by getting multiple syntax/deduction's".
- A query bound to one form evaluates every rule deriving the relation, about 28 µs a rule up to 250 rules, and more past a cache of 256 rewrites (read in `concept/query/plan_cache.rs`, not confirmed by changing it). One query for every form is linear in rules plus forms, 0.09 to 0.2 ms a form from 125 to 2000, with the operator as a plain fact. Nothing in the engine leads from a constant in a premise to the rules that could match.
- Two rules that conclude different values of a relation of one value for one form: a select gives one of them, the same with the rules installed in either order, and reports nothing. Of a starred relation it gives both, and a rule counts them. So two deductions show as two only if the relation is starred, and then a form that is meant to give two is not told from two authors who disagree, unless each rule concludes one collected value.
- A count over derived rows answers in another layer than the rows; the code says the layer of a fold "is not decided".
- A head builds values and the fixpoint is bounded by 1000 rounds and by no size (read, not run). A rule about syntax that concludes a form another rule reads would need a budget the engine does not have.

His answers to that assessment, Irakli (2026-12-23):
- Of "some member of a set" having no pattern in the engine: "fixing it in the engine helps us here and everywhere else as opposed to having something here and not in the query engine or implementing it again there". Of the pieces moving from the notation to the engine and serving rules about data too: "Exactly".
- Of the layer: "Maybe we don't even need :meta, if everything is derived no actual :meta layer is needed. We could also perhaps consider how counts could be surfaced if we do keep :meta".
- Of two authors' deductions: "We could also inverse the relation order so you can have many to one. My point is we could spot multiple deductions and refuse compilation, even though details will need working out."
- Of the cost of a query for one form: "But rules get cached no ? Or maybe we could introduce separate cache for syntax rules, point is is there inherent limitation that makes regular rules inferior to whatever we were building ? Also note that those needed storing and syncing also which we get out of the box if syntax rules are just rules".
- Of whether a rule may conclude a form that is expanded again: "Ideally yes, but I might be able to compromise. Maybe we could also have version where we differentiate e.g. we could also have syntax/expansion relation that tells engine expansion took place but it needs to be expanded still".
- "Perhaps there is a hybrid approach between the two. In practice it's ok for syntax rules to be not exactly the same kind of rules as others, yet I'd like that to be invisible to the author of the syntax rules."

The agent's reading of the hybrid, to confirm with him:
- A rule about syntax concludes, of a form, either results (a claim, a deduction, an induction, an error, a warning, through whatever relations of its own) or an expansion, a form that stands in its place and is compiled in turn.
- The engine evaluates the rules over the forms of a source text in one query, which ends, since no rule in it concludes a form the same query reads. The compiler takes the expansions, makes them forms, and asks again. The bound (the chain of 32, the budget) is on that loop, outside the engine.
- A form has one expansion. Two rules that give different ones are his "Conflict plus narrowing" of the morning, raised at the form, "at the expansion" as he said on 2026-12-21. Work inside one form, such as moving each assert, is facts of the form and no chain of expansions. The repository's `app/do` fixture, seven rules each rewriting the form a little, would be written again in that style.
- The forms need not be in a layer: the engine has rows supplied by the notation with nothing stored (`dialog-query/src/supplied.rs`, `syntax/read`, `syntax/expand`, `syntax/analyze`). No rule may read those today (`SuppliedInRule`, `rule/analyzer.rs`). The forms are still given and not derived.
- What "invisible to the author" asks, the agent's: everything a rule may do, a rule about syntax may do; a query can read what they conclude (#1236); and they are stored and synced as rules are (#1189), which asks that a pattern after a backtick, with `...` and sets, be something the stored form of a rule can say.

Go-ahead, Irakli (2026-12-23, evening): of the constant factor and the unexplained cost of turning a form into a value, "Sounds like maybe it's worth figuring out". Then: "I think you should pursue this angle tonight as I head to bed. Please don't block on me, if some decision is needed capture it for me to review tomorrow and make interim one which you'll find most coherent and rational given a design. I also told notation workstream agent to assume that macros may not make it to 0.6 or just hold 0.6, implying that none of it's work should block on you." The interim calls of that night are under "Interim calls, night of 2026-12-23" below, each to confirm.

Two more from him before he left (2026-12-23): "If you need side explorations consider spawning agents in their own env so that we better utilize resources", and of where the forms are: "you could also consider just using :channel for source form relation. I think it may make :meta redundant especially since everything else is deduction". What a channel is, from the code (`rust/dialog-repository/src/channel.rs`): a layer whose rows live one tick of a dispatch; what a dispatch writes into one is the next tick's stimulus and lands on its outside end. The agent's reading, being tested on `spike/syntax-forms-in-channel`: compiling a source text is an invocation, its forms are rows of a channel, and an expansion "that needs to be expanded still" is a row written into the channel for the next tick, so the dispatch's ticks are the loop. Not known before that test: how the compiler reads what the rules conclude, whether such an invocation publishes anything, and whether rules that are not installed can take part.

Interim calls, night of 2026-12-23. Taken by the agent while he was away, each for him to confirm or change. The slice is #1353, branch `feat/syntax-rules-on-engine`; what it found is added below as it lands.

| # | Call taken | Why, and the alternative |
|---|---|---|
| 1 | The slice runs beside the expander. A rule's results go to today's compiler; Dialog's own sixteen rules are not ported. | Six of them call formulas only the notation has (`syntax/effect`, `syntax/bound`, …). The alternative, porting them first, puts the bootstrap before any evidence. |
| 2 | An author's rule is lowered, by the notation, into an ordinary `deduce` over real relations, which `check` accepts as any rule. | It is his "invisible to the author", and the lowered rule is stored and synced as rules are (#1189). The alternative, one formula that runs today's matcher inside the engine, covers every pattern at once but keeps the matching outside the engine, which he argued against for the member of a set. Kept as a fallback for patterns the engine cannot say yet. |
| 3 | "Some member of a collection" is a formula of the engine, `collection/member`, one row a member, a test of membership when its output is bound. | His call that it belongs in the engine. A formula, since the engine's patterns give one set of bindings and a formula may give many rows. The alternative, a set pattern in the engine, changes what matching returns everywhere. |
| 4 | A form's operator is a fact of its own beside its value. | Measured: a guard read out of the whole value costs rules times forms (37.8 s at 2000). It is head-word dispatch (#1215) said as a fact. |
| 5 | Results are `:syntax/claim*`, `:syntax/deduction*`, `:syntax/induction*`, each a core form; `:syntax/error*` and `:syntax/warning*`; and `:syntax/expansion`, one a form. Their attributes are under `syntax.`, not `dialog.`. | His framing of the afternoon. A rule cannot conclude a `dialog.` attribute today, so his earlier "claims defined on dialog.syntax/expansion" would need that rule relaxed for Dialog's own rules; left for him. |
| 6 | Each conclusion carries the name of the rule that gave it. Two values of one relation for one form are a conflict when two rules gave them, and stand when one rule gave both. A form with an expansion and a result is refused. | It tells "meant to give two" from "two authors disagree", the detail he left open. The alternative, refusing any second deduction, forbids a form that means two rules. |
| 7 | The loop is the compiler's: one query for all forms, the expansions made forms, asked again, bounded as today (32 in a chain, the growth limit, a cycle refused). | His `syntax/expansion` "that needs to be expanded still". The alternative, his channel, where a dispatch's ticks are the loop, is tested apart on `spike/syntax-forms-in-channel`. |
| 8 | The forms are held in memory for one compilation and nothing is committed; rules take part without being installed. | Rules in force for a text are Dialog's own and the text's own, before anything is committed. To be replaced by the channel if that test shows a compile can be an invocation that publishes nothing. |
| 9 | Chains of small rewrites of one form are not carried over. `app/do` is written again as facts of the form. | In one round every rule that matches concludes, so seven rules each rewriting a little would give seven expansions. |
| 10 | A pattern the lowering cannot say yet is refused by name, never lowered to something near it. | A silent near-miss is the failure he called "not great" of a misspelt operator, made by the system. |
| 11 | Three explorations run in their own environments, as he suggested: why `Syntax::value()` costs 0.8 ms a form (`perf/syntax-value-cost`), the engine's cost a rule for a query bound to one entity (`perf/query-rule-dispatch`), and forms in a channel (`spike/syntax-forms-in-channel`). No pull request is opened for any of it. | |

Found that night: the forms of a source text as rows of a channel (branch `spike/syntax-forms-in-channel`, test `spike_channel`, commit `1b679894`, whose message holds the raw lines; built and run by a session in its own environment, not rerun by the agent that wrote this).
- It works on the engine as it is. Forms sent into a named channel, `channel:syntax`, are taken apart by the same five rules in the tick, and the derived facts equal the first spike's. The loopback channel was not used: it hands the form back out as a command.
- Nothing is stored. No publish, put or import is performed, and the head does not move. An invocation leaves revision rows of the channels in the stack's own session layer, in memory.
- Rules that are not committed take part, written into `session:` by the same dispatch that sends the forms. They stay there until retracted, so a failure between leaves them. A dispatch that takes rules for its own duration does not exist.
- The loop works as his `syntax/expansion` "that needs to be expanded still": an `induce` writes the expansion into the channel and the next tick takes it. The bound is 16 rounds (`MAX_ROUNDS`, `repository/branch/transaction/induce.rs`). At the bound a rule committed earlier is set aside and the dispatch still answers ok: fourteen expansions in a row compile, fifteen give nothing and say nothing unless the host reads the `dialog.rule/set-aside` rows.
- How the compiler reads the results: a read inside `Stack::transact` sees nothing, since a channel keeps no table. What works is an `induce` copying each result into a second channel, read after the dispatch, or committing a transaction that is never published and reading what it induced (`StackBatch::induced`, which its documentation does not promise).
- A relation derived by a fold answers in `memory:` and not in the channel, so it is not confined to the compile: with a form's fact also held by the primary, the compile gave records for that stored form too. This is the fold's layer that the engine's code calls "not decided", and it has to be decided for this to be sound.
- It costs what the overlay costs, and both are mostly `Syntax::value()` and `Syntax::entity()`. The dispatch is 0.4 to 0.6 ms a form at 1000, and about 2 ms for one form alone.
- Every way is asynchronous and needs a stack and an environment; `check` is synchronous and takes neither.

The agent's reading of it, to confirm: the channel can be where the forms are, and it makes a layer of its own for them unnecessary, as he thought. Three things stand between it and use: the fold's layer, a bound that is reported and is the compiler's to set (16 is half of today's 32, and silent), and rules for the duration of one dispatch. Until then the slice holds the forms in memory and loops in the compiler (calls 7 and 8 above).

Found that night: why a form cost 0.8 ms to turn into a value, and the cost removed (branch `perf/syntax-value-cost`, based on `feat/notation-integration`; its last commit's message holds the numbers; built and run by a session in its own environment, not rerun by the agent that wrote this).
- The cause: `Syntax::value()` built a finished composite at every node, and a composite that holds another was written by reading the nested one back and writing the whole again. Every node paid for everything under it: applications nested 1, 2, 4, 8, 16, 32 deep took 18, 47, 140, 486, 1832, 7274 µs. For the 688-byte form the encoder ran 56 times and wrote 8,728 bytes to end with 688.
- After: the tree is drafted whole and written once. For that form `value()` went from 590 to 57 µs and `entity()` from 656 to 87; all 379 forms of the fixture documents from 137 to 13.7 ms; nesting 32 deep from 7,274 to 87 µs. A value already built is named without building it again (`Syntax::entity_of`, 28 µs).
- No value, byte or entity changed: every fixture form's entity and bytes were recorded from the code before the change and are compared whole (`tests/syntax_identity.rs`, 394 forms).
- It ran: `dialog-corpus` 380, `dialog-query` 1,556, the notation's library 171 and each of its 123 test targets, all passing; clippy and fmt clean. Not run: the perf and soak gates, a browser, the other crates that build on `dialog-corpus`.
- What is left, about 70 ns a byte, is in how a form is kept: every node is a map naming its type, and a set's members are each written apart to be ordered. Removing it changes the entity of every form, so it is a proposal and nothing more.
- Its calls to confirm, the two that matter: a new public way to build a composite in `dialog-corpus` (`CompositeDraft`), and the corpus's encoder written again with the old one kept as the tests' reference.

Found that night: the engine's cost a rule (branch `perf/query-rule-dispatch`, based on the measurement branch; same caveat).
- Both readings of the afternoon held. The rewriting of every rule for a read that names a layer, kept in a cache of 256, was the step: 62 of 96 ms at 1000 rules. Every rule's body was evaluated, 10 to 13 µs each.
- After: a rule set indexes its rules by a guard, the first premise that reads a relation of the rule's own entity with a constant, and a read with its entity bound evaluates the rules whose constant the entity holds, and those with no guard. A query bound to one form costs 0.08 to 0.13 ms from 10 rules to 2000, where it cost 1.3 to 212 ms. The rewritten rule set is kept with the rule set, so one query for every form is also about twice as fast: 142 ms at 2000, from 282.
- It is general: a rule about data guarded by a kind is dispatched the same way. Under its tests every read also evaluates the rules it left out and fails where one derives something.
- It ran: `dialog-query` 1,556 passing with 13 new, `dialog-repository` 1,882 on the commit before the last, the notation's targets it was asked for. Not run: the perf and soak gates.
- Not helped: a guard inside a pattern over a whole value, which is no premise of that shape. So the operator as a fact of its own (call 4 above) is what makes a rule about syntax dispatchable.
- Its calls to confirm, the ones that matter: dispatch only where three or more rules share a guard; a number is never a guard; no dispatch for a rule that folds or a read binding each layer.

Built that night: the slice (#1353, branch `feat/syntax-rules-on-engine`, head `4ebc02df`; the agent that wrote this reran its 20 tests, all passing).
- An author writes

  ```clj
  (deduce (?f :app.do/assert* ?fact) :name :app.do/assert
    (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))
  (deduce (?f :app.do/retract* ?fact) :name :app.do/retract
    (?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?others} ... ?keys})))
  (deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
    :name :app.do/induce
    (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
    (?f :app.do/assert* (distinct ?asserts))
    (?f :app.do/retract* (distinct ?retracts)))
  ```

  and the first becomes the ordinary rule

  ```clj
  (deduce (?f :app.do/assert* ?fact)
    (?f :syntax-form/operator "app/do")
    (?f :syntax-form/value {:operand {:items [] :terms {:effect {:entries ?members1 :type :map} ... ?keys} :type :parameters}})
    (?members1 collection/member [_ {:operator 'assert :operand {:items [?fact] :terms ?terms1 :type :parameters} :type :application}])
    (?terms1 = {}))
  ```

- For the `app/do` forms of `tests/core_form.rs` that assert, retract and read, the result equals the expander's with the fixture's seven rules, with the three rules in either order. Compared by entity after dropping named parts that are the empty set.
- An operator that concludes an expansion to an `app/do` form compiles through the loop. A form that expands to itself, a chain longer than 32 and a form that grows without end are each refused with the expander's errors. Two rules that conclude different expansions of one form are refused: "(app/greet ?p) fits more than one definition, `greet/hello` and `greet/hi`: the rules conclude different expansions: retract one of the rules, rename the operator one of them takes, or have one leave this shape to the other with an `unless`". A rule refuses a form by concluding `:syntax/error*`, and warns by `:syntax/warning*`.
- Nothing is committed and there is no branch: the forms are in a store in memory and the rules are laid over the read.
- The engine gained `collection/member`, a formula giving each member of a list or a set (`dialog-query/src/formula/collection.rs`), usable by any rule.
- Two costs in the engine were found by it and removed, each general: a rule that folds was folded again for every row that read it (`ae29dcef`), and a read with no branch line assembled its rule set again for every derived read (`ba1cae61`). Before them the slice was 220 times the expander at 100 forms and grew with the square.

The interim calls it took, beyond those above, each to confirm:

| # | Call taken | The alternative |
|---|---|---|
| 12 | What an author writes: `:syntax/form`, `:syntax/expansion`, `:syntax/claim*`, `:syntax/induction*`, `:syntax/deduction*`, `:syntax/error*`, `:syntax/warning*`. What it is lowered to: `:syntax-form/operator`, `:syntax-form/value`, `:syntax-form/key*` and `:syntax-rule/…`, under the attributes `syntax.form/…` and `syntax.rule/…`. | One set of names for both; `claim` refuses a dotted short name, so the lowered ones are hyphenated. |
| 13 | A conclusion on a system relation is kept as `{:rule "name" :is value}`. A rule with no `:name` is named by its relation and six characters of its entity. | No provenance, and any second value refused. |
| 14 | The rest of a set, `... ?others`, means every member left, and may be named only there; a rule that reads it elsewhere is refused. | Computing what is left, which the engine cannot say in one premise. |
| 15 | A key a form may leave out, read by a set or list of nothing but a rest, lowers to two rules, with the key and without it; at most three such keys, at the top of the form. | An optional pattern, which the engine does not have. |
| 16 | Rules that conclude by one result relation for one form must conclude the same forms; a form with an expansion and a result is refused; a word that has rules and gets no conclusion is `Unknown`; a word no rule takes passes to the compiler. | |
| 17 | Every read and fold of a gathering rule names `:in :session`, since a fold beside a read that names no layer silently gave the empty set. | Deciding a fold's layer in the engine, which is the gap the channel test also met. It needs deciding there. |

What the lowering refuses, by name, as not yet supported on the engine: a part after a rest; a pattern for each remaining part; several named members of one set; a set of several members with a variable and no rest; a rest read elsewhere; variable map keys; `:of` in a struct pattern; a key that may be left out below the top of the form; more than three such keys; a pattern applying no word; a quote inside a pattern or template; a premise reading what a rule about syntax concluded by `:syntax/…`; `unless` of a form pattern; `:syntax/expansion*`; a `(refusal …)` conclusion; a variable only a template names. Not built in it: forms inside forms. A session extends it that night for the last two and for the rest of the fixture.

Measured that night, the three together (branch `spike/syntax-rules-combined`: the slice, the rule dispatch and the value drafted once; `SLICE_COUNTS=1,10,100,1000`, debug profile, one run by the agent that wrote this):

| forms | through the engine | of which the queries | today's expander | ratio |
|---|---|---|---|---|
| 1 | 26.0 ms | 23.9 ms | 0.36 ms | 72 |
| 10 | 40.9 ms | 37.9 ms | 2.8 ms | 15 |
| 100 | 158 ms | 102 ms | 26.7 ms | 5.9 |
| 1000 | 1,281 ms | 803 ms | 194 ms | 6.6 |

- The slice alone was 14 times the expander at 100 and 1000 forms. With the value drafted once, making the forms' values fell from 0.86 to 0.11 ms a form and decoding from 0.78 to 0.17.
- What is left is the queries: about 0.8 ms a form and about 24 ms whatever the number of forms. One form alone, as typed at a prompt, costs 26 ms against 0.36. Reading and compiling the three rules costs 50 ms once.
- On that branch the test of recorded identities fails for 19 forms, all of the two fixture files that are written differently on this base than where the record was taken; the other 375 are as recorded.
- Two sessions took it from there that night: where the queries' time goes (`perf/syntax-rules-query-stage`), and matching a form pattern by one formula that runs today's matcher, for a comparison of coverage and speed (`spike/syntax-match-formula`).

Built that night, after the slice (same branch, head `cfb2d99f`; 43 tests pass and one is ignored, rerun by the agent that wrote this, with the expander's own targets `core_form`, `inner_forms` and `rule_relations` unchanged and passing).
- A form inside a form is asked of the engine and expanded in its place, as the expander does it: once the form around it is a core form, at any depth, never inside a quote, and the form around it is not asked again. Compared with the expander for the cases of `tests/inner_forms.rs` the lowering can say.
- A variable only a template names is new at each use, and the same wherever and whenever the same form is compiled: `?due` becomes `?due-69846aa4cb25`, twelve hex digits of the reference of the written form, the place of the use in it and the step. Named once, it refuses the rule, as decided on 2026-12-22.
- The whole of the repository's macro is written as fifteen rules on the engine: one fact for each assert, retract and derive of an `app/do`; an `induce` and a `deduce` that each gather with `distinct`; and `app/assert-each`, `app/retract-each`, `app/derive-each` and `app/derive`, each an expansion to an `app/do`. For every case of `tests/core_form.rs` but one the result equals the expander's with the fixture's rules, in either order of the rules. The one, ignored by name: a run of keyword pairs after the effects, which an engine list pattern cannot take.
- A text that defines rules about syntax in this style and uses them is checked whole by one entry point beside `check` (`dialog_notation::syntax_rules::check`, asynchronous, hidden from the documentation), and gives the same analyzed forms and compiled rules as the same text with the uses written out by hand.
- A rule leaves a shape to another by reading the form under `unless`: two rules for one operator are a conflict without it and compile with it. This is his "Conflict plus narrowing" on the engine.

Its interim calls, each to confirm:

| # | Call taken | The alternative |
|---|---|---|
| 18 | A form inside another that concludes a result (a claim, a deduction, an induction) is refused; it may conclude an expansion, an error or a warning. | Reading a result as premises of the form around it. This is the open point of the afternoon about a form among a rule's premises. |
| 19 | The form around keeps its written spelling when a form inside it is replaced. | Giving the core form, which loses what a `concept` declares. |
| 20 | A new variable's name is one a person could write, `?due-` and twelve hex digits. | A name with a mark no one can write, which the analyzer and the reading back of a value refuse today. The cost: two names could meet by 48 bits of a hash. |
| 21 | In the entry point a rule is taken as a rule about syntax when it has a backtick or a `:syntax/…` relation, or concludes a relation such a rule reads. | A mark the author writes. As it is, a rule about data that concludes such a relation is taken as one about syntax. |
| 22 | A rule's `unless` of a shape is told by the pattern's text, not the other rule's name. | Naming the rule one yields to, which he turned away from in the afternoon. |
| 23 | An `app/do` with no effect is `Unknown`, where the fixture's rules give an empty `induce`. | A rule for it. |

Not done in it: the prelude's steps are not counted toward the chain of 32; the driver has no budget of work beside the chain and the growth; what a rule says of a form made by a rule points at the whole written form.

Compared that night: a form pattern lowered to engine patterns, as the slice does, against one premise that asks today's matcher as a formula (branch `spike/syntax-match-formula`, commit `0823cecc`, whose message holds the raw lines and the ported rules; built and run by a session in its own environment, not rerun by the agent that wrote this). This is call 2's alternative, measured.
- The formula says the whole fixture, fifteen rules, the keyword pairs included, and gives what the expander gives for ten forms. The patterns refuse four of the fifteen as written ("a part written after `... rest`"); written around that, nine of ten forms come out right and the one with keyword pairs after its effects comes out wrong, the pairs taken for premises.
- Of the lowering's refusals the formula says: a part after a rest, a pattern for each part, a rest read elsewhere, several named members of a set, a variable map key, a key left out below the top, a quote in a pattern, `unless` of a form pattern that shares no variable with the rule. Both still refuse `:syntax/expansion*`, a `(refusal …)` conclusion and a premise that reads what a rule about syntax concluded.
- Speed: no difference at 100 or 1000 forms that is outside the machine's noise (the expander, the same code in both, moved by 1.7 times within one run). The formula is faster for one form (13 to 18 ms against 31 to 33) and at reading the rules. Both are 5 to 8 times the expander at 1000. Inside the formula's queries at 1000, matching and filling are about 225 ms and turning values into trees and back about 500; the rest, 0.5 to 0.75 ms a form, is the engine around the formulas, and the patterns pay about the same.
- What it costs. A rule that holds such a formula means what the notation crate does: the engine refuses that today (`SuppliedInRule`), for the stated reason that a stored rule's meaning would then live outside it. Asked where no matcher is supplied, the query fails; the rule is not set aside. The pattern is carried as text, so two rules that differ in a pattern variable's name are two rules. What a pattern means is checked when a form is expanded, not when the rule is read. A pattern that matches a form in more than 1,024 ways fails the query for every form of the text.
- "Every match" was defined for the matcher: one way for a call's parts, a map and a rest; for a set naming k members, every assignment of them to distinct members.
- Its recommendation: the formula for every pattern if the lowered rule never leaves the compiler, the authored rule being what is stored and synced and lowered again where it is used; engine patterns alone if the lowered rule must be stored. It names the question that decides: is it the authored rule or the lowered one that is stored and synced.
- And the question it puts above that choice, in its words: "What the engine buys for syntax rules, and whether that per-form cost can go, is not answered by this spike and decides more than the choice of matcher."

The agent's reading of it, to confirm (call 24): what is stored and synced is the rule as its author wrote it, and lowering is done where the rule is used, as a view of it. Then his "invisible to the author" holds either way, #1189 stores what the author wrote, and which way a pattern is matched is the compiler's to choose and to change. It leaves his point of the evening open, that a member of a set belongs in the engine for rules about data: `collection/member` stands for that whichever way forms are matched.

Measured that night, after the queries' cost was taken apart (branch `perf/syntax-rules-query-stage`, by a session in its own environment; then merged with the extended slice on `spike/syntax-rules-combined`, `76fdbcba`, where the agent that wrote this ran the 43 tests, all passing, and this measurement, once, on a quiet machine):

| forms | through the engine | values | storing | queries | decoding | today's expander | ratio |
|---|---|---|---|---|---|---|---|
| 1 | 1.40 ms | 0.17 | 0.04 | 1.05 | 0.16 | 0.24 ms | 5.7 |
| 10 | 6.2 ms | 1.2 | 0.3 | 3.5 | 1.2 | 1.7 ms | 3.6 |
| 100 | 50.2 ms | 11.0 | 2.3 | 25.3 | 10.4 | 17.1 ms | 2.9 |
| 1000 | 504 ms | 108 | 24 | 250 | 103 | 173 ms | 2.9 |

- From 6.6 times to 2.9 at a thousand forms, and from 72 times to 5.7 for one form alone (26 ms to 1.4).
- What was found and removed, each a general change with a test and none special to syntax: a view of a composite compared with itself was read through (`8a7d032c`); a pattern built its value a part at a time, writing it again at each (`0d251374`, the largest: the queries at 1000 forms from 914 to 370 ms); a read with no line assembled its rule set for every query, where now it may keep them, and the driver writes its rules once (`d2b48721`, `b9bcb5cf`: one form from 14.6 to 1.3 ms); a read of one entity walked every entity's folded rows (`5c07241b`, which was a cost growing with the square of the forms); a form concluded alone was hashed to be named (`5555f09`).
- Its instruction counts, which do not move with the machine's load: the queries at 300 forms from 15.8 to 6.6 thousand million; one form from 1,345 to 153 million for twelve queries of which one is cold.
- The first query of a set of rules still assembles the rule set, about 14 ms, once. Half of that is writing patterns as text to name a pattern's whole variable.
- What it says is left, and that it is the shape and not a slow spot: each form is one value; each of the four lowered rules takes it apart again; the answer is built as a new value, read back into a tree by the driver and written again as a value to check it; a part of a value has no bytes of its own, so naming it writes it again. Making every form's value and entity up front, 0.11 ms a form, and storing, are two thirds of the expander's whole cost before a rule has run.
- Run by it at its head: `dialog-query` 1,565 passed, `dialog-corpus` 381, `dialog-repository --lib` 1,862, the notation's lib and nine targets, all passing. Clippy fails with one error, a function never used in `dialog-notation/src/data.rs`, which it takes to be on the base. Not run by anyone: the perf gate and the soak gate.
- Its calls, to confirm: a new public `KeptRules` and `QueryLayer::keeping` in `dialog-repository`, honoured only by a read with no line (against a cache the store owns); a form concluded alone is checked by its value and not hashed.

Started from there that night, each a session in its own environment: the shape itself, a form read once and its result built once, with the expander's cost as the goal (`perf/syntax-rules-one-reading`); and the repository's perf and soak gates run on the base and on the head, to say whether any existing path got slower (`spike/syntax-rules-gates`).

The whole notation suite was run on the extended slice (`feat/syntax-rules-on-engine`, `cfb2d99f`) by the agent that wrote this: 123 test targets, the lib and the doc tests, 1,516 passed, none failed, 8 ignored.

Measured that night, the shape changed (branch `perf/syntax-rules-one-reading`, `0a02d447`, by a session in its own environment; the agent that wrote this ran its 43 tests, all passing, and the measurement, once):

| forms | through the engine, a form | today's expander, a form | ratio |
|---|---|---|---|
| 1 | 0.83 ms | 0.24 ms | 3.4 |
| 10 | 0.22 ms | 0.18 ms | 1.2 |
| 100 | 0.14 ms | 0.17 ms | 0.8 |
| 1000 | 0.15 ms | 0.20 ms | 0.7 |

- Rules about syntax on the engine now cost less than the expander for a text of a hundred forms or more, with the author's rules as written and the 43 tests unchanged. Across the session's runs the ratio at 1000 was 0.8 to 1.0; the expander's own time moved by a third between runs, so its count of instructions is the comparison to hold: a form at 100 costs 0.90 million through the engine against 1.40 million through the expander.
- What changed. The form is no longer handed to the engine as one value. The driver reads each form once, as the tree it holds, against every pattern of the form's word, and keeps as facts only what the rest of a rule reads: that the form fits, and what each variable took where a premise or a conclusion of the author's own reads it. ``(?f :syntax/form `pattern)`` lowers to reads of those facts. A conclusion by one of the notation's own relations concludes what fills its template, and the driver fills it as a tree; a part only such a template names is never a value. The first rule of `app/do` is now

  ```clj
  (deduce (?f :app.do/assert* ?fact) (?f :syntax-match.p8828465f51fe/v0* ?fact))
  ```

- What this is, said plainly, since it moves the line he drew: the engine no longer matches a pattern. The compiler does, and gives the engine the result as facts; the engine does what is between rules, which is the joining, the gathering, the `unless`, the order that falls out of premises, and telling two rules that disagree. `:syntax/form` is then the one relation whose facts are supplied, and every rule over it is ordinary. This is his "hybrid … invisible to the author" of that evening; it is not "a form is a value the engine takes apart", which is what cost 2.9 times.
- The lowered rule reads facts only the compiler makes, so it means nothing stored. What is stored and synced has to be the rule as written (call 24).
- What it left: one form alone is 3.4 times, 0.6 ms more than the expander. Of 0.83 ms, 0.73 is one query's fixed cost before it reads a fact (the rule layer built again for each query, its key hashed, the plan made), all in `dialog-repository` and `dialog-query`, with the remedy named and not made: a read that takes a rule layer already built, and plans kept for a rule set.
- A debt it made: its matcher over the tree, `syntax_rules/fit.rs`, is a third saying of what a pattern matches, beside the expander's and the engine's, and covers only what the lowering covered. A session was started from it that night to put the expander's own matcher there, in the form that gives every match (`pattern/every.rs` of the comparison above), which should bring the whole pattern language with no formula in any rule (`feat/syntax-rules-one-matcher`).
- Its calls, to confirm: a form is named by its place in the round and not by the hash of its value (two forms written differently and equal as values are two entities; a new variable's name still comes from the written form); the members of a set's rest keep the order written; a relation of a match is named by 48 bits of a hash of its pattern.

Built that night, one matcher (branch `feat/syntax-rules-one-matcher`, `5895d757`, by a session in its own environment; the agent that wrote this ran its tests and both measurements, once, and the expander's `core_form`, `inner_forms`, `match_bound` and the lib, all passing).
- The driver matches by the expander's own matcher, in the form that gives every way a pattern fits (`pattern/every.rs`), and fills a template of the notation's own relations by the expander's own filling. Of `fit.rs` what is left is the walk that says whether a tree is kept as a value. The shared matcher's file gained five lines and the expander's tests did not change.
- The whole pattern language comes with it. The fifteen rules of the fixture as an author would write them, keyword pairs and all, give what the expander gives for 14 forms in both orders of the rules, 28 of 28; the test ignored before passes. Thirteen rules the lowering refused now lower and run; thirteen refusals that are about meaning are kept by name. One authored rule lowers to one rule. 50 tests pass, none ignored.
- A form a pattern fits in more than 1,024 ways, or past the form's budget of work, is refused alone and the other forms of the text stand.
- It costs what the expander costs, no longer less:

  | forms | three rules of `app/do` | the fifteen rules of the fixture |
  |---|---|---|
  | 1 | 3.4 times | 15 times (7.4 ms against 0.49) |
  | 10 | 1.4 | 3.5 |
  | 100 | 1.1 | 1.3 |
  | 1000 | 1.1 | 1.1 |

  The session's own runs gave 1.0 to 1.1 and 1.2 to 1.4. What was lost against the 0.7 of the matcher written for the driver: the expander's matcher and filler copy what they bind, where that one borrowed, about 25 ms a thousand forms. Recovering it means bindings that borrow or share in the matcher the expander uses, which the session left for a decision.
- New with fifteen rules: one form alone costs 7.4 ms, the fixed cost of a query once a relation asked, now over more relations. The session on a query's fixed cost bears on it.
- Still the engine's and not the expander's: a template of an author's own relation is built by the engine, with the refusals it had.
- Calls of it most in need of his eye, of sixteen: a pattern that fits a form in several ways and feeds a template concludes once for each way, so several different expansions are a conflict, where the expander takes the first way (not tested); matching is by structure as the expander's is, so `#{1 2}` and `#{2 1}` under one variable named twice no longer match (not tested); a template that can never be filled refuses the rule when it is lowered, not each form.

Call 25, the agent's, to confirm: a pattern is matched by the notation's one matcher, before the engine, and its result is given as facts; no rule holds a formula of the notation's. Against it: matching by engine patterns (2.9 times, four of the fixture's fifteen rules refused), or by the matcher as a formula in the rule (the whole fixture, no faster, and a rule whose meaning lives outside the engine).

Irakli, the morning after (2026-12-23), on what the night found. His words, with what each was said of.
- Of a pattern matched by the compiler and its result given to the engine as facts: "I don't have anything against it in principal although I don't fully understand what this means. e.g. could matcher be expressed as formula perhaps so it could be used by rules or does it need to be inverted ?"
- Of the matcher as a formula, whose pattern the comparison carried as text: "I imagined :pattern to be quasi quoted form not a string BTW".
- Of the reason for the text, that `...` and what follows it are two members and part in a value: "We should do it maybe we even write it as `..?others` or something". Decided: the two become one node. The spelling is not decided.
- Of a formula that takes the form's entity and finds the tree where the compiler holds it: "That seems reasonable and if you want form you could then have another formula to bring it into but not have it as default." And of whether it would be as fast: "If we can test this without spending too much time it would be interesting."
- What he wants beside the fast path: "I want to be able to show with a queries and formulas parsing, analyzing and compiling as query producing compiled form kind of like eval in lisps. It does not need to be as fast as primary path with inversion, but I think ability to illustrate it important and it allows agents ability to explore and try things without commiting them."
- His main worry: "What worries me the most is whether inversion snuck in assumption that we work with full replica ? Because we don't we work with partial on demand query driven replication and that means syntax rules that are not used should not be replicated etc..." Then: "Ok we need to ensure that design works with partial replication because it's fundamental". Of an index of rules about syntax by the word they take: "Sure we need to index them".
- Of versions and of who may write a rule: "We should absolutely version things so we have path to migrations when necessary. The problem is there is no owner of the relation anyone with write access to db can write things and I don't see how we could prevent others from authoring".
- Of storing the rule as written: "I think my main concert with "authored" is what happens if someone adds another rule could it break or behavior ? Ability to change behavior has benefits but also tradeoffs where detecting breakage can be non obvious." Not decided. The agent's answer, for the record: adding a rule changes what other rules gather or makes a conflict whichever of the two is stored, since a lowered rule is an open rule too; lowering one rule reads no other rule (`lower` takes one form); what storing the rule as written adds is that a newer compiler may read it differently.
- Of the shared matcher copying what it binds: "Share bindings". Decided: the matcher the expander uses is changed to borrow or share.

What follows from it, the agent's:
- Call 21 is withdrawn: a rule is not to be taken as one about syntax because of what another rule reads, since any writer can cause that. What marks one instead is open.
- Since no one owns a relation, what a rule added by another does cannot be prevented, only found: a compiled form recording the rules it went through is the proposal.
- Started that morning, each a session in its own environment: the matcher borrowing what it binds and then `...` read as one node, written as today with the reader taking the form after it as a backtick takes one, to confirm (`feat/syntax-rest-one-node`); a matcher formula that takes a form by its handle, measured against the inverted way (`spike/syntax-match-by-handle`); how partial replication and the storing of rules work today and what an index by word must hold, as a document with the decisions it leaves him (`spike/syntax-rules-partial-replica`).

Irakli, the same morning, three answers.
- Of `...` read as sugar that takes the form after it, written as today: "Your spelling is fine." Decided.
- Of what marks a rule as one about syntax: "Classification can be stored as dialog. Prefixed attribute which is reserved for dialog." Decided. The agent's reading, to confirm: dialog writes the mark when the rule is installed, from the rule's own `:syntax/form` premise, one fact for each word its patterns take, so that the mark is the index by word; a rule with no such premise that concludes an author's own relation is an ordinary rule, found as any is. Its weak point, asked of the session below: where the reservation of `dialog.` is enforced, and whether a writer below the notation, or a peer by sync, can bring in such a fact.
- Of partial replication: "Also lets spike partial replication question to ensure design holds and that we won't have to redo all afterwards". The session on it was told so: the spike first, a replica that starts without the rules compiling a form of one word and fetching that word's rules and no other's, and the document after it, from what the spike showed.

Measured that day: the matcher as a formula that takes a form by its handle (branch `spike/syntax-match-by-handle`, `db1ee4a7`, a spike of about two hours by a session in its own environment; the agent that wrote this ran its 53 tests under both ways, all passing, and the measurement twice).
- The lowered rule keeps the match as a premise and makes no value of the form:

  ```clj
  (deduce (?f :app.do/assert* ?fact)
    (?f :syntax-rule/word* "app/do")
    ({:of ?f :in "t<16 hex>" :pattern "p<id>"} syntax/match ?fact))
  ```

  The tree is in a table the driver holds for the compile; the formula finds it by the form's entity and runs the notation's matcher on it.
- It gives the same results as the inverted way, every test, and costs the same for three rules and more for fifteen, a form against the expander: three rules 1.0 to 1.1 times where the inverted way is 0.9 to 1.2 in the same runs, which is no difference; the fifteen rules of the fixture 1.5 to 2.1 times where the inverted way is 1.1 to 1.4. The session's three runs gave the same order every time.
- Why it grows with the rules of a word: the engine is handed a row for every pair of a form and a rule of its word, fitting or not (47,539 runs of the matcher gave 28,349 rows on the port), where the inverted way stores nothing for a pattern that does not fit.
- What it found that matters more than which way: the engine's own work for a row, about 27 microseconds, is three times the matcher's. So what a design costs is set by how many rows the engine is given, more than by where the matcher runs.
- How the engine's refusal of such a formula in a rule was opened, narrowly: the formula names a table, and a rule holding it is accepted only while that table is permitted on the thread, which the driver does while it compiles and asks its own rules. A stored rule holding it is still refused. Neither of the two conditions the engine's documentation sets for opening it is met.
- Not built in it, and so not shown: a rule matching a form made in the middle of a query (such a form has no handle), and a query asking `syntax/match` of a form it read with `syntax/read`. The pattern is a key into the driver's table, not a quasi-quoted form. `syntax/value`, a form's value from its handle, is there and no test asks it.
- Its reading, and the agent's: this is the path for showing and exploring, beside the inverted way as the path a compile takes. It answers his "could matcher be expressed as formula": yes, by handle, at no cost in a small rule set and at most twice the cost in a larger one.

Measured that day: what one query through a layer of rules costs before it reads a fact (branch `perf/query-fixed-cost`, `d12f5d0`, by a session in its own environment; merged without conflict with the one matcher on `spike/syntax-rules-combined`, where the agent that wrote this ran the 50 tests, all passing, and the measurement, once, on a machine that was busy).
- A warm query fell from 2.20 million instructions to 0.88 million for the driver's query of one form; the part that does not depend on the forms from 1.71 million to 0.39 million. A query through no layer of rules reads as unchanged, 121,977 against 122,343.
- What it was, each a general change in the store or the engine with a test: a layer of rules built its store again for every query, where now it keeps it, guarded so that a layer whose rules change is never answered from the ones it held (`801a104`, and `79fc054` for the driver to lay its rules once); a read with no line made a cache of rules and threw it away (`fa22763`); a fold's plan was made again for each query (`c3ca4a1`). It corrected the earlier profile: planning was 65 thousand instructions, not 760.
- One form alone, a form against the expander, on the merged branch: the three rules 1.9 times; the fifteen rules of the fixture 3.3 times, 1.06 ms, where it was 15 times and 7.4 ms. At 100 and 1000 forms, 1.0 to 1.2 for both.
- What bounds one form now, by its account: about 275 thousand instructions of setting up the evaluation of the lowered rules, which it did not take apart, and 45 thousand of hashing a concept's descriptor again for each query.
- Run by it on its tree: `dialog-query` 1,567 passed, `dialog-repository --lib` 1,862, its own 7, the notation's targets. Not run by anyone on these changes: the perf and soak gates. Not rerun on the merged branch: the repository's tests.
- Its calls, to confirm: the store kept inside `QueryLayer` with no new public type, and `overlay` handing out that shared store, guarded by a check of its revision.

Found that day: rules about syntax on a partial replica (branch `spike/syntax-rules-partial-replica`, `4bd937f`, the document `design/macros/partial-replication.md` there, by a session in its own environment, with file and line for what it says of the code; three tests of what a cold replica fetches for ordinary rules. The agent that wrote this read the document and checked one citation, the test of a reserved name in `dialog-corpus/src/tree.rs`).
- Does the inverted design assume a whole replica? As built, no, since it reads no replica: the driver takes its rules from the text. As it would be finished without care, yes: `Rules::of` builds its table of words, its survey of gathering rules and its queries from all the rules it is given, so given "the stored rules" it needs every one.
- Found by the relation they conclude, as ordinary rules are, every macro would be fetched to compile one form, since all conclude the same six relations. Measured on ordinary rules: 1,024 rules deriving one relation, every body fetched by one read of it.
- A finding about the engine as it is, apart from macros: a replica reads the whole index of what rules derive on its first derived read, and a cold lookup of a rule hints the whole of three ranges to be fetched ahead. So "rules not used are not replicated" is not true of ordinary rules today. Rules about syntax kept under `dialog.rule/…` would inherit it.
- Inversion is what makes a partial replica workable: the word is a key a compile knows before it reads anything.
- How replication works, as it found it: a replica holds the blocks of a tree its reads reached; a read is one range of keys in one of three orders; a block that cannot be had is an error and not an empty range; two replicas at one root that read one range get the same facts.
- Its proposal for the index, none of it built: on `rule:<hash of the stored body>`, in a family of its own, `dialog.syntax.rule/source` (the rule as written, with a format and a language number), `dialog.syntax.rule/takes` (`word:<operator>`, one for each word), `/concludes` and `/reads`; written in the commit that installs the rule; a compile reads by word, then by the relations those rules read, to a fixpoint.
- Of the reserved prefix, which bears on his mark of that morning: a commit refuses a local application's write of a `dialog.` name; what a peer wrote arrives already written. So the mark is safe from an application here and not from a peer.
- The decisions it leaves him, ten, in its table. The two that are his alone: a rule of the text's word that this release cannot read, set aside as a rule about data is or refusing the form (it recommends refusing, which lets any writer stop a word for older releases; "data never breaks a working system" and "replicas converge" cannot both hold there); and whether "the same state" means the same root, or the same root and the same release of the matcher.
- Not done: the spike he asked for. It reported that the test could not be written, four pieces being missing: a stored form of such a rule, the index by word, a set of rules built from a store, and a read of a peer's claims. It was sent back that day to build those four in their smallest form and then the test: a replica holding only the head compiles a form of one word, fetches that word's rules and no other's, gives what the rules from the text give, sees a conflict as a whole replica does, and fetches nothing the second time.

Measured that day: the repository's gates on the night's engine changes (branch `spike/syntax-rules-gates`, the report `design/macros/gates-2026-12-23.md` there, by a session in its own environment; `spike/syntax-rules-combined` at `76fdbcb` against `a7bad9f`, its base on `feat/notation-integration`; three rounds, base and head in turn, the same verdict each).
- The perf gate fails at that head as CI judges it, against the recorded baseline, on three rows, all counts of calls to the allocator: `read-point` 20,475 recorded, 20,477 at the base, 20,681 at the head; `subscribe-recursive` 859,949, 865,954 and 871,988 allocations, and the same of frees. Against the base's own sweep no row of 868 is past its allowance. Every count of blocks and bytes read and written is the same on both sides, in all 44 scenarios. Instructions outside the allocator moved by a third of one part in a hundred at most.
- The cause, found by measuring at ten commits between: folding a rule once for a query (`ae29dce`) gave every read an empty set of folded rows of its own, one allocation and one free a read, whether a rule folds or not. The rule dispatch adds a few a scenario and takes 588 from one; the changes to the corpus take some away.
- Put right that day by the agent that wrote this (`dc40ae92` on `spike/syntax-rules-combined`): the empty set is one shared value. `dialog-query`'s tests pass with it, 1,472, and it builds for the browser. Whether the three rows pass again is not known until the gate is run again, which the same session was asked to do at the new head, with the four changes to a query's fixed cost that landed since.
- The soak gate, the arm a pull request runs, passes, every one of 228 rows the same on both sides.
- What the gate does not see, by its account: it has no scenario for a rule that folds read a row at a time, for a composite drafted once, or for rule sets kept, so it neither confirms the night's gains nor would catch a loss confined to them.
- No baseline, gate file or threshold was touched by anyone.

Spiked that day: rules about syntax found by word on a replica that starts with the head alone (branch `spike/syntax-rules-partial-replica`, `fbd36745`; `rust/dialog-notation/tests/spike_partial_replica.rs`, 7 tests, and the document rewritten from them. The agent that wrote this ran the 7, all passing).
- It holds. A branch holds the libraries of `app/do`, `app/tag` and `app/greet` and 400 rules of 400 other words. A cold replica compiling an `app/do` form reads 5 texts of 408, that library and no other; an `app/tag` form, which expands to an `app/do`, reads 6, the second library found a round later. Each result equals what the driver gives with all 408.
- Two rules of `app/greet` that disagree are both read and the form is refused naming both, as with every rule held.
- A word no rule takes costs one read of the index and no text.
- What stands in for what is not built, named in the test: the rule is stored as its text under `spike.syntax.rule/source`; the mark and index are `spike.syntax.rule/takes`, one fact a word, with `/concludes` and `/names`, under names a test may write; claims are stored as text; the driver is given text and still asks in memory on no branch.
- What it found beyond the question:
  - The saving is by block and shows only at scale: with 408 rules stored, by word costs 5 to 6 requests and reading every text 4; with 4,005 stored, 8 against 27. A rule's entity is a hash, so a leaf fetched holds some 150 other rules' facts.
  - The driver given many rules is slow before it is large: reading 53 rules 0.19 s, 103 0.48 s, 203 1.4 s, 403 4.6 s, near the square. A session was started on it (`perf/syntax-rules-read-many`).
  - The index by word alone is not enough, and this corrects what the agent told him that morning, that lowering a rule reads no other rule. One rule is lowered alone, but whether an `unless` of a relation is refused depends on a survey of every rule given, of which relations a gathering rule concludes (`lower.rs`, the survey and the refusal). So a rule of another word that concludes a relation this word's rules read changes how they lower, and a compile must find rules about syntax by the relation of the author's they conclude as well as by word, or one form compiles differently by what other words its text holds.
- Of the reserved prefix, now from the code and the repository's own test: it is enforced where a local application's write is committed and nowhere on pull or merge; a peer's fact under a reserved name "arrives already written" and is held. So a peer can forge the mark. Its conclusion, which the agent takes: the mark is an index a reader checks against the rule's own text, never what makes a rule a rule. In the spike a mark with no text, and a rule marked under a word its text does not take, are set aside and listed, and the form compiles as without them.
- A rule and its mark are facts of one entity, so replication cannot part them; a writer can.
- The version cannot live only in the text, since one text is two trees under two versions: a fact on the rule's entity, read before the text is parsed.
- A rule with no pattern that concludes an author's relation: found on demand as an ordinary rule is, but the compile cannot lay a stored ordinary rule over its query today, since the driver asks in memory on no branch. Not built.
- Eleven decisions are left to him in the document's table.

Irakli, that day, on replication and on what is stored (his words):
- "Can you see how we use rules and concepts in tonk that predate this notation and exist in 0.5 which to my understanding replicate things on demand. Although we do want those definitions to fall in the same tree region so we'll often end up bringing more definitions once fetching some and avoid roundtrip for each."
- "We also could explore creating separate index partition for definitions so we don't have to store everything in several layouts, but we should only consider this if it would make a real difference."
- "I realize that peers could change rules and go behind dialog. prefix, but they can also retract and completely alter tree so I don't think there is real defense available besides not giving write access to untrusted peers. If you do see some I'd be curious, but this is probably broader subject not a syntax rule bound"
- Of the rule stored as written: "I assume canonicalization if not we should discuss this"

What the agent read for it (dialog at `875cc7f1`, the release 0.5.0 tonk pins; tonk's `rust/tonk-schema`; the fixture `rust/dialog-baseline/fixtures/tonk-team-schema.jsonl`):
- A rule in 0.5 is found by one key: `dialog.rule/derives is = on:<attribute>`, a range in the order by value; its body is read by its entity, which is the hash of the body, and a reader checks the body against it. A cold lookup hints the whole of `dialog.rule/conclusion`, `/derives` and `/source` to be fetched ahead, with the comment "The region is small". So 0.5 does what he describes: demand by key, neighbours brought along.
- The read of the whole `derives` index on a first derived read is not in 0.5. It is on `feat/notation-integration` (`gather_derivations`). The agent's line of that morning, that the engine already breaks his rule, was too strong: the hint is his design, and only that later read is at odds with it.
- A concept in tonk is found by name: `id:<name>`, then `db.meta/name` to `concept:<hash>`, then every fact of that entity, one range.
- Keys hold the entity, attribute and value as written, so `on:app.do/assert` sorts beside `on:app.do/retract` and `word:app/do` would sort beside `word:app/tag`: an index by word clusters by namespace. A body under `rule:<hash>` does not: it sorts by its hash among every rule.
- The size of a real space's definitions, tonk-team: 284 concepts, 135 rules (115 inductive, 20 deductive), 89 marks of a transient concept; a rule about 1.1 to 1.3 KB as the fixture writes it.
- An ordinary rule has a canonical spelling in the engine (`dialog-query/src/rule/canonical.rs`): variables renamed by structure, premises sorted, the identity a hash of that. The spike's proposal, the rule about syntax stored as its text as written, is not canonical in any sense.

Taken from it, to confirm with him:
- The rule about syntax is stored in a canonical form, not as written. Which of two is his to say: the form as the value the notation already keeps a form as (spacing, comments and the order of a map's keys gone; names of variables and order of premises kept), or the engine's sense (variables renamed, premises sorted), which needs a canonicalizer that reads a pattern and a template.
- At the size of tonk-team the whole region of rules is small, and finding by word saves no request (the spike: none at 408 rules, 8 against 27 at 4,005). What finding by word buys now is that the driver is given few rules.
- A separate partition for definitions is not considered: no measurement shows a difference.

Built that day: the four pieces the spike had stood in for (branch `spike/syntax-rules-partial-replica`, `685b998f`; `rust/dialog-notation/src/syntax_rules/store.rs`, new; the test rewritten on it, 7 tests, which the agent that wrote this ran, all passing, with the counts below).
- The design holds on a replica that starts with the head alone, with only this index. The driver, the engine and the store are unchanged but for four names added to the list of names the engine writes, in `dialog-corpus/src/tree.rs`.
- What is written, on `rule:<reference of the body>`, by one statement, so that a library and its index land in one commit: `dialog.syntax.rule/source` (bytes: a format, a language number and the rule's text), `/takes` (`word:<operator>`), `/concludes` and `/reads` (`on:<relation>`), all four derived from the text. An application's plain write of any of the four is refused. Code linked into the replica can still record them, which the test does to forge three cases.
- A word as an entity: `word:` and the word, with every byte outside letters, digits and `. - _ /` written `%xx`; `+` is `word:%2b`.
- A compile reads `takes is word:W` for each word applied anywhere in its forms, each rule by its entity, then by the relations concluded or read to a fixpoint, and gives that set to the driver as it is. A word new in a result is read then and the forms expanded again.
- Counts, cold: a form of `app/do` among the port's 15 rules, two other libraries and 400 other words reads 16 texts (8 rules with a pattern of the word, 3 with no pattern, 5 claims) in 8 requests and no other library's; two rules that disagree are both read and refused naming both; a word no rule takes is one read of the index; a second compile fetches nothing. The compile's own query fetches nothing and does not read the whole `derives` index, since the driver asks in memory on no branch.
- Bodies do not cluster, measured: among 4,020 rules, reading every body takes 34 requests, the compile of one word 15, and 22 more are needed after it. One word's 16 rules pulled a third of the blocks of rules, their entities being hashes.
- A rule that cannot be used (no body, a body its entity does not name, an unknown format or language, an index entry its text does not bear out) goes to one function, which refuses by default and can be told to set aside; both are tested. As built, the refusal is of the whole compile and not only of forms of that rule's word.
- Where it parts from what he decided, or stands in: rules with no pattern are kept in this family as text and not as ordinary rules, since the driver cannot reach an ordinary stored rule and reaching it through the engine would bring the whole `derives` read into each first compile; claims are kept as text; the body is the rule's text as written, which he has since said he assumes canonical; every word is a read, the notation's own `assert`, `retract` and `induce` included; nothing but blocks is kept between compiles.
- Not verified: the browser build of the new module, the gates, a compile with the remote away, retracting a library.

Built that day: bindings shared, and `...` with the form after it as one node (branch `feat/syntax-rest-one-node`, `ddb749a8`, on the one-matcher branch, by a session in its own environment. The agent that wrote this ran `--lib` 183, `syntax_rules_engine` 50, `core_form` 5, `inner_forms` 18, `match_bound` 30 and `rule_relations` 13 on it, all passing; the counts of instructions below are the session's).
- A match borrows what it binds from the form matched (`bb665bd6`). Instructions for 601 forms: the expander 758.2M to 659.8M on three rules and 773.4M to 674.4M on the port; the driver 779.6M to 728.9M and 1,122.8M to 1,022.2M. Both are faster. The aim he approved it for, closing the gap between the two, is not met: the ratio went from 1.03 to 1.10 on three rules and from 1.45 to 1.52 on the port, the expander gaining more of it. What the driver still pays is in its queries, by the session's account.
- A call of the session's that changes behaviour, to confirm: the budget no longer counts a copy that is not made, so a form near a bound may now be accepted where it was refused. With every count kept the gain is smaller (693.8M and 707.1M for the expander).
- After a backtick, `...` and the form after it are one node, `(... form)` (`85daafba`). Space between is allowed, `...?rest` reads the same, `...` before a closer takes a blank. A pattern with a set and a rest is now kept as a value, read back, and matches the same forms in both orders, which is what this was for. No test's expected text changed.
- Where it parts from what he was told: the node is read only after a backtick, not everywhere. Outside one, `...` is ordinary syntax in premises, claims, view markup and the engine's patterns of values, and a node there would change the identity of those forms and some twelve readers of them. Among a map's entries `...` stays a key.
- Identity: of the fixture's 394 forms the same 19 differ from the record as before, all in the two files written differently on this base; the record was not written again.
- It breaks a stored pattern or template with a rest: the tree differs, so the identity does, and an old value with a bare `...` among its parts is no longer read as a rest. No migration is written and nothing sets an old value aside. Whether any such value is stored anywhere yet is not known to the agent; no release holds a rule about syntax as a value.
- Not verified: the browser build, performance after the second part, other crates.

Irakli, that day, asked whether `...` as one node only after a backtick is acceptable or must hold everywhere: "Everywhere".
- So the reader gives `...` and the form after it one node wherever it reads them: premises, claims, view markup, the engine's patterns of values. The special case after a backtick goes.
- It moves the identity of every form that holds a `...` outside a backtick. Which fixture forms, and whether any released version stores such a form, the session that built the first reading was asked to report, with the record of identities written anew only as a commit of its own.
- Left to that session and marked to confirm: what a `...` with nothing after it reads as, whether `...` among a map's entries stays a key, and whether the node keeps the shape `(... form)`.

Irakli, that day, of what is stored (his words): "I don't think we should try and shape claims into attributes or rules into something else, what we should do is define a good canonical form that makes most sense for us and migrate everything to it. We should be storing data not strings that we then need to parse and we have whole chunk of in the 0.6 plan about source maps, canonicalization and reversing from form to (almost) original spelling so errors could report them and print them. It feels like you're sidestepping it all and I don't think I agree with that." And: "Overall I do not think we should make custom forms for the syntax rules which increases decoherence, on the contrary if we find a need for a thing in syntax rule we probably have a need for it in regular rules, but probably have worked around it for now."
- He is right, and it was decided before: R66 of `design/notation-requirements.md` (a definition is stored in its compiled form with a source map from which what the author wrote is derived; "we would not store source") and R67 (addressed by hash, a name a fact). The agent proposed a text as written, and the spike stored one, with claims as text, in a family of its own: both against R66, and the agent did not check the index before proposing.
- Withdrawn by it: the proposal of that day that a rule about syntax be stored as its text or as its form as written; decision rows 3 and 4 of the partial-replication document (a family of its own; stored as written); claims kept as text. What the spike showed of fetching by word stands; what it stores does not.
- What follows, the agent's reading, to confirm: a rule about syntax is stored as any rule is, in the one canonical form, its pattern and its template values inside that form. Matching before the engine is then a way of evaluating a stored rule and nothing stored. The index by word is the index of rules by the constant of a guard, which ordinary rules want too (the engine's rule dispatch keeps one in memory; 1,024 rules deriving one relation are all fetched today).

Built that day: reading many rules about syntax made linear (branch `perf/syntax-rules-read-many`, `3875f962`, on `spike/syntax-rules-combined`, by a session in its own environment; only `dialog-notation` is touched. The agent that wrote this ran `syntax_rules_engine`, 52 passing, and its measurement to 2,003 rules, the lines below being that run; every other target of the crate was started on it and is not yet in).
- Where the square was, by the session's profile: the driver checked the text once for each claim and each lowered rule, each check copying and settling an analyzer that held all before it (8,180 of 8,518 million instructions at 203 rules); and two passes inside the check of any document that grew with its square. Not the survey, the descriptors or the six queries.
- Each round also laid every lowered rule, so a compile grew with the number of rules; now a round lays the rules of the words its forms apply.
- Measured, one run, the debug profile. Reading: 53 rules 64 ms, 203 rules 238 ms, 403 rules 520 ms, 2,003 rules 2.7 s (before: 403 took 4.6 s and 2,008 did not end in ten minutes). The first compile after it: 7 to 9 ms to 403 rules, 17 ms at 2,003. A compile of a word not asked before: about 1.9 ms at every size.
- What it still costs beside the expander it would replace: a rule read about 1.2 ms against 0.12 ms, ten times; a first compile 7 ms against 0.3 ms. By the session's profile the 1.2 ms is the notation's ordinary check of a rule (each form compiled twice, analysis, walks of the prelude) and not the engine.
- Not verified: the gates, and the third change is in the check every document goes through; the browser build; that change alone, which has no test of its own.

Irakli, that day, asked whether the engine's evaluation of a stored rule is the meaning, with the match before the engine required to equal it: "They way I see it inversion should be implementation detail like JIT to boost evaluation, but everything should still work without it that is to say we need to fill engine gaps."
- So the engine's own evaluation of the authored rule is the meaning. Matching before the engine is a faster way to the same result and nothing else: nothing of it is stored, and a rule must give the same with it and without.
- Call 25 is settled by it in this sense: kept as the fast way, no longer what a pattern means.
- What the engine cannot do is a gap of the engine's, filled as a feature of rules in general (his words of the same day: "if we find a need for a thing in syntax rule we probably have a need for it in regular rules").
- Started on it, a session in its own environment (`feat/syntax-rules-engine-alone`, on `perf/syntax-rules-read-many`): a switch between the two ways; a test in the ordinary run that evaluates every rule set and form the crate has both ways and requires them equal, with the known differences in one table that fails when it is out of date; an inventory, `design/macros/engine-gaps.md`, of each gap with the ordinary rule that meets it; then the gaps filled in the engine, each with a test on a rule that is not about syntax.
- What follows from it that he has not been asked, to confirm: where the two ways differ today, the engine's answer stands unless he says otherwise. Two such are known: sets compared by value under a repeated variable (the match before the engine compares them as trees), and a pattern that fits several ways.

First account of the engine alone (#1407; branch `feat/syntax-rules-engine-alone`, `9f6d1e9`, nothing filled yet; the session's account, not yet rerun by the agent that wrote this, whose one build tree was running every target of the crate on another branch).
- The switch is `syntax_rules::Eval`, `Inverted` or `Engine`, and `SYNTAX_EVAL`. With the engine alone a form is three facts of its entity (its word, the value its tree is, the name of each named part), the pattern is the engine's own patterns over that value with `collection/member`, and the engine builds every template.
- The test of the two ways, `tests/syntax_differential.rs`, in the ordinary run: 190 cases, 438 parts, of which 121 differ, listed in 48 entries under 12 reasons. It fails on a difference not listed and on a listed one that no longer differs.
- Nearly every difference is a rule the engine alone refuses, and the two ways disagree about an answer in one case only: `(app/same ?x ?x)` on `(app/same #{1 2} #{2 1})` fits with the engine, which compares by value, and not with the match before it, which compares trees. By his decision the engine's answer is the meaning, so the match before it is the one to change.
- What the engine cannot say, by entries: a part written after a rest (17, among them four of the port's fifteen rules), several members named in one set (7), a set's rest read (3), a rest that is a pattern (3), a rest in a template (2), a key left out (3), a gathered set as ordered parts (1); three refusals not yet looked into; eight where both refuse in other words.
- Shared by both ways, so no difference, and listed as limits: `unless` of a relation a gathering rule concludes, a fold's result needing `:in :session`, the supplied formulas refused in a rule, the driver asking in memory on no branch.
- For him: two rules that conclude "a" and "b" of a relation holding one value elect "b" and say nothing, in both ways.
- The fixture files as they are written are rules of today's expander, with `:syntax/expansion*`, which the driver refuses in both ways; it is their port that is compared. The star on an expansion is still open between what he decided on 2026-12-22 and what the driver takes.

Run that evening by the agent that wrote this:
- Every target of `dialog-notation` on `perf/syntax-rules-read-many` at `3875f962`: 1,483 tests passed, 7 ignored, 1 failed, which is `syntax_identity` for the 19 forms that differ on this base. So the change to the check every document goes through breaks no test of the crate. The gates and the browser build are still not run on it.
- On `feat/syntax-rules-engine-alone` at `9f6d1e9f`: `syntax_differential` passes; `syntax_rules_engine` passes 52 as it is and 45 of 52 with `SYNTAX_EVAL=engine`, as its session said. The seven are the port, the keyword pairs after the effects, two bounds on matching, and the two that report costs and refusals.

The gates, second round (branch `spike/syntax-rules-gates-2`, `385e654`, a second section of `design/macros/gates-2026-12-23.md` there; `dc40ae92` against `a7bad9f`, three rounds; the session's account).
- The perf gate passes, in each round, as CI judges it. The three rows that failed: `read-point` allocations 20,481 against 20,477 at the base and 20,475 recorded (it was 20,681); `subscribe-recursive` allocations 865,964 against 865,954 and 859,949; frees 853,525 against 853,523 and 847,518. Nothing new fails; no count of blocks or bytes differs in 44 scenarios; no count of instructions is worse outside the spread, and seven are better by 0.14 to 0.37 parts in a hundred.
- A caution that is not this work's: the base itself sits 0.70 parts in a hundred over the recorded file on `subscribe-recursive`, so some 2,500 more allocator calls there fail the gate again, whoever adds them. The file is the maintainer's.
- The soak gate passes, 228 rows, none moved. `dialog-corpus`, `dialog-query` 1,472, `dialog-repository --lib` 1,862 and `query_fixed_cost` 7 pass; clippy passes.
- Read from the source by it: a third place still made an empty set of folded rows of its own, a ranked pick over installed rules. Removed by the agent that wrote this (`a1f3a44c` on `spike/syntax-rules-combined`).

A fault found that evening by the agent that wrote this, running `dialog-query`'s tests after that change: `it_answers_a_fold_asked_again_as_it_did` gives a wrong answer about one run in seven (14 of 100 from the built test). The rule counts each manager's reports; in a failing run one manager who has one comes back with none. The three entities are random each run, so it turns on how their names sort.
- It is older than that change: 3 of 40 at `0a7fffe5`, 1 of 40 at `dc40ae92`. The test came with `c3ca4a18`, the plan of a fold's body kept with its rule set's plans, of the work on a query's fixed cost. Its sibling of the same shape from `ae29dcef` did not fail in 100.
- Not known: whether the base has it or one of the night's commits brought it, and why. The gate session's run of the suite passed, as did the agent's own run at `dc40ae92`: once each, at this rate, proves nothing.
- So the engine changes of that night are not to be proposed for merge until it is found. A session was started on it (`fix/fold-asked-again`, #1421): the six orders pinned, the commit found by measuring, the cause, the fix, and the places the same mistake could lose a row.
- What it says of how this work was checked: a suite passing once was taken for the changes being right. A change to how the engine remembers or reuses an answer needs its tests run many times, with what is random pinned.

Built: `...` and the form after it one node wherever they are read (#1408; `feat/syntax-rest-one-node`, `adaee7f5`, its session's account; the agent that wrote this ran `--lib` 183 and nine targets on it, `syntax_rules_engine` 50, `core_form` 5, `inner_forms` 18, `match_bound` 30, `rule_relations` 13, `accepted` 5, `notation` 92, `phases` 36, `forms` 12, all passing).
- The reader: a token that starts with `...` takes the next form and is one node, `(... form)`, wherever it is read. The case for a backtick is gone. Two places remain where `...` is the word alone: a map's key and a call's head. One printer, one function that knows the node.
- Nine readers of `...` in the notation changed, each listed with file and line in the session's report in the commit; the places where `...` is a map's key did not. `dialog-query` did not change: its patterns write `...` as a key of a JSON object and never as notation.
- Four unit tests' expectations changed, each because it pinned the two-part reading; no integration test's did. `(todo ?t ...)` is now printed `(todo ?t ... _)`.
- Identity: of 394 fixture forms 33 differ from the record: the 19 that already differed on this base, and 14 moved by this change, in eight fixture files of views and lists. The record is not written anew: the session's attempt was refused by its own permission check, and the agent leaves it so, the record being a guard that a person reads; it is to be written when the work is on one branch (#1409), as a commit of its own.
- Stored data: release 0.5.0 holds no notation form (`dialog-notation` is not in it), so no released replica is touched. A replica written from the main branch between releases may hold forms under the old identity; nothing rewrites them or reports them. No migration is written.
- Calls taken by the session, to confirm: a `...` with nothing after it is `... _` everywhere, and is printed so; among a map's entries `...` stays a key; the node keeps the shape `(... form)`, so written by hand it is the same node; a spread whose row is itself a rest is refused as malformed.
- Not verified by anyone: the browser build; `dialog-repository`; performance.

The wrong answer found (#1421; `fix/fold-asked-again`, `0dc3fbdc`, its session's account; rerun by the agent that wrote this as said below).
- It is not of that night's work, and not of folds. The branch `feat/notation-integration` has it at `a7bad9f`. An attribute premise is an input of a merge join on the variable its scan would be sorted on. A premise of a relation that a rule derives is no scan: its rows come in the order of their sources, each rule's as its body gives them and a fold's by its groups' keys, which put a shorter entity before a longer one. The merge took them as sorted, passed the first of two rows out of order and never came back for the second: an optional read gave it as absent, a required one dropped the row.
- So on that branch a query that joins a scan with a relation some rule derives, or reads one optionally, can lose rows, by how the entities sort. The flaky test failed one run in seven because two of three random entities sometimes differ in length.
- The fix sorts what a derived relation's read gives, by the entity where it is free and by the value where the entity is a constant; a read that binds the entity by a variable, or has one row, sorts nothing.
- Run by the agent that wrote this: the five tests of `merge_order_tests.rs` put on `a7bad9f` alone: 4 of 5 fail. At `0dc3fbdc`: they pass, and the test that failed one run in seven passes 150 runs of 150.
- Not known: what the sort costs, and whether the gates pass with it; whether the main branch has it (it has the merge joins, not the read of a derived relation through `read_relation`; release 0.5.0 has neither); the other places the session is looking for the same mistake.
- It belongs to the work on `feat/notation-integration`, not to this one. It is reported on #1421 for that work to take; the agent that wrote this does not write to that branch.

The engine alone, at the end of its session (#1407; `feat/syntax-rules-engine-alone`, `eb190ebc`; `design/macros/engine-gaps.md` there is the full account).
- Not done: the engine alone does not take the port of the core form. Of the 438 parts compared, 92 differ (121 at the start), in 37 listed entries (48).
- Filled, each as a feature of rules in `dialog-query`, with tests there on rules that have nothing of syntax: the last items of a list, `[?first ... ?between ?last]`; a pattern that each item of a run matches, `[... (each PATTERN)]`, and the same built the other way; a formula `collection/apart`, a member of a collection and the collection without it. A fault of the engine fixed on the way: a select over several relations dropped the items of a list pattern written after a run.
- These are additions to the language of rules made by an agent in one night, two of them marked breaking for the stored spelling. None is his decision. Each is to be reviewed as a feature of rules in its own right before it is taken.
- Left: keyword pairs after the parts of a call (16 entries, and the port); more than two named members of one set (the lowering refuses them, since nothing in the engine bounds what a match costs); the members of a set as parts in order (the empty set kept as one blank member is in the way); a key a form may leave out; three single cases not looked into; eight where both refuse in different words.
- The reader's one node for `...` is merged into it; the result of the comparison did not change by it.
- What it costs, one run each, its account: about three times the inversion a form (476 against 162 microseconds at a thousand forms; today's expander about 150), the time being in the queries. Reading 23 rules: 108 ms against 35.
- Run by the agent that wrote this at `eb190ebc`: `syntax_differential` passes; `syntax_rules_engine` passes 52 as it is and 45 of 52 with the engine alone, the same seven as before; `cargo test -p dialog-query` passes, 1,484 in the library.

Keyword pairs: a decision that is his, since it is about what a form is.
- Today: the reader keeps `(app/call 1 :k 3)` as three parts. A pattern `... {?key ?value}` means the parts from there on, two at a time while the first of the two is a keyword; the matcher works that out each time (`pattern.rs`, `entries`). The engine has no way to say it.
- The session's recommendation: the reader keeps such pairs as the call's named parts, and the pattern is then a record pattern, which the engine has. It changes the identity of every call written with keyword pairs.
- What bears on it: R40, his, 2026-12-14: "idea is that :foo and other keywords on forms meant to be relations asserted on the form itself". By it a keyword pair on a form is a fact about the form and not a part in order. Its state there: not built, not audited.
- What the recommendation does not say: where pairs begin is the pattern's choice today (after the parts the pattern names). A reader has no pattern, so it needs a rule of its own, such as from the first keyword on. Then a keyword can no longer be a part in order after another keyword, `(app/list :a :b :c)`, and a pattern that names a keyword's place in order reads differently.
- A third way, proposed by the agent that wrote this and not in the design: the reader and the identity stay; where a form is kept as facts for rules to read, each keyword pair is kept as a fact about the form, as R40 says. It needs the same rule for where pairs begin.
- Interim, to confirm: the third way, tried on the engine-alone branch, to learn whether the port then runs on the engine alone. Nothing of the reader or of identity is changed without him.

Keyword pairs kept as facts about the form, tried (#1407; `feat/syntax-rules-engine-alone`, `5ce43ba6`; rerun by the agent that wrote this: `syntax_differential` and `syntax_keyed` pass, `syntax_rules_engine` 52 as it is and 49 of 52 with the engine alone).
- The port of the core form now runs on the engine alone, in both orders, and gives what the inversion gives. Of 447 parts compared 37 differ, in 23 listed entries (92 of 438 before). The three tests left with the engine alone: two bounds on what a match costs, which the engine does not have, and the list of what it cannot say.
- What is kept, with no change to the reader, a form's value, its identity, the engine or the inversion: where the engine-alone way keeps a form it reads the pairs out once and keeps two more facts, `syntax-form/keyed` (the form's word applied to the parts before the pairs, each pair a named part) and `syntax-form/after-keywords` (the parts after them). An ordinary rule can read them by key.
- The rule for which parts are pairs: from the first part that is a keyword, two at a time while the first of the two is a keyword and a part follows. A keyword said twice: no pairs.
- Measured, and what it says of the choice that is his. Of 13 patterns with `... {?key ?value}` against forms of their word, over all the driver's tests and the port, 9 read the same pairs, 4 take none, none differs. Of 1,467 calls in the fixtures, 542 have pairs under that rule, and 533 of those are facts, `(?e :name ?n)`: the rule makes a pair of every fact's attribute and value. So a reader that kept pairs as named parts by this rule would turn every fact into an entity with named parts. Harmless where only a form a rule reads is kept so; not a rule a reader can take as it is.
- Three cases written to differ, and they do: a pattern that names a keyword's place before the pairs, one that names parts after them where the form has only pairs, and a keyword said twice (the inversion refuses it by name; the engine alone says nothing fits). The first two differ under any rule that belongs to the form and not to the pattern. No rule in the repository is written that way.
- Cost, its account, one run each: on the port the engine alone is 2.3 to 4 times the inversion and about 5 times today's expander. The two more facts cost every form kept, pairs or not: 577 against 476 microseconds a form on the three-rule slice.
- Calls taken by the session, to confirm: the pairs as one record under one relation, and not one relation a keyword as R40 read word for word would have; a keyword said twice keeps no pairs; the two facts kept for every form and not only for words whose patterns read pairs.

The wrong answer, at the end of its session (#1421; `fix/fold-asked-again`, `27c6f72b`).
- What decides it for a fold is the entities' lengths and not their order: a fold's rows come by a key prefixed with its length, so a shorter entity comes before a longer one. Entities named `org:aaa`, `org:bb`, `org:c` fail in all six orders; names of one length in none. For a rule that folds nothing, four orders of six fail with names of any length, which is more often than the fault that was seen.
- The same mistake in two more places, each with a test that failed before: two required premises merged on the entity, one of them derived (where some hundreds of written facts make the planner choose the merge); two required premises of one constant entity merged on the value.
- Read by it with no fault found: the kept folded rows asked with the entity bound and free; the key the fold is remembered under. Not looked at: a relation named by a variable over a collection's entries; folds read in a layer.
- Cost, its account, a debug build, one query over 300 entities: a plain read, the same allocations; a fold read once a row, the same; the merged read with the entity free, one allocation more and 0.3 parts in a hundred more instructions.
- The fix put on the integration branch's commit alone by the agent that wrote this, so that work's owner can take it: `fix/merge-order-on-integration` (`80119b55`), three commits on `a7bad9f5`; the changelog conflict resolved by adding the one entry. Run there: the six pinned tests pass, `cargo test -p dialog-query` passes (1,454 in the library).
- The gates on it are being run by a session against `a7bad9f5` (`spike/merge-order-gates`), with the scenarios that take the changed path named, since a gate that does not take it proves nothing of the cost.
- A call taken by the session, to confirm: the rows are sorted where they are read; the other way is that the planner does not merge a premise of a derived relation, which sorts nothing and loses the merge.

The fix of the merge order fails the perf gate as it is (#1421; the gate session's first round of three, its account).
- At `80119b55` against `a7bad9f5`, the scenario `rule-ranked` fails on two rows: instructions outside the allocator 37,040,899 against 36,624,091 at the base and 36,604,662 recorded, 1.19 parts in a hundred over, where 1 is allowed; bytes allocated 11,698,142 against 11,426,286 and 11,425,806, 2.38 over. The base passes.
- It is the one scenario of the 44 that reaches the sort with work to do: a thousand rows, the entity free, not in the entity's order. The sort takes a buffer of its own.
- So the fix is not to be taken as it is; he does not accept a regression and the recorded file is not to be changed. What was said on the issue an hour before, that the branch was ready to take, is taken back there.
- The session that wrote the fix is asked to rework it: the rows ordered only where a merge reads them, with no buffer and nothing done where they come in order already, and to say whether anything in `rule-ranked` merges on those rows at all. If nothing does, the sort there was work nobody needed. If something does, the gate has been timing a wrong answer.

The fix of the merge order reworked (#1421; `fix/fold-asked-again`, `f7700ebd`, its session's account; carried to `fix/merge-order-on-integration`, `26e1dcbb`, by the agent that wrote this).
- Nothing in `rule-ranked` merges those rows: the scenario is one premise, a read of a concept whose field picks, and its rows go to the caller. So the sort there was work nobody needed, and the base's answer in that scenario is right.
- Now the planner tells the read: only a scan or an optional side that a merge reads asks for its rows in order, and `relation` orders an input's rows only then. Every other reader asks for none. Where order is owed: one pass to see whether the rows come in order already, then a sort in place with no buffer, by the key each row already holds.
- A seventh test pins that a read no merge takes is not ordered, by a counter.
- `rule-ranked` alone, a release build, its account, two runs each: instructions outside the allocator 36,619,469 and 36,634,980 against 36,601,261 and 36,606,765 at the base (the first fix: 37,027,771 and 37,039,513); bytes and calls as at the base.
- Run on `26e1dcbb` by the agent that wrote this: `cargo test -p dialog-query` passes (1,455 in the library); the seven pinned tests pass 100 runs of 100. The conflict in carrying it, in the test counters of `recall.rs`, was resolved by keeping the one new counter.
- Not known: the gate itself. The gate session is asked to run both at `26e1dcbb`.
- Left open by the session: a read on a cycle of rules merged on its value with a constant entity is not ordered; a relation named by a variable over a collection's entries and folds read in a layer were not looked at.
- A call taken, to confirm: a flag carried through four functions from the planner to the read; the other way is a sort step the planner puts before the merge, which holds every row again.

The gates on the first fix of the merge order, in full (`spike/merge-order-gates`, `390b3e9`, `design/macros/merge-order-gates.md` there; the session's account; kept as the record of why that fix was not taken).
- Perf: the base passes three rounds of three; `80119b55` fails three of three, against the recorded file and against the base, on the same two rows of `rule-ranked`. Soak passes, none of 228 rows moved.
- Which scenarios reach the changed lines, by an instrumented copy: `rule-ranked` alone sorts; three reach them with one row and sort nothing; forty perf scenarios and all three soak scenarios never do. No gate scenario merges a relation a rule derives. So the gates say nothing of what a fix costs where it is owed, and nothing would have told of the fault.
- Measured directly, a stored scan merged with a derived relation, a release build: with rows in order already, the first fix cost 0.14 parts in a hundred of instructions and 272 bytes a row of scratch; with rows out of order the base gives wrong rows (8 of 300 on the optional read, 308 of 600 on the required one), so there is no cost to compare, and the sort alone is 2.3 to 4.1 parts of the phase.
- For him: a scenario in the perf gate that merges a derived relation would guard both the answer and the cost. It needs a recorded baseline, which is his.
- The same session is asked for both gates at `26e1dcbb`, the rework. Not in yet.

Decision, Irakli (2026-12-24): the work is split into two stages. Asked "Do you want the workstream split into Stage A now and Stage B behind the source-maps milestone?", he answered: "Split into two stages". What he was asking when it was put to him: "how far are we from getting syntax rules workstream done ? Are there still open questions or is it just work to be done ? Is there way we could speed things up ?"
- And at once after: "It can be two stages but I don't care about syntax rules if users can't define them and sync them". So the stages are an order of work and not a cut of what is wanted: the work is not done, and is worth nothing to him, until a user's rule about syntax is stored and synced. Stage B is not put off to after anything; its design starts now, since it is what the whole waits on longest.
- Stage A: rules about syntax replace the expander, read from the source text and the prelude. Nothing of them is stored or synced. Its part is done when the expander's own tests pass on the driver, the expander is removed, the gates pass, and the two ways of evaluating are compared in the ordinary run of tests.
- Stage B: rules about syntax stored, synced and found by word on a partial replica. It waits on the canonical stored form of a definition with its source map, which is the milestone "0.6 · Source maps" and is not designed.
- What of stage B is not put off, proposed by the agent that wrote this and not yet his: anything that changes the identity of a form (`...` as one node, keyword pairs) is decided in stage A, since it is cheap now and dear after anything is stored.
- Proposed to him with it and not answered, so not in force: that a call which changes neither identity, nor the stored form, nor the language of rules stands unless he objects; that verified pieces are proposed for merge one at a time; that the engine alone is brought no closer to the inversion than a rule in the repository needs.

How the stored form is to be designed, Irakli (2026-12-24): "I also would like you to take a lead and design and then let me review it maybe get other agents review first to get a solid design".
- So the agent that wrote this owns the design of the canonical stored form of a definition (#1189) and brings it to him as one reviewed proposal, not as a list of questions.
- The order: a session reads what exists and lays out the problem and the ways (`design/stored-definitions`, `design/macros/stored-definitions.md`; started); the agent writes the design from it; other agents review it, each from one side and none told what to find (convergence and partial replication; the engine and canonical identity; source maps and printing back; and one that looks only for where it departs from his recorded decisions); it is revised; then it goes to him with what the reviewers found and what was done about each.
- It stays a proposal until he has reviewed it. Nothing is built from it before, beyond small experiments that measure.
- And after: "or get other agent do it, but use model and effort levels most adequate for this task". Taken so, to confirm: the design is written by a session of its own on the most capable model at the highest effort short of the costliest, from the laid-out problem, since writing it is where the thinking is and a fresh session holds the sources whole; the reviewers run at high effort; the session that lays out what exists runs as it is. The agent that wrote this briefs them, judges what the reviews find, and answers for what reaches him.

Where the work is kept, Irakli (2026-12-24): "Also make sure all the work and plans are captured in github an issues including 0.6 workstream so other agents can orient from it and agent driving rest of 0.6 effort is aware and in the loop".
- Done that day, by the repository's own rule that the release is tracked on GitHub and nowhere else (`.claude/rules/workstream.md`): the milestone "0.6 · Macros as data" now says the direction and the two stages; every task of the work has its owner, branch and next step as they are; no more than three hold `now` (#1189, #1421); what had no issue has one: keyword pairs (#1464, his), the three features added to rules (#1465, his), a bound on a match in the engine (#1466), no gate scenario merging a derived relation (#1467, his), the expander replaced (#1461), the cost of reading rules (#1462).
- #1421 is moved to "0.6 · Bugs found in review" with the `bug` label, since it is a fault of the integration branch and whether it blocks the release is his.
- For whoever drives the rest of 0.6: a comment on the tracking issue #1204 with the seven places where this work reaches the release; a comment on #1350, whose next step named pull requests that will not land as they are; a comment on #1056, since the stored form bears on source maps.
- Not done: the session that drives 0.6 could not be found among those this one can reach, so it was told only through the issues. The repository's rule asks for a draft pull request for each task taken; none is opened for the branches since 2026-12-23, since he has not asked for them.

Draft pull requests, Irakli (2026-12-24), asked whether to open them for the branches as the repository's rule for taking a task expects: "Open draft PRs".
- Opened, all drafts: #1469, the fix of the merge order, into `feat/notation-integration` (#1421); and the work on rules about syntax as a stack: #1470 the slice, into `feat/notation-integration` (#1353); #1471 one matcher, on #1470; #1472 the engine's fixed-cost changes and the query stage, on #1471 (#1409); #1473 reading many rules, on #1472 (#1462); #1474 `...` as one node, on #1471 (#1408); #1475 the engine alone, on #1473 with #1474 merged in (#1407). Each says what it is, what was run on it, what fails and what waits on him. Each task names its pull request.
- None is ready. #1469 and #1470 conflict with `feat/notation-integration`, which has moved 24 commits since `a7bad9f5` and rewrote the function the fix changes. A session is bringing the fix onto the current head (it first asks whether that head still has the fault), on the pull request's own branch.
- Not opened: one for the branch of the record, the handover and the specification (`claude/spec-001-inner-forms`). Its base is not the integration branch's and it carries files of other work; where the specification is to live is his to say.

The stored form: the problem and the options laid out (2026-12-24). `design/macros/stored-definitions.md` on `design/stored-definitions` (`470683e7`), with `rust/dialog-notation/tests/stored_definitions.rs` for what it measured. It decides nothing. Read in full by the session leading the design; not rerun.
- Stored today, measured: an ordinary rule is 4 facts, 546 bytes. A concept stores no concept, one rule, 808 bytes. The notation's claims store nothing, so a second replica does not know them.
- One authored rule about syntax is 1 to 4 stored rules under the engine-alone lowering: `app/overdue`, 113 bytes written, 1 rule of 1,333 bytes; `app/assert-each` without pairs, 2 rules, 3,750 bytes; with pairs, 4 rules, 8,610 bytes.
- Storing the lowered rules as they are fails #1189's own requirements, measured: set members written in the other order are two identities (#1480); the rule's name is inside its identity, and an unnamed rule's identity follows its spelling (#1481); what is stored differs by how keyword pairs are decided (#1464).
- Its options: A the lowered rules as today; B one stored rule for one authored rule in the engine's body; C the canonical core form as a composite value for rule, claim and concept; D the parts as facts. Its own proposal is B, and the weak point it names is that the engine's pattern language is a week old, so anything stored before it settles must migrate.
- Proposal of the session leading the design, not his and not decided: the design turns on the vocabulary the pattern and the template are stored in. Stored as the engine's patterns over the tree of a form's value, they move with every change to how a form is read. Stored as the quoted forms the author wrote, inside the one body every rule has, with lowering left to each release as planning, they do not. This is given to the design's author as a leaning to test, with its risks (the engine must then give "a form matches a pattern form" a meaning that is not the notation's matcher in disguise), and with the instruction to argue the strongest case against whatever it chooses.
- The design is being written by a session at the highest effort (`design/macros/stored-definitions-design.md`, same branch), then goes to reviewers, each with one lens and none told what to find, then to him. Nothing is built from it before he has reviewed it.

Keyword pairs, Irakli's thoughts (2026-12-24), asked whether a form's keyword pairs belong to the form or to the pattern that reads it. Not a decision; his words:
- "I did imagine that when you define some form unqualified keywords could be metadata on that form kind of like how ^{:name :x} works in clojure."
- "I'm not convinced it should be read level thing handled before syntax rules get to chime in or if it should be something that syntax rules themselves do."
- "It also seems to conflict I think with `(?entity :foo/bar ?value :in :session)` as in does `in` here represents metadata on the election form there or is it a parameter."
- "Only way I was it differed from other :foo/bar style keys is that it was no name-spaced but I'm not sure that is enough or a good enough rule."
- "Perhaps better question is how can we attach metadata or relations to the forms that would not raise those questions. Specifically in `(app/do #{(assert ?f)} :name :x (p))` seems very ambiguous, is `:name :x` a pair or is it a `:name` and `:x` as operands of the `app/do` operator ?"
- What the session answering him had recommended before these: the form owns its pairs. Withdrawn by it on reading them, for what the code shows: the core form is a call of one struct, `(deduce {:when #{…} :assert #{…} :name :do/both})` (`tests/fixtures/core-form-keys.clj`), where a key and its value are an entry and nothing is ambiguous; the pairs of a call written in order are read by the rule that defines its word (4 of the port's 15 rules), which is his second thought. The reader also has a part with a parameter name, `(todo ?t state: :open)` (`syntax.rs`, `Part::Named`), kept as a named part; no decision of his about it was found in the index.
- Put to him, open: the place where something is attached to a form without ambiguity is the struct of the core form; pairs in a call written in order belong to the rule of its word, so the reader changes nothing and no identity moves.

The merge-order fault handed over, and the gates on the reworked fix (2026-12-24).
- The session that drives 0.6 fixes the fault in #1432 with five more kinds of read a merge took as sorted, on the current integration head, by sorting in the merge only the inputs out of order; it took this work's tests and asked that work on #1421 stop (#1204). Stopped: the port of `fix/merge-order-on-integration` onto the current head; the branch stays at `26e1dcbb`. #1469 is closed once `fix/merge-only-what-is-sorted` and its draft are on GitHub.
- Reported by the session that ran them, not rerun (`design/macros/merge-order-gates.md`, second section, `spike/merge-order-gates` at `9ab6108`): at `26e1dcbb` the perf gate passes (three sweeps, against the files and against four sweeps of `a7bad9f5`) and the soak gate passes once. `rule-ranked` equals the base on every allocator count. Six scenarios that never reach the ordering are 0.04 to 0.11 parts in a hundred up on instructions, outside the spread of the base's runs; the cause was not traced. No gate or soak scenario reaches the ordering with a merge (#1467). Measured directly: rows already in order cost 50 to 60 instructions a row more than the base; out of order the base is wrong, and the rework is cheaper than the first fix. Nothing is done with these numbers but to give them to #1432's owner if asked.

The stored form: a first design is written and under review (2026-12-24). `design/macros/stored-definitions-design.md` on `design/stored-definitions` (`8d96808f`). Not his, not decided, and nothing is built from it. As its author reports it, not yet read in full by the session leading the design:
- One stored rule for one authored rule about syntax, in the body every rule has, with one new kind of pattern that holds the form the author wrote after the backtick, in the body's own encoding and with the rule's own variables. Lowering to the engine's patterns, and matching before the engine, are planning; nothing of either is stored. A body with such a pattern is a next format; bodies of today's format do not change.
- Identity from the canonical body by the engine's own labelling, reading into the pattern. Measured by its tests: other names, premises, set members and struct entries in another order, named or not, are one body; bodies of 301, 385 and 485 bytes for the three rules against 876, 2,836 and 6,420 for the lowered rules.
- Names as facts; a source map as one fact a spelling; found by the word a pattern takes; a rule a replica cannot read set aside, and for a format it does not know the forms of that one word refused.
- It names its own weak points: the requirement that what is stored is the form cheapest to evaluate (lowering at load costs about three times a decode of stored lowered rules); a first step that stores a rule the engine itself does not yet evaluate; the engine coming to know the kinds of node a form has; a peer able to stop one word with a body of an unknown format.
- Four sessions review it, one lens each and none told what to find: replicas and hostile data; the engine and identity; source maps, names and migration; fidelity to his recorded decisions. Their findings go to the author, the revised design with the findings to him.

Relations on a form, Irakli (2026-12-24), answering "the struct of the core form, and pairs left to the rule of the word". Not yet a decision on the spelling; a requirement is stated. His words:
- "I would not like syntax rule to be aware of all relations user may want to assign to the expanded form. Name on rules kind of meant to be like that and a simple way to then find rule / concept etc... with that additional name relation to retract it or what not."
- "Adopt what clojure does with ^{ .... }. I don't like spelling but I'm willing to let that go, although if there are other ways to accomplish similar I'd love to hear about them, even better if there's a prior art to borrow from. Specifically I don't like wrapping it all in the ^{ }. Relatedly I kind of wish I could also express back-links not just relations on the entity itself."
- "In the past I was making a case that `(operator operand name: value label: v2)` would be a sugar for `(operator {:of operand :name value :label v2})` lot has changed since but something like that may have merit, except we want forms like effects we have or rules with a head and body premises where premises have no labels and that does not fit"
- "Maybe there is some way to express that form has metadata (kvs) that could be captured"
- "I also imagine parser combinators and such probably have things to borrow from here e.g. https://package.elm-lang.org/packages/elm/parser"
- What this rules out: pairs left to the rule of the word, which the session had put to him. A rule would have to take every pair and write it into what it concludes.
- Measured the same day by the session, on the reader as it is (`spike/syntax-rules-combined`, a scratch test not kept): his second spelling is built. `(deduce (?t :todo/loud ?x) name: :todo/shout (?t :todo/text ?x) (?t :todo/state :open))` reads as three parts in order and one named part, `name`; `(app/do #{(assert ?f)} (p) name: :x doc/author: "me")` as two in order and two named; `(app/do {:effect … :when … :name :x})` and `(app/do effect: … when: … name: :x)` are one tree, no part in order and three named; `(app/do #{(assert ?f)} :name :x (p))` is four parts in order, none named. So parts with no label beside named ones do fit.
- Proposed by the session, not his: a named part a word's rules do not take is a relation on what the form defines, a fact about the definition's entity and outside its identity (R67), carried by the compiler and not by the rule; a definition's form may stand where an entity stands in a fact, which gives the other direction. Open: which named parts are a word's own; what a form that ends at two definitions gives each; whether `:name` on the core forms is written `name:`.

Relations on a form, Irakli (2026-12-24), on the proposal that a named part `name:` carry them. His words:
- "I'd like to ditch labels, they made sense in old design and now they are confusing because `name:` could also be an entity. I'm thinking perhaps we should just adopt edn's tagged literals perhaps and instead use `(effect (?foo :hello/word ?bar) #name :hello/world ...)` As the way to associate attribute with a form. Where un-namespaced one could produce `(?form dialog.meta/name :hello/world)` but you could also use named ones via `#my/name :hello`"
- Decided by it: labels (`name:`) are not the spelling. The session's proposal of them is withdrawn.
- His direction, said as "I'm thinking perhaps", so recorded as his proposal until he confirms: a tag and the part after it, written among a form's parts, is a relation on the form; a tag with no namespace is dialog's, under `dialog.meta/`; a tag with a namespace is the relation it names.
- What the reader does today (`rust/dialog-notation/src/form.rs:389-400`, `:832-840`, read by the session): `#{` opens a set and any other `#` is refused, "edn's other dispatches, a discard `#_` or a tagged element, are not read". So the spelling is free and no text that reads today changes.
- What follows from it, the session's reading and not his words: `:name :x` in a call is then two parts in order and nothing else, so the question of #1464 (whose are keyword pairs) has no pairs left to ask about; the four rules of the port that read `... {?key ?value}` do so only to carry such pairs into `app/do` (`tests/fixtures/core-form.clj:62-73`, `core-form-keys.clj:51-67`) and would not need to; the interim facts `syntax-form/keyed` and `syntax-form/after-keywords` go.
- Open, his: whether `:in` on a fact stays a part of the fact (it changes what the fact means, and a fact has no entity of its own for a relation to be about); what a form that ends at two definitions gives each; whether a tag is in the identity of the form; the other direction, a relation that points at the form.

The stored form: the four reviews of the first design (2026-12-24). As each reviewer reports it; their files and tests are on their own branches; none rerun by the session leading the design.
- Engine and identity (`review/stored-definitions-identity`, `22cdb5bd`): "does not hold as written". `#{}` and `#{?m}` with `?m` written once are one body, so two rules that mean different things share one; what names a variable is the code of a test file and not the document; nested alike sets cost the whole count of their symmetries (three sets of four refused after 65,536 leaves), paid at every load; the first step needs more of the engine than it lists. Sound: other names and other orders give one body in every shape tried; today's bodies are untouched.
- Fidelity to his decisions (`review/stored-definitions-decisions`, `8903ca06`): "does not yet hold". Names inside a template are stored unresolved, against "nothing stored follows a name" (measured: one rule, one use, two claims in force, two compiled rules); a claim stored as an attribute's declaration is not the claim; displacement by name (R67) is put off, so an edited rule leaves old and new in force; `:syntax/expansion` is stored with cardinality one where he decided "Starred"; his own undecided worry about storing the authored rule is not shown to him.
- Source maps, names, migration (`review/stored-definitions-source-maps`, `09e5eccc`): "in part". The body, its identity and "only printing reads the map" hold. A map does not say which body of an entity it was written for; a migration that moves an identity strands names and maps; one form gives several definitions and the map assumes one; the bytes cited for the map measure another map (477 and 1,343 against 234 and 268).
- Replicas and hostile data (`review/stored-definitions-replication`, `9406bf77`): "does not hold as written". The bytes converge; what releases do with them does not: which rules are set aside differs by release in four ways the design does not list; a body of an unknown format written beside a real one makes the real rule inert or is reported nowhere, by how the bytes sort; the cold fetch measured is not what the engine does under `dialog.rule/`.
- Where three of the four meet: what a stored rule about syntax means is not fixed by what is stored. The author is told to settle that first and not finding by finding, and that changing the choice of option is a good outcome.

`:in` and the spelling of a relation on a form, Irakli (2026-12-24). His words:
- On `:in`: "Do we need to do something about :in what is the ambiguity there exactly ? It's just a keyword / named parameter." Decided by it: `:in` on a fact stays as it is (R45, R46). Nothing is ambiguous there, since a fact fixes which of its parts are keys.
- On the tag: "You are right that edn means something else with tagged literals and that does worry me a bit. I think there are two ways out however 1. We can say `#name :hello/world` produces tagged value and then syntax rule can just pass those on to the core that simply associates tag names as attributes. I know I'm hand wavy there and not sure if it fits exactly but maybe you can tell me. I don't exactly like syntax rule having a say whether to pass those or not though, but maybe there is some framing that could work 2. We could use different first character instead maybe .name :hello/world or @name :hello/world. I also considered ::name :hello/world but I fear that may be confusing."
- Read on the reader as it is (a scratch test, not kept): `@name`, `^name` and `.name` each read today as a word, so giving one a meaning changes how such a text reads (no fixture writes one); `::name` reads as the keyword whose name is `:name`; `#name` is refused, the only one of the five that is free.
- The session's answer to his first way: a tagged value that stands in place among a form's parts is a part a pattern takes, so a rule that takes the parts apart drops it and one that carries them whole keeps it; the rule has a say by accident. It works only if the core, and not the rule, takes such an element out of the parts and keeps it as a fact about the form; then a tagged value can never be given as a part, which is the one place edn's meaning mattered.

The spelling of a relation on a form, still open, Irakli (2026-12-24). His words:
- "Why do lisp readers would think defer on @ ? Would you say ^name is better then ? There is also alternative like `(effect (?foo :hello/word ?bar) : name :hello/world : description \"It was some interesting frame\" ...)` And obviously we could also just use ^{...} form but I'm not sure if that would make sense or be confusing because it's not exactly the same"
- Candidates now on the table, none chosen: `#name v`, `@name v`, `^name v`, `: name v`, each written among the form's parts; `^{…}` as Clojure writes it.
- A trial is running, by the method he named for an earlier choice ("trial with lowest tier models to assess if they get it right or make mistakes"): the same ten tasks, five to write and five to read, given to the smallest model twice for each of five spellings (`^key v`, `@key v`, `: key v`, `#key v` inside the form; `^{:key v}` before it). The texts are the session's scratch files, not kept in the repository.

The trial of the spellings, run (2026-12-24). The smallest model, as sub-agents of the session; the texts were scratch files and are not kept. The sub-agents carry this project's context, so they are not readers who know nothing of it.
- With the rule stated in one sentence and one example: ten runs, two for each of `^key v`, `@key v`, `: key v`, `#key v` inside the form and `^{:key v}` before it; five definitions to write and five to read in each. Every answer of every run was right, 100 of 100, among them the form that holds both `:name :urgent` as two parts and an annotation `name`. So once told the rule, the model writes and reads each spelling alike; the trial does not tell them apart.
- With no rule stated, one form shown, one run a spelling, asked what `effect` is applied to and what the marked pair means: each of the five was read as something said about the `effect` as a whole. Four listed the pair among what `effect` is applied to; only `^{…}` before the form was read as not among them. `#name` was read as "an EDN-style tagged literal: reader tag `name` wrapping the keyword" and then as the name of the effect. `^name` was read rightly with the remark that in Clojure it "would be type-hint metadata, so that reading does not fit here". `@name` was read as "a named annotation", with no mention of deref, at low confidence.
- What it changes: the session's reason against `@` (a Clojure reader takes it for deref) is not borne out and is withdrawn. Nothing measured separates the spellings written inside the form. Not tested: a slip of the hand or a formatter, which is where `: name v` and `:name v` differ by one space.

The spelling of a relation on a form, Irakli (2026-12-24), on `^name v`. His words:
- "I did not realize it misaligned with what clojure did so I don't like it and probably @name :hello/world only other alternative I'd actually consider is something like like `(effect (:greet/member! ?name) : {:name :hello/world :description \"It was some interesting frame\"} ([\"hello \" ?name] text/join ?message) (assert (:lobby :greet/message ?message)))` Where anything in the map gets associated with entity it's in. We could also use :{...} instead or maybe `. {...}` various other labels also but point is denoting relations"
- Decided by it: not `^name v`. Left: `@name v`, which he says is probable, or a mark and a map of the relations.
- Read on the reader as it is (a scratch test, not kept): `(a : {:k 1} b)` and `(a :{:k 1} b)` read alike today, as a part of `a` named by the empty name, beside `b` in order; this is the machinery of labels he has dropped. `(a : name :x b)` reads as the part named by the empty name holding the word `name`, then `:x` and `b` in order. `(a . {:k 1} b)` and `(a @{:k 1} b)` read as a word, `.` or `@`, then the map and `b`, three parts in order.

The spelling of a relation on a form, decided, Irakli (2026-12-24). His words: "Use at sign".
- Decided: a relation on a form is written among the form's parts as `@key value`: `(effect (:greet/member! ?name) @name :hello/world …)`.
- The question put to him: "Which one for a relation on a form: the at sign and a key, or a mark and a map?" The session's reason, which he did not comment on: each `@key value` is one fact, so a relation with several values is the line said again, where a map says a key twice. Read on the reader as it is: `{:tag :x :tag :y}` is accepted and keeps both pairs.
- Carried from his proposal of the same thing under `#` ("un-namespaced one could produce `(?form dialog.meta/name :hello/world)` but you could also use named ones via `#my/name :hello`"), to confirm that it carries: `@name v` gives `dialog.meta/name`, `@my/name v` gives `my/name`.
- Follows from it and from his earlier words tonight (labels dropped; "I would not like syntax rule to be aware of all relations user may want to assign to the expanded form"; `:in` is "just a keyword / named parameter"), the session's reading, to confirm: `:name :x` among a call's parts is two parts in order and no pair; the three ways of #1464 fall away, with the pattern `... {?key ?value}` used to forward pairs and the interim facts `syntax-form/keyed` and `syntax-form/after-keywords`.
- Not decided by it: whether `:name` in the core form's struct and in today's `(deduce HEAD :name :todo/add …)` is written `@name` from now on; who takes the `@key value` out of a form's parts and when (the reader, or the core before a rule reads the form), and whether a rule can read it as a fact about the form; which entity it is a fact about when a form ends at more than one definition; a back-link; whether `@key` with nothing after it, or said twice for a relation that holds one value, is refused.
- Nothing is built. The reader today reads `@name` as a plain word.

Several values of a relation on a form, raised by Irakli (2026-12-24), open. His words:
- "Also for multiple definitions it needs to be :doc/tag* or it violates cardinality rule we established and I think we would spell it out as @doc/tag* [:greeting :lobby] because of the cardinality but perhaps that is ambiguous. I would actually like to settle this also"
- He corrects the session's example, which wrote `@doc/tag :greeting @doc/tag :lobby` with no star: a relation that holds several values is starred (R53, R56).
- What the documents and fixtures say, read by the session: his words of 2026-12-06, in the decisions index, "It is spelled as one value so it should be stored as such"; a starred relation is asserted today one value to a fact, the fact said again for another value (`(assert (id:notebook/scratch :notebook/at* {"N5" …}))` and again with `{"N9" …}`, `tests/fixtures`), and a starred relation's value may itself be a collection.
- Put to him: `@doc/tag* :greeting` said again for each value, or `@doc/tag* [:greeting :lobby]` standing for two facts.

Several values of a relation on a form, his proposal (2026-12-24), open. His words:
- "actually maybe @doc/tag* (:greeting :lobby) is unambiguous ? because because parenthesis is not data by default"
- Read on the reader as it is (a scratch test, not kept): `(:greeting :lobby)` reads as a call whose first word is `:greeting` and whose one part is `:lobby`, the same node as an effect's head `(:greet/member! ?name)`; `("x" "y")` and `(?x ?y)` read as calls too. So what he says holds: a form in parentheses is not a value unless quoted, and no value a relation can hold is lost by it. What it costs: the parentheses after `@key*` would mean a group and not a call, a meaning by place, and the group has the shape of a head `(:relation value)`.
- The session's note: one value is written bare, `@doc/tag* :greeting`, so the group is a second way to say what the line said again says, whichever is chosen.

Several values of a relation on a form, his second proposal (2026-12-24), open. His words:
- "What about `(effect (:greet/member! ?name) @doc/tag* :greeting, :lobby …)` Where comma would imply same label and basically be sugar for `(effect (:greet/member! ?name) @doc/tag* :greeting @doc/tag* :lobby …)`"
- Read on the reader as it is (a scratch test, not kept): a comma is neither a blank nor a mark of its own, it is part of a word. `:greeting,` reads as the keyword named `greeting,`; in `{:k 1, :j 2}` the value of `k` reads as the word `1,`; `[1, 2]` holds the word `1,`; a comma between blanks reads as the word `,`. Nothing is refused. No fixture writes a comma outside a text or a comment, and neither the decisions index nor the reader says what a comma is. In EDN and Clojure a comma is a blank.
- Prior art the session names: Turtle, RDF's notation, writes several values of one relation of one subject so, `:tag :greeting, :lobby`.

Several values of a relation on a form, decided, Irakli (2026-12-24). His words: "Take the comma".
- Decided: `@doc/tag* :greeting, :lobby` is the short way to write `@doc/tag* :greeting` and `@doc/tag* :lobby`, as he proposed it ("comma would imply same label and basically be sugar for"). A relation that holds several values is starred, his correction of the same night.
- The question put to him: "Take the comma as the short way to give a starred relation on a form several values?" The session recommended it with a condition, which he did not comment on, so to confirm: a comma is a mark of its own and is refused anywhere but after `@key* value`, which also ends today's silent reading of `{:k 1, :j 2}` as holding the word `1,`.
- The session's proposals, to confirm: `@name :a, :b` with no star is refused, and so is `@name` said twice; the line said again and the comma give the same facts.
- Not chosen: a group in parentheses, `@doc/tag* (:greeting :lobby)`, his proposal before it; a list that stands for several facts.
- Nothing is built.

A comma elsewhere, Irakli (2026-12-24). His words: "We could also ignore , in the map and list so most clojure uses will not run into iths"
- Taken as his direction, in place of the session's condition that a comma be refused everywhere else: inside a map and a list a comma is a blank, as in EDN.
- The session's reading, to confirm: the innermost bracket decides. Inside `{…}` and `[…]`, and a set `#{…}` with them, a comma is a blank; inside `(…)` it is a mark that gives the `@key* value` before it another value, and is refused anywhere else there. So `@doc/tag* [:a, :b], [:c]` is two values, each a list.
- Filed: #1497.

A relation on a form that gives several definitions, decided, Irakli (2026-12-24). His words: "On each definition".
- Decided: when one form gives more than one definition, as `app/do` with both `:assert` and `:deduce` gives an `induce` and a `deduce`, a relation written on the form with `@key value` is a fact about each definition it gives: `(rule:<induce> dialog.meta/name :todo/finish)` and `(rule:<deduce> dialog.meta/name :todo/finish)`.
- The question put to him: "When a form gives two definitions, does the relation land on each of them or on the form?" Not chosen: a stored entity for the form with each definition pointing at it; refusing a name on such a form.
- Follows, the session's reading, to confirm: the core writes the facts after expansion, since the definitions do not exist before, and no rule about syntax takes part; a name may hold several definitions, so nothing may assume that one name is one rule.
- Not decided by it: whether a rule about syntax can read a form's `@key value` as a fact about the form; a form that gives no definition, or only claims.

The entity of an inductive and of a deductive rule, raised by Irakli (2026-12-24), not decided. His words: "BTW perhaps entity URI schemes between inductive rule and deductive rule should be different also"
- As built (`rust/dialog-query/src/rule/deductive.rs`, `inductive.rs`, `identity.rs`, read on `a1f3a44c`): both are `rule:` and the base58 of the reference of the canonical spelling. The kind is inside what is hashed ("The head is keyed `induce`, so an inductive rule never collides with the deductive rule of the same body"), so the two never collide, and the entity does not say which it is. The schemes there are: `the:`, `concept:`, `rule:`, `null:`.
- What it would give, the session's reading: with a relation on a form landing on each definition, the two holders of one name could be told apart without reading a body. What it costs: every stored inductive rule's entity changes, with what is keyed on it (`dialog.source/names`, `dialog.rule/*`), so a migration.
- The session's proposal, for the stored form (#1189) to take a position on, since that design already changes what is stored and proposes `claim:<hash>`: the scheme names the core form the definition is, `claim:`, `deduce:`, `induce:`, in one migration with the rest.

A name written with the at sign and a definition's identity, decided, Irakli (2026-12-24). His words: "Outside identity".
- The question put to him: "Is a name written with the at sign outside the definition's identity, replacing the core form's name field?", with the same effect written under two names as the example: one rule with two name facts, or two rules.
- Decided: a name written `@name` is a fact about the definition and no part of what identifies it, and it is the one way to name a definition; the core form's `:name` field goes. This is R67 as he said it on 2026-12-05 ("change a name to point to new hash", "names are like references in gc").
- It reverses what is built for an effect: its name is a field of its `induce` body and so inside its hash (`rust/dialog-query/src/rule/statement.rs`, `InductiveRule::labeled`; the decisions index, the row of the macros session accepted by the coordinator on 2026-12-20, not his words). The reason given there, that a peer cannot then rename a rule, against his words of 2026-12-23 that there is no defence against a peer with write access but not granting it.
- The session's reading, to confirm: every `@key value` is outside identity alike, `@description` with the name; an effect's trigger stays in its body, since it changes what the rule does; one body under two names is one rule, which goes when its last name does.
- Follows: every stored effect's entity changes, so a migration, to be one with the stored form's (#1189). Not measured: what revoking an effect by name costs when the name is read from the fact and not from the body.
- Nothing is built.

What a name is for, Irakli's clarification (2026-12-24). His words: "To clarify rules are identified by relation, and name metadata can just be used in case where there are multiple rules for the same relation and mostly there to find them in order to print or retract or replace"
- It corrects the session's wording in the entry before this one, "the one way to name a definition": a rule is found by the relation it concludes, and a name is a fact used to tell apart several rules of one relation, to print, retract or replace one. A rule need not have a name. With R67: "Alternatives are by head".
- Unchanged by it: the name is outside identity; it is written `@name value`; it is a fact about each definition the form gives.

What tells two rules apart, Irakli (2026-12-24). His words: "I'm bit lost here but here is what seems clear to me that identifying rule by name was wrong either way, we should have used canonical rule entity to identify them and if two rules have same entity then they are the same"
- Decided: a rule is told from another by its canonical entity, never by its name. Two rules with one entity are one rule, so the same rule written by two authors, or met twice, is no conflict.
- The question it answers in part was put badly, as a choice of mechanism ("How should a conflict between two rules about one form be detected once a rule no longer writes its name into what it concludes?"), and he said he was lost. What he did not decide: where the entity comes from when conclusions are compared. A rule cannot hold its own entity in its body, since the entity is the hash of the body, so what a rule concludes cannot carry it as it carries the name today (`{:rule "name" :is …}`, `syntax_rules/lower/whole.rs`).
- Interim taken so as not to block, to confirm: the evaluation supplies the entity, the rule does not write it. Either the driver asks each concluding rule by itself and labels what it gives with that rule's entity, or the engine says which rule a row came through. To be tried and measured before anything is built on it. A conflict names each rule as `<name>#<hash segment>` where it has a name (R67) and by its relation and hash segment where it has none. Set aside unless the trial fails: one conclusion holding all a rule gives, to a relation with no star.

Whether a rule about syntax may read a form's relations, decided, Irakli (2026-12-24). His words: "I would say allow reading them and if they read they become almost like decorators in other languages, however if exposing that is a lot of work I'm ok with leaving it out or deferring until core parts are done"
- The question put to him: "May a rule about syntax read a form's at-sign relations, or are they kept out of its sight for now?" The session recommended keeping them out of sight; he chose otherwise.
- Decided: a rule may read what is written on a form with `@key value`, as facts about the form, `(?f dialog.meta/name ?n)`; a rule that does so makes the relation act like a decorator. It may be left out or come after the core parts if it is much work.
- What follows, the session's reading: a relation is still no part of a definition's identity by itself, and still lands on each definition whether or not a rule read it; where a rule reads it, it can change what the form compiles to, through that rule.
- Interim on the order of work, to confirm: built with the reader's change that reads `@key value` if it then costs little (the form's facts gain one fact for each), else after the removal of the expander (#1461). Not estimated yet.
- Interim taken without asking, to confirm: a back-link, which he wished for earlier the same night ("I kind of wish I could also express back-links not just relations on the entity itself"), is deferred until the core parts are done. `@key value` leaves room for one; Datomic writes a relation read backwards as `:ns/_name`.

A list pattern that names its last items, decided, Irakli (2026-12-24). His words: "Take as spelled".
- The question put to him: "Take a list pattern that names its last items, as spelled, as a feature of rules?", with `[?first ... ?between ?last]` on `[1 2 3 4]` binding 1, `[2 3]` and 4.
- Decided: it is a feature of rules, spelled so. The first of the three of #1465.
- Said to him with it: taking the feature is not approving the code. The engine change (`8da48f02`, `629143d1` on `feat/syntax-rules-engine-alone`, stored key `after`) was written by an agent in one night and has had no independent review; that review comes before a merge.

The spelling of a pattern for each item of a run, a trial (2026-12-24), before it is put to him. The second of the three of #1465, built as `[... (each PATTERN)]`; the agent that built it left open whether `... PATTERN` alone could say it.
- The session expected `... PATTERN` to read well, as Scheme's `pattern ...` does, with `... ?rest` its plain case. Tried on the smallest model, told only that `[?first ... ?rest]` on `[1 2 3]` gives 1 and `[2 3]`, and asked what `[?head ... [?id ?qty]]` gives: two runs of two read the `...` as passing over the items between and the list pattern as the last item alone (`?id` = `c`, `?qty` = `3` on three items; `b` and `2` on two). One run with `[?head ... (each [?id ?qty])]` read it as the pattern applied to every item left, `?id` = a, b, c and `?qty` = 1, 2, 3, at low confidence.
- So the expectation is not borne out: without the word, the pattern is read as an item after the run, which is what `[?first ... ?between ?last]`, taken tonight, means. Three runs, the same model, sub-agents that carry this project's context.

The spelling of a pattern for each item of a run, his question and a second trial (2026-12-24). His words: "Could we fix misreading by via documentation ? Is there prior art for this kind of stuff ?"
- Tried: the same model given the rule in one sentence and one example, then six patterns to read, among them `[?first ... ?between ?last]`, the pattern for each item with an item after it, `[?head ... _ [?id ?qty]]`, an item that does not fit, and an empty run. Two runs with `... [?id ?qty]` and the sentence "The one form right after `...` describes every item of the run. A variable in it holds the list of what it took from each item, in order": 12 of 12 right. Two runs with `... (each [?id ?qty])` and its two sentences: 12 of 12 right. So the documentation does mend the misreading at this size, and the trial does not tell the two apart once the rule is stated.
- What the spelling without a word has for it, the session's reading: one rule covers `... ?rest` and `... [?id ?qty]` (a variable alone takes each whole item, so it holds the list of them), where `each` needs a second rule; and it is what "`...` and the form after it are one node everywhere" already reads as.
- Prior art, from the session's memory and not looked up: Scheme's `syntax-rules` and Racket's `syntax-parse` write `(id qty) ...`, and refuse a variable used at another depth than it was bound at; Meander for Clojure writes `[!id !qty] ...`, with `!` marking a variable that collects; Mathematica writes `{id_, qty_}...`; Rust's `macro_rules!` wraps the repeated part, `$( … ),*`. All but Rust say it with no word; all write the mark after the pattern, where this notation writes it before.

A pattern for each item of a run, decided, Irakli (2026-12-24). His words: "Without each".
- The question put to him: "Spell a pattern for each item of a run without the word each?"
- Decided: it is a feature of rules, and it is written `[?head ... [?id ?qty]]`: the one form right after `...` describes every item of the run, and a variable in it holds the list of what it took from each item, in order. `... ?rest` is its plain case. The second of the three of #1465.
- Follows: the notation's guide has to state the rule, since a reader with none takes the pattern for the last item. The branch is built with `(each PATTERN)`, so the notation's reading changes; the engine's side does not.
- Not decided: what is done about a variable that looks like one value and holds a list, used where one value is meant, or bound both inside and outside the run. As with the first: the code has had no independent review.

The third of #1465, `collection/apart`, not taken; his question (2026-12-24). His words: "I think I'm still not sure I understand why we need such formula and specifically why do we need it to produce every possible variant. Would making element order in set deterministic provide a better solution here e.g. order could be by the element hash and taking apart would be more like taking apart a list"
- Read in the code (`rust/dialog-corpus/src/model/composite.rs`): a set is already held in one order whatever order its members were given in (`Composite::set`, "in any order", through `canonical`), and `items` gives a set's members "in the order it keeps them". So the order he asks for exists; it is by content and the same on every replica.
- The session's answer: every variant is needed only where the pattern does not say which member it means. A member written as a plain variable, `#{?first ... ?rest}`, could take the set's members in the set's own order, as a list pattern takes a list, one match and no formula. A member written with a shape, `#{(assert ?f) ... ?rest}`, still has to be looked for among the members, since the order says nothing of where it sits.
- What it would change, the session's reading and not checked: the port's own set patterns name a plain variable only to say the set is not empty and to build it again, so one match serves them; the bound of two named members and the cost that grows with each named member fall away for plain variables; a pattern's alike members keep the order they are written in, as in a list, which bears on #1480 and on the identity review's finding that alike members nested are costly to order.
- What it costs: which member a plain variable takes is fixed by content and not by anything the author sees, and changes when a member's content does. A rule that treats two such variables differently gives one answer silently, where every way gives two and is refused as ambiguous. The specification's invariant that a set pattern matching in several ways gives each way changes; his words on converging do not, since content order is the same on every replica.
- Put to him: whether a set pattern's plain variables take the members in the set's own order.

The stored form of a definition, the design revised against four reviews (2026-12-24). Not his, not decided, and nothing is built from it.
- `design/macros/stored-definitions-design.md` on `design/stored-definitions` at `1bbf298f`, 2,440 lines, read in full by the session that leads it.
- Its centre changed. Withdrawn: a rule about syntax stored as written, in a new kind of pattern in the engine's body under a new format. Proposed now: a rule about syntax is stored as the ordinary rule or rules it compiles to on the engine alone, in the engine's body format 6 and under the engine's identity, read over the value of a form; what was written comes back from a source map; rules about syntax are filed under attributes of their own, found by word and then to a fixpoint. Its author's measures, not rerun: one authored rule is one to four stored rules today, 827 to 6,208 bytes of bodies for four rules; a stored rule is decoded in 0.7 to 9.6 ms where compiling from text took 6 to 44; a replica holding nothing finds a word's rule and reads its body in 2 requests.
- Of 37 findings of the four reviews its author accepts 35 and 2 in part, none refused.
- It puts twelve choices to him, in the order they block (part 12), the first three being: whether what is stored is the compiled rules or the rule as written; whether a name in a stored rule's template means what it means where the rule is used or what it meant when stored; whether a replica that cannot be sure of a word's rule refuses forms of that word or compiles without the rule. And thirteen places where it reads him further than he spoke.
- Its own strongest case against itself (part 13): a stored rule depends on how a form is a value, so that layout is a contract with every later release; one authored rule is several stored rules with nothing tying them; the authored rule is in the map and nowhere else, nearly as source.
- Not in it yet, his words after it was written: the three features of #1465 and his question on a set's order; a rule may read a form's relations. Sent to its author.
- A second, narrow read is asked of three of the four reviewers (identity, decisions, replication) at `1bbf298f`: whether each finding is in fact answered, and what the new centre breaks. Then it comes to him, a choice at a time.

A set pattern, his second thought (2026-12-24), open. His words: "For that case it maybe even better to have something like set partition by some condition so it can do it in a single pass"
- Read by the session as said of a member written with a shape, the case a set's own order does not serve.
- What the port does today, read in `tests/fixtures/core-form.clj` on `feat/syntax-rules-engine-alone`: three rules, `:effect/assert`, `:effect/retract` and `:effect/derive`, each take one member of a shape out of `:effect` and put it into a set of its kind, rewriting `app/do` to `app/do` once for each effect ("The effects are taken one a step into a set for each kind"). Which member is taken first is not said, so every way is tried and the ways agree only at their ends.
- The session's proposal from his two thoughts, not built and not tried: a set pattern is matched in one pass over the set's members in the set's own order, each member going to the first part of the pattern, as written, that takes it. A plain variable takes one member; a shape takes one member that fits; `... PATTERN` takes every member left that fits, each of its variables holding the list of what it took, which is the feature of lists he took tonight; several such runs in one set pattern part the set by shape. One match, no formula, no member tried as every other.
- What it would make of the port: the three rules and their steps become one pattern, `#{... (assert ?assert) ... (retract ?retract) ... (derive ?deduce)}`.
- What it costs, with the cost recorded for a set's own order: the order the pattern's parts are written in decides where a member that fits two of them goes, as the arms of a match do, so a set pattern written in two orders is two rules where its shapes overlap; and a general shape written before a special one takes the special one's member, with no other way tried.

A set pattern, his answer (2026-12-24). His words: "I meant something like `({ :source #{:a '(assert :b) :c} :by `(assert _)` } set/partition {:match ?member :rest ?rest})` That said supporting your pattern matching at the core is probably even better"
- So what he had in mind was a formula: a set and a pattern in, the members that fit and the members left out. And he leans to the pattern in the core instead, "probably", so it is a leaning and not a decision.
- Interim of the session, to confirm, nothing built: an author writes the set pattern, matched in one pass over the set's own order, each member to the first part that takes it (the entry before this one). `collection/apart` goes. What the pattern is evaluated by on the engine alone is one formula of the shape he wrote, a set and a shape in, the members that fit and the rest out, which an ordinary rule may use too; so his formula and the pattern are one piece of work and not two ways. To be tried by writing the port's three rules for effects as one pattern, before the specification states it.
- Open in his formula, the engine's to answer: whether `:by` holds a pattern known when the rule is compiled, as a pattern in a premise is, or a form as a value read as a pattern when the rule runs. The second is a second matcher inside a formula and is what the stored form's first design was withdrawn for. And whether `:match` holds every member that fits, which the name `partition` says, or one.

A set pattern, his correction of the interim (2026-12-24). His words: "Also point of partition by pattern or formula is that order or algorithm does not matter you just get multiple sets from the one source set"
- It corrects the interim above. One pass in the set's own order with each member to the first part that takes it made two orders matter: the order the pattern's parts are written in, and the order of the set where a part takes one member. His partition has neither: a part says which members it holds, and nothing says how they are found.
- The interim, revised, to confirm, nothing built: in a set pattern a run, `... PATTERN`, holds every member of the set that fits PATTERN, said of that run alone; `... ?rest` with a plain variable holds every member that fits no other part. No order of the set and no order of writing enters. So a pattern written in two orders is one meaning always, and its canonical spelling may order its parts freely; "one pass" is no longer part of what it means and is the engine's to choose.
- Open by it: a member that fits two runs. Each run said alone puts it in both, and the parts are then a partition only where the shapes are disjoint. The other ways are to refuse, which a query over data has no way to do for one row, and the first run written, which is the order he ruled out.
- Open by it: a part that takes one member, `#{?first ... ?rest}` and `#{(assert ?fact) ... ?effect}`. The port writes the first only to say that a set is not empty and the second only to step, which a run makes unneeded. Whether such a part stays, and with what meaning, is not settled; as built an asymmetric use of two plain members is refused as ambiguous.
- What a run's variable holds when written into a list, where order shows: the members in the order the set keeps them, by content. Read from what is built for lists; to confirm.

The stored form's design, read a second time by three of its reviewers (2026-12-24). Each: holds with named changes. Not his, not decided, nothing built.
- Files: `design/macros/stored-definitions/review2-decisions.md` on `review/stored-definitions-decisions` (`9388c228`), `review2-identity.md` with tests on `review/stored-definitions-identity` (`c77a45b3`), `review2-replication.md` on `review/stored-definitions-replication` (`6f031122`). The design was read at `1bbf298f` and `e362962f`.
- What the new centre costs that the design had not said, each reviewer's heaviest: the compile from text to stored rules becomes part of what a stored rule means and nothing fixes it, so a release that corrects the compile stores the same text under other entities and both are in force after a sync (identity); a definition is now two to four stored rules which other definitions share, so displacing by name retracts a rule another definition needs and a word is refused, with one replica and no peer (replication); a stored entity for the form as written carries the map, which he did not choose (decisions).
- All three say the choices lean toward what is proposed: the first (compiled or as written) names costs for one answer only, and a third answer is absent, the authored rule stored and the compiled rules derived on each replica and never synced.
- Faults in what exists, found on the way: a rule's conclusion writes a set in the order its template wrote it, where a form's value keeps a set by content, so a concluded value is not the value its form has; `syntax.form/*` and `syntax.rule/*` are not reserved, so a peer may conclude them.
- Sent to the design's author in two messages to fold into one revision. Then it comes to him.

A set pattern, a member that fits two runs, his answer (2026-12-24). Asked whether it is in both. His words: "In the spelling `#{... (assert ?a) ... (?op ?x)}` I would expect ?op to contain all other operators but `assert` because `assert` was already taken. I also expect that set would need to have all members having operator or not match at all, if you wanted to allow members without operators you'd have to write `#{... (assert ?a) ... (?op ?x) ...}` or `#{... (assert ?a) ... (?op ?x) ... ?other}`". And of `#{... (?op ?x) ... (assert ?a)}`: "I lean towards not include `'assert` because order leading to slightly different behavior can be footgun and it's easy enough to union two sets if you want ?x | ?a".
- So, against the session's recommendation of "in both": a member is in one run only, and the runs of a set pattern are always a partition. His expectation, and a leaning on the order.
- A set pattern is closed: a member that fits no part means the set does not match. To let others through an author writes `...` alone or `... ?other`.
- The order the runs are written in does not change what each holds (his leaning). So what decides between two runs that fit one member is not which is written first.
- The session's reading of what does decide, to confirm, nothing built: the more specific run takes the member. `(assert ?a)` is more specific than `(?op ?x)` since everything the first fits the second fits; a plain variable is the least specific of all, so `... ?other` holding "what fits no other part" is the same rule and no rule of its own. Prior art from memory, not looked up: how Julia picks a method and how CLOS does, the most specific that applies.
- Open by it: two runs that can fit one member where neither is more specific, `(assert ?a)` and `(?op :b)` with the member `(assert :b)`. And what "more specific" is where a pattern holds a run of its own; a check that refuses what it cannot show to be ordered or apart would be safe.
- Open still: a part that takes one member.

A set pattern, two runs where neither holds the other, decided (2026-12-24). Asked whether such a rule is refused where it is defined. His words: "I think we can say that left specificity has precedence so (assert ?a) is more specific than (?op :b)"
- So "more specific" is decided from the left: two patterns are compared part by part in the order written, and the first part where one is more specific than the other decides. `(assert ?a)` is more specific than `(?op :b)` since a word is more specific than a variable in the first place, whatever stands after. The member `(assert :b)` is in the run of `(assert ?a)`.
- "Left" is of the parts inside one member's pattern. It is not the order the runs are written in, which still changes nothing.
- Against the session's recommendation of refusing. It needs no refusal for lists and calls, and no proof that two patterns are apart. Prior art from memory, not looked up: CLOS orders the methods of a generic function by its arguments from the left in the same way.
- The session's readings, to confirm, nothing built: a part written out is more specific than a variable, and a variable written twice than one written once; two runs alike in every part, as `... (?a ?b)` and `... (?c ?d)`, are one run written twice and the rule is refused where it is defined; inside a map or a set, which have no left, two patterns that neither holds the other are refused where the rule is defined.

A set pattern, a member that fits two runs, reopened by him (2026-12-24). His words: "although I guess there could be cases like `(... {:a ?a} ... {:b ?b})` where both are equally specific and `{:a 1 :b 2}` would match both, so maybe your original take that everything that matches fits is the better default"
- So the two entries above (one run only; more specific from the left) are open again. A map has no left, and his case is two patterns of a map where neither holds the other.
- Read in the port, `tests/fixtures/core-form.clj`: a map pattern in a rule about syntax is closed unless it writes a rest (`... _`, `... ?keys`), so `{:a ?a}` and `{:b ?b}` as written fit no map both; his case is `{:a ?a ... _}` and `{:b ?b ... _}`.
- The two ways, as the session puts them to him. Runs part the set: a member is in one run, the more specific, from the left where there is a left, and a rule whose runs overlap with no order is refused where it is defined; its author writes the overlap as a run of its own, `... {:a ?a :b ?b ... _}`, which holds both and so is more specific than either. Or each run is said alone: a member is in every run that fits it, `... ?rest` alone means what fits no other part, and `?op` in `#{... (assert ?a) ... (?op ?x)}` holds `assert` too.
- The session's recommendation, changed from its first: runs part the set. His own reason of the entry before: from parts a union is easy, and from runs that overlap taking one out of the other is not, least of all where a run binds two variables that go together. The session had recommended "in both" having weighed only a refusal when a rule runs, not one where it is defined.
- Waits on it: a part that takes one member.

A set pattern, a member that fits two runs, settled (2026-12-24). Asked whether runs part the set or a member is in every run that fits. His words: "or we reject spelling where two patterns have equal specificity"
- So the runs of a set pattern part the set. A member is in one run, the more specific, decided from the left where there is a left (the entries above stand). Where two runs are equally specific the pattern is rejected, where the rule is defined.
- The session's reading, to confirm: rejected only where the two can fit one member. `(assert ?a)` and `(retract ?a)` are equally specific and fit no member both, and are accepted. And where the check cannot tell whether two runs can fit one member, it rejects.
- The way out for an author, the session's, to confirm: the overlap written as a run of its own, `... {:a ?a :b ?b ... _}` beside `... {:a ?a ... _}` and `... {:b ?b ... _}`, which is more specific than either.
- Not built. Open still: a part that takes one member.

A set pattern, a part written without the dots, decided (2026-12-24). His words: "Exactly one member"
- A part of a set pattern written without `...` holds the one member for which it is the most specific part. `#{?m}` is a set of one member; `#{(assert ?f) ... (?op ?x)}` fits only a set with exactly one `assert`.
- By the entry before, `#{?first ... ?rest}` is two plain variables of equal specificity and is rejected where the rule is defined. The port writes it to say that a set is not empty, in `:do/both`, `:do/both-retracting` and `:do/deduce`, and has to say it otherwise, as by a premise over the run's variable. Which premise is not settled. The rejection's message has to say what to write.
- With this the meaning of a set pattern is whole, none of it built: runs part the set; the more specific run takes a member, from the left; equal specificity is rejected; a set pattern is closed; a part without dots is exactly one member. `collection/apart` is not taken.

A set pattern, `#{?first ... ?rest}`, his question (2026-12-24), open. His words: "Why can't #{?first ... ?rest} do what it looks like ?"
- It can. That it is rejected was the session's deduction from "equal specificity is rejected", and the deduction was not forced: his words were of two patterns that claim the same members, and here the two parts ask for one of them and the rest of them.
- What stood in the way is one thing only: which member is `?first`. Three answers exist. Every one in turn, which is `collection/apart` and which he questioned. None, a rejection. Or the one the set keeps first, by content, which is his own proposal of earlier the same day ("order could be by the element hash and taking apart would be more like taking apart a list") and which the question of parting a set overtook before he answered it.
- The session's proposal, to confirm, not built: a part without dots and a run of equal specificity are the head and the rest of one group. The head is the member of the group the set keeps first; the run holds the others. So `#{?first ... ?rest}` fits a set that is not empty, and `#{(assert ?f) ... (assert ?more)}` a set with at least one `assert`; a part alone is still exactly one, and a run alone any number. Two runs of equal specificity, or two parts without dots of equal specificity, are still rejected.
- Its cost: which member is the head is fixed by content and not by anything the author wrote. A rule that treats the head otherwise than the rest gives a result that follows content, silently. The port's three uses rebuild the set and are not touched by it.

A set pattern, `#{?first ... ?rest}`, decided (2026-12-24). His words: "Head and rest"
- A part without dots and a run of equal specificity are the head and the rest of one group: the head is the member of the group that the set keeps first, by content, and the run holds the others. `#{?first ... ?rest}` fits a set that is not empty; `#{(assert ?f) ... (assert ?more)}` a set with at least one `assert`.
- A part alone is exactly one member; a run alone is any number; two runs of equal specificity, or two parts without dots of equal specificity, are rejected where the rule is defined.
- The port's three patterns that say a set is not empty stand as written.
- Not built. Known cost, accepted with it: which member is the head follows content, so a rule that treats the head otherwise than the rest gives a result that follows content, and nothing reports it.

A set pattern, `#{?first ... ?rest}`, not allowed after all (2026-12-24). After "Head and rest" he wrote: "We either make such destructure deterministinc across replicas or we don't allow such pattern. I'm fine with not allowing actually because most likely it's best not to do such a thing or if you do need it not use sets"
- So the entry before this one is reversed: a part without dots and a run of equal specificity are rejected where the rule is defined, as two runs are. Who needs a first uses a list.
- On his condition, for the record: the head would be the same on every replica of one release, since a set is kept by the bytes of its members' values (`dialog-notation/src/syntax.rs`, `dialog-corpus/src/model/composite.rs`). Across releases it holds only while those bytes do, which the reviews of the stored form name as a contract not yet pinned. He chose not to allow it, and the session agrees, against its own proposal of the turn before: with it gone no order of a set is part of what a set pattern means.
- What follows, the session's, to confirm: that a set is not empty is said by a premise over the run's variable, and the port's three patterns `#{?first ... ?assert}` change to it. The rejection's message says so.
- The meaning of a set pattern, whole, none of it built: runs part the set; the more specific run takes a member, from the left; equal specificity that can fit one member is rejected, between two runs, two parts, or a part and a run; a set pattern is closed, `...` alone or `... ?other` lets others through; a part without dots is exactly one member. `collection/apart` is not taken.

A set pattern, closed or open, his second thought (2026-12-24), then decided closed. His words: "On the closed sets I wonder if instead default should be open and if you want closed you could instead write `#{ ... (assert ?a) ... {} }`"
- Earlier the same day he expected it closed ("set would need to have all members having operator or not match at all"). A wondering, not a reversal; the specification still says closed.
- Read in `rust/dialog-query/src/pattern.rs:18-22`: "A map pattern with no rest is the map of exactly its entries" and "A list pattern with no run is the list of exactly its items". So a pattern of a list and of a map is closed unless a rest is written, and a set that is open unless marked would be the one that differs.
- His spelling of closed meets his decision "Without each": the form after `...` describes every member left, so `... {}` already says that every other member is an empty map.
- The session's recommendation: stay closed, `...` alone to open.
- Decided: "Stay closed". A set pattern is closed unless it writes `...` alone or `... ?other`, as a list pattern and a map pattern are.

The stored form, its first choice put to him by the session (2026-12-24): the rules it compiles to, or the rule as written with compiled rules derived on each replica. Not decided. His words: "On your question on the stored forms I think issue with storing as written is that expansion may be expanding to a form that itself can expand via another syntax rule. Implication being that now if that other rule got retracted expansion will no longer work next time around, although for syntax rules that may be fine or even correct behavior. Storing as written means variable names matter now and which they should not and metadata matters also which also should not. That said your expanded form also looks maybe little too verbose it could be far less so I think, maybe more like IR representation. I also find the whole `{:operator ?t :operand {:items [':todo/overdue 'true] ...} :type :application}` very confusing why does operand needs items as opposed to operand being a list and why do we need that spelling and why isn't `(?t :todo/overdue true)` just it ? Also in your compiled form ?t is who knows what it does not appear bound"
- What is his in it: what identifies a stored rule must not follow its variables' names nor its metadata. And of a word in a template whose rule is later retracted, that the expansion then no longer works "may be fine or even correct", which is a leaning on the second choice of the design (a word in a template means what the rules in force say where it is used) and is the same under either answer to the first.
- What he questions is not the choice but the value a form is. Read in `rust/dialog-notation/src/syntax.rs` (`Syntax::value`): every node is a map that says its `type`; an application holds `operator` and `operand`, and the operand is a `:parameters` node with `items`, a list, and `terms`, a map from a parameter's name to its node. `terms` is there for labels, `(todo ?t state: :open)`, which he dropped on 2026-12-24. So the split he finds confusing has lost its reason.
- `?t` in the compiled rule is bound by the premise over `syntax-form/value`, `{:operand {:items [?t] …}}`, the form's one part; the session had cut that line short when it showed it.
- The session's proposal, to confirm, a design not yet made: before anything is stored, the value a form is gets designed as what a stored rule reads, since storing compiled rules makes it a contract (the design's part 13, first item) and it is today whatever the reader happened to give. Its aim, his words: "why isn't `(?t :todo/overdue true)` just it". A constant as itself, a list, a map and a set as themselves, a word as a symbol, and a mark only for what a value has no kind for: an application, a variable, a blank. No store of a release holds a form's value, v0.5.0 being before the notation, so it is cheap now and a migration after.

The stored form's design, second revision (2026-12-24). Not his, not decided, nothing built.
- `design/macros/stored-definitions-design.md` on `design/stored-definitions` at `0c0bd0d7`, 3,707 lines. The session that leads it read part 12 in full and the rest by its headings only.
- It carries the three second reads and his answers of the day. New in it and reviewed by no one: an entity for a rule about syntax as one definition, `syntax:<hash of its rules' entities>`, which the name, the index facts and the map are on; a definition is in force while it has a name or was stored without one; a displacement moves a name and retracts no stored rule, so a displaced definition stays stored until something collects it, which is not designed. That review waits for his answers to its choices 1 and 8.
- Part 12 now holds fourteen choices, one of them answered ("Stay closed"), and eighteen readings. The first choice has three answers and lists the costs of the proposed one first.
- Head since: `34d523ac`. Its author measured the read for the definition's entity and found its own claim wrong at size: 16 definitions of one word among 4,000 rules, cold, are 28 to 29 requests under a plain hash, against 18 with no such entity. It now proposes that the entity begin with its word, `syntax:<word>/<hash>`, 20 requests, run once.
- Its author's own doubts: how facts merge when one side retracts what the other leaves is now cited from `dialog-corpus/src/merge.rs` and not run; and reading 18, that by "more like IR representation" he may have meant the stored rule as a whole and not the value a form is, which would be a fourth answer to the first choice that nothing designs. Asked of him.

The value a form is, and what identifies it, his direction (2026-12-24). Asked what he meant by "more like IR representation". His words: "I meant intermediate representation. I find it surprising that rules, concepts and other stored form from 0.5 are completely ignored here. They are by no means perfect and we should not bind ourselves to decisions in them, but they do have canonicalization and offer perspective on how to do it. I thought we also had some work in the 0.6 stream (perhaps in older notation attempts) that also did canonicalize and lifted constants and all that and I don't know what happened to that. Overall I find that wisp I pointed you at and clojurescript both had better way of representing syntax tree than your example. I was imagining something more like it where metadata is effectively relations on it and canonicalization so variable names and spelled order wont't affect cononical form and therefor it's identifier (entity)"
- His direction: a form's tree is plain data as a ClojureScript or wisp reader gives it; what is known about a node beside the data, where it was written and under what names, is relations on it and not part of it; and what identifies it is a canonical form that follows neither the names of variables nor the order things were spelled in.
- It was on record already and was not applied: his words on wisp are at the head of this file ("reading produced just lists … metadata I think in dialog we can do same as relations"), with "Source maps should be retained" after them. Neither the stored form's design nor the session that leads it carried them to the value a form is; the session offered a leaner value as its own proposal the turn before, which it was not.
- Where his surprise is not borne out, read in code: the proposed stored rule is the engine's canonical spelling, `rust/dialog-query/src/rule/canonical.rs`, which v0.5.0 has (798 lines at that tag) and 0.6 extends: variables renamed by a labelling of the rule's structure, premises sorted, repeats dropped. The session showed him the rule as printed under its author's names, which hid it. Where it is borne out: nothing canonical exists for a form, and the value a form is today, `Syntax::value`, a map for every node, was never set beside either.
- "Lifted constants": the decisions index has it, 2026-12-02, "query / rule where body has `(= ?display :tui)` or `(= :tui ?display)` should lift `:tui` into a head so different spelling does not affect identity or cause override", status "not checked". Whether the engine does it was not found by reading and is not verified.
- Taken up: a design of the value a form is, by a session of its own (`session_01RoNCmKF85UepoooWEPWm9J`, branch `design/form-value` cut from `design/stored-definitions`), before anything is stored. Not his, and nothing is built from it.
- He added: "We also have canonical deductive rules that have shape of `(deduce { :when #{...} :assert #{...} :retract #{...}})` And I expect canonical form of that shape also". So the canonical form covers a definition whole, in the core form's shape, its premises and conclusions sets. The engine's stored body has that outline in an encoding of its own (`{"format": 6, "rule": {"deduce": […], "when": […]}}`). Whether the canonical core form as plain data is what is stored and the engine reads it, or is what the engine's body is printed as and read back from, is not said by him; the design's second reading takes the body of format 6 to be the canonical form he asked for, which he has not confirmed. Asked of him, and given to that session to lay out both ways.

What a stored rule must hold to, stated by him (2026-12-24). Asked whether the stored bytes of a rule are the canonical form itself or the engine's encoding of it, a question he did not understand as put ("I don't understand what printed form is and I don't understand why you don't like canonical form"). His words: "My point is if I write rule in one replica and you wrote it in another and we used different variable names and wrote premises in different order stored rule should come out the same, but our source maps for that rule would differ"
- This is the requirement, and it is of what comes out, not of an encoding: one rule written twice, under other variable names and with its premises in another order, is one stored rule; what differs between the two writings is in their source maps. The session's question of which bytes are stored is below it and is withdrawn as a question for him: either encoding can hold to it, and the design decides by measure.
- Where it holds today, read and measured by others, not rerun: an ordinary rule, by the engine's canonical spelling (`rust/dialog-query/src/rule/canonical.rs`); the four example rules about syntax written under other names and orders compile to the same entities (the stored form's design, part 2.4).
- Where it does not hold today: a set pattern that names two members, written in two orders, is two stored rules (#1480; the set pattern he decided the same day has no order in its meaning, so this can now be closed); a rule about syntax with no name, since the lowering writes a name made from the form into what it concludes (#1481, decided, not built); a quoted form kept as a value, for which nothing canonical exists; and whether `(= ?d :tui)` and `(= :tui ?d)` are one rule, his decision of 2026-12-02, is not checked.
- It is to be a test run in CI: one rule, two spellings, two replicas, one entity after a sync, two source maps.
- Of which bytes are stored he then said, quoting the session's "Store the canonical form itself, provided the design session's measurements do not show a load cost the gates cannot take": "I prefer this option, but ok with the other one also. That said". The message ends there. A preference, not a decision, and he accepts either; what he meant to add is not known.
- What the one rule holds after the sync, decided: "Keep both maps". One rule written two ways holds a source map for each writing, as #1185 builds it, one value for each spelling. The stored form's design proposed one map, the later check replacing the earlier (its part 3), and is to change.
- The session's readings with it, to confirm: a map that differs from another only in where things stand, line and column, replaces it, so that laying a rule out again does not add a map; which map a replica shows where it wrote none of them is the one whose bytes sort first; nothing takes old spellings away.

The name of a variable in the canonical form, his objection (2026-12-24). What followed his "That said". His words: "I think `~0` is confusing and I think bias of current form I'd expect it to be `?0` or `?$0` or something like it"
- What exists, read in `rust/dialog-query/src/rule/canonical.rs:80-81`: "What canonical names start with", `PREFIX = "~"`, so a canonical variable is named `~0`, `~1` and is printed `?~0`. The same constant is in the file at `v0.5.0`, so stores of that release hold it. The session had shown him `~0` with the `?` left off, which made it worse.
- Why it is confusing, the session's: beside a backtick a tilde reads as the unquote of a Lisp, which he himself raised on 2026-12-22 ("use ~?foo forms").
- Measured, a scratch test on `spike/syntax-rules-combined`, not kept: the reader reads `?0`, `?$0` and `?~0` each as a variable today, so none of the three is kept from an author and none marks a name as the engine's by being unwritable.
- What a change costs: the name is in every stored body, so every rule's entity moves, and every test that pins an entity with it. Format 6 is not released and 0.5's rules are stored again for 0.6 in any case, so no store pays twice if it is done before the release. It is the engine's module and the rest of the 0.6 work pins entities, so it is to be done once, with whatever else the design of the value a form is changes in what is stored, and with the session that drives 0.6 told.
- Decided: "Plain number". A canonical variable is `?0`, `?1`. Not built. Owed with it: what keeps a renamed local from meeting a head field its author named `0` while a rule is evaluated, which the tilde's lengthening does today; given to the design of the value a form is.

The night of 2026-12-24: what is being built without him, and the calls taken for him. His words, going to sleep: "I don't want you to get blocked. I suspect you have enough to keep going and start implementing. If you're at a point where you can't do it because you need me maybe make a decision based on overall design and keep going. Just capture so we can align on it tomorrow."
- Built tonight, each on a branch of its own cut from `feat/syntax-rules-engine-alone` (`5ce43ba6`), by a session of its own; nothing is merged and no pull request is opened:
  - `feat/set-pattern-partition` (#1465): the set pattern as he decided it, one formula of the engine under it, `... PATTERN` in place of `(each PATTERN)`, `collection/apart` removed, the empty set put right on both ways of evaluating, the port's three rules that move one effect a step written as one pattern.
  - `feat/syntax-rule-told-by-entity` (#1481, item 1): a compiled rule concludes the value alone, so a name is out of its body; a conflict is told by entity. Both ways of learning which rule an answer came through are tried and measured first.
- Built by the session that drives 0.6, agreed on #1204: the reader's `@key value`, the comma, an effect's name as a fact beside it.
- Not built, and why: anything stored or synced, which waits for the design of the value a form is and for his answer to what is stored.
- Calls taken for him tonight, each an interim to confirm, with the other way:
  1. `@name` gives `dialog.meta/name`, and `dialog.rule/name` goes. Other way: keep `dialog.rule/name`. Taken because it is his own proposal of the same thing under `#`, and one relation then names a rule, a concept and a claim alike.
  2. The reader takes `@key value` out of a form's parts, as a node of its own. Other way: it stays among the parts and every pattern has to pass it. Taken from his "I would not like syntax rule to be aware of all relations user may want to assign".
  3. A comma is a blank inside a set too; inside a call it gives another value after `@key* value` and is refused anywhere else. Other way: a blank everywhere.
  4. A key with no star given two values, and `@key` with nothing after it, are refused.
  5. In his formula, `:by` is a pattern known when the rule is compiled, and `:match` holds every member that fits. Other way: `:by` is a form read as a pattern when the rule runs, which a rule could then compute, and which no check where the rule is defined could cover.
  6. "Equal specificity" is rejected only where the two parts can fit one member, and where the check cannot tell it rejects. Other way: any two parts of one shape are rejected, which would refuse `#{... (assert ?a) ... (retract ?r)}`.
  7. "Not empty" of a run is said by a premise over the run's variable. Which premise is the building session's to pick.
  8. Which rule an answer came through: whichever of the two ways measures cheaper and is sound; where they are close, the one that changes less.
  9. The design of the value a form is says first what 0.6 has to carry of it, since 0.6 is the one break: `?0` for certain, and the canonical core form as the stored bytes if its measure allows.
  10. The stored form of a claim with its name (#1484) is designed right after, as a short document of its own, for 0.6 to build.

The design of the value a form is, as it arrived (2026-12-24, 11:13Z). `design/macros/form-value-design.md` on `design/form-value` at `5f647899`, 499 lines, with a prototype, `rust/dialog-notation/tests/form_value.rs` (10 tests, its author's run, not rerun). Read in full by the session. Nothing is built from it and it is being revised once before he reads it.
- What it proposes, all its own and to confirm: a form is the nearest plain value. A constant, an entity and a keyword are themselves; a word is a symbol; a variable is the symbol as spelled, `?t`; a blank is `_`; `[…]` the list, `#{…}` the set, `{…}` the map with a field's name as text; a call `(f 1)` is a map of one entry under the symbol `()`, `{() [f 1]}`; `... form` is that call of `...`; `@key value` is no part of the value.
- Its measures: `(app/overdue ?t)` is 16 bytes written, 170 as today's value, 38 proposed (28 if a call is the plain list). The 351 forms of the fixtures: 49,599 written, 194,097 today, 73,036 proposed, each read back from its value. Rule (a) stored as a compiled body over that value is 350 bytes where today's is 827; rule (b) is one rule of 476 where today's is two of 1,369 and 1,361, with lists standing where sets do since the engine has no set pattern. Written as a canonical value (a) is 198 and (b) 309, and compiling that adds 26 to 50 µs to a decode of 240 to 340.
- Corrects the record: lifted constants are built, in the notation (`phase/closure.rs`, called from `phase/document.rs`), and four spellings are one entity by its test. The engine alone does not lift: the same spellings given as stored bodies are three entities. So a rule that reaches the engine by the Rust API, a JSON descriptor or a peer's store is not lifted. The requirements' row still says "not checked".
- Found on the way: today's reader puts a struct argument into `terms` where its keys are plain and into `items` where it holds `...`.
- Its five choices for him: which of `( )` and `[ ]` is the plain list; whether a relation written on a form is about the form or the place; what is stored; whether a pattern in a stored body is the plain value; whether a stored rule keeps the premise over the form's word.
- The session's reading of it, not his: parts 5, 7 and 8 were written before his later words and miss where they point. It compares a compiled body with the surface `deduce` as written, whose premises are parts in order, and so finds that a canonical value "knows names, sets and structs only". The canonical form he expects is the core form, whose premises and conclusions are sets: by content alone such a value has no order of premises and no repeated premise, and a constant is lifted before it. If that holds, what is stored is one thing, and "compiled or as written" and "is a stored pattern a plain value" are one choice. Asked of its author as a revision, to be tested in the prototype with his sentence as the conformance case, together with: `?0` in the engine, both source maps, a part on what 0.6 has to carry, and a third answer to its second choice (the form a rule about syntax reads is told by its value and what is written on it with `@`, while a definition's identity leaves `@` out).

The design of the value a form is, revised (2026-12-24, 11:25Z). `design/macros/form-value-design.md` on `design/form-value` at `d0d7ae71`, 496 lines; the prototype at `0c93fe21`, 12 tests by its author's run, not rerun. Read in full by the session. An independent review is commissioned (branch `review/form-value`); nothing is built from it.
- What 0.6 has to carry (its part 1). A rule's entity is the merkle reference of its canonical spelling as a structure, not the hash of its stored bytes; the session read the head of `rust/dialog-query/src/rule/reference.rs` and it says so ("A rule's identity: the merkle reference of its canonical spelling", `when` "the set of its positive premises"). So what moves an entity is for 0.6 or for a break, and what changes only the stored bytes can come with any later release as a format beside format 6. Moves an ordinary rule's entity: `?0`; the engine lifting a constant; a name leaving an effect's body. Does not: the value a form is; a set pattern; the canonical core form as the stored bytes. The smallest for 0.6: `?0`, in the pull request that closes format 6 (#1526). To be checked by the review before it is relied on.
- His sentence run as cases, in one process and with no sync: an ordinary rule under other names, with premises exchanged, and with a constant written three ways is one entity today. Rule (a) with a name, respelled, is one; with no name it is two (#1481). A set pattern naming two members in two orders is two (#1480). Two replicas, a sync and two source maps were not run.
- The canonical core form (its part 7). An ordinary rule, rule (a) and rule (b) are each written from their engine body as the core form, valued, read back, and give the same entity and the same body byte for byte, by its test. As a plain value the core form is about two thirds of the body: 219 bytes against 333 for the ordinary rule, 241 against 350 for (a), 345 against 476 for (b). What the body holds that an author's core form does not: a relation's full name, the star, and types from claims, written by the prototype as a claim's head writes them, `(?0 (:xyz.thing/size int) _)`. It covers attribute premises, writes and patterns of calls, lists and structs; not formulas, `unless`, concept premises, optional fields, `reduce`, `induce` or layers.
- It proposes, by his preference: the canonical core form as plain data is what is stored and what the engine reads; and since the entity need not move, that can come after 0.6 with no break. With it the first choice of the stored form's design, compiled rules or the rule as written, is one thing for rule (a), and is left only where an engine lacks a construct, a set pattern or the port's pairs.
- `?0`: a stored spelling holds no name an author gave, the head's fields being re-keyed. What can meet is in the working spelling a rule is evaluated under; proposal, that it keeps the tilde as its own prefix, never stored and never hashed.
- Both maps: a writing is named by the rule and its spelling, the map less where things stood; the same spelling laid out again replaces, another adds. A proposal.
- Its choices for him now, four: which of `( )` and `[ ]` is the plain list; whether a relation written on a form is about the form or the place; whether a rule's entity is the hash of its canonical core form, asked only because it is 0.6 or never; whether a stored rule keeps the premise over the form's word.
- Its author's correction of the session, taken: "which bytes are stored" and "what the entity hashes" were treated as one question and are two, and only the second is pressing.
- Not taken up by the revision, the session's own: a third answer to its second choice, that the form a rule about syntax reads is told by its value and what is written on it with `@`, while a definition's identity leaves `@` out. Given to the reviewer.

The stored form of a claim, as designed (2026-12-24, 11:28Z). `design/macros/claim-stored-form.md` on `design/form-value` at `f0dac911`, 120 lines, for #1484 and R54. Read in full by the session; given to the same reviewer; nothing is built.
- It proposes: a claim's canonical form is the claim with its short name taken out, the relation in full, starred where it holds many, and its type, as the plain value of that form. `(claim (:xyz.chat/say {:text text :at natural}))` is 89 bytes. No variables, so nothing is renamed; a record is a map, so its members have no order. Its entity is `claim:` with the hash of that value, with no encoding of its own between the form and the entity. The short name is a `dialog.meta/name` fact beside it, many to many.
- By its test, in one process: a record's members in another order are one claim; another type under one relation is another claim (R54); many against one is another claim.
- It is what a rule already inlines: in the canonical core form a relation with its type is `(?0 (:xyz.thing/size int) _)`, the head a claim holds. So, it argues, a name fact acts only where source text is compiled and changes nothing a stored rule means. Reasoned, not run; and it says itself that this is wrong where a writer may assert names and not claims.
- The smallest part for 0.6, as it puts it: store on evaluation the claim's value and its name fact; resolve a short name from the database (one used, several refused with the list, none `Undeclared`); set aside what is no claim; count the round trips of a cold check.
- What follows for the order of his choices: a claim's entity is the hash of its value, so the value's layout is fixed by the first release that stores a claim. If 0.6 stores claims, which of `( )` and `[ ]` is the plain list, and a field's name being text, are for 0.6 and cannot wait.
- Interim taken for him, so that 0.6 is not held, to confirm first in the morning: the tuple is the plain list and a call is the marked one, `{() [f 1]}`, as the design proposes. From his "parenthesis is not data by default" and from a form that is data being its own value. The other way, a call as the plain list, is his "why isn't `(?t :todo/overdue true)` just it" and is 11 to 13 per cent smaller. Nothing ships on it before he answers.

The design of the value a form is, its third state (2026-12-24, 11:37Z). `design/form-value` at `b86868e7`, 634 lines; tests at `dacb1c6c`, 15 by its author's run, not rerun. The session read what changed. The review is moved to this head. Nothing is built.
- The session's hypothesis, tested by its author and found to hold in the cases run: the canonical core form made from the author's form alone, by four rules (a constant an equality ties is put in place; a variable written once among the premises is a blank; `:when`, `:assert` and a set in a pattern are sets; the rest are named `?0`, `?1` by the engine's labelling), is one value for other names with premises exchanged, a premise written twice, a blank for the variable used once, `(?k = :small)` against `(:small = ?k)`, rule (a) and rule (b) respelled, and a set pattern's two members in two orders (#1480). No lowering was needed. Its own caveats: naming the variables is a search with the engine's bound of 1,024 spellings, not content alone; the form alone has no full names and no types until a pass over the value with the claims in force writes them, which is not built; a variable tied to a variable and numbers are not done.
- Its author's objection to the session's framing, taken: "without the lowering being part of a stored rule's meaning" is true only once that pass exists, and that pass, more than a reader, is what could not fit 0.6.
- A fault in what exists, found by it: a rule written in the core form's shape is not lifted. `(deduce {:assert #{…} :when #{… (?k = :small)}})` is another entity than the same rule with its premises in a row, and `(:small = ?k)` a third; the pass takes a call's parts as a head and a body (`closed_definition_keeping`) and the core form has one struct. By its test on its branch; read, not run, on the integration branch. So a rule's entity depends today on which of the two shapes its author wrote. And read, not run: a number tied by an equality in a `deduce` is kept and compared, not lifted (#1145), so his words of 2026-12-02 do not hold for numbers.
- What the engine needs to read the value: `read_stamped` decodes the stored bytes into a descriptor, compiles the descriptor, checks the patterns; a walk over the value takes the place of the first step only. A plain value holds no format number; the attribute that holds it says what it is. In a pattern the symbols `?x`, `_`, `...` and a map under `()` always mean a variable, a blank, a run and a call, so one meant as data needs a quote inside the backtick; reasoned, not prototyped.
- For rule (a) what is left of the lowering is two names, `:syntax/form` for `:syntax.form/value` and `:syntax/expansion` for `:syntax.rule/expansion*`; it proposes that they are short names of two claimed relations, so that a rule about syntax is an ordinary rule over claimed relations.
- Its choices, still four, the third rewritten and now leaning. First to answer: which of `( )` and `[ ]` is the plain list, being in a claim's and a rule about syntax's bytes. Second: a relation written on a form; it now proposes the session's third way, the form a rule about syntax reads told by its value and what is written on it, at the cost that a written thing has two entities and a tag deduces a form's expansion again for every rule. Third: is the canonical core form the rule in 0.6, stored, read and what names it? Leaned to yes, by his "canonicalization … and therefor it's identifier (entity)" and "I prefer this option", and because `?0` already moves every entity in 0.6; against keeping the engine's entity it argues that two canonical forms would have to agree for good. It says the leaning is wrong if a construct's sameness cannot be held by the value, if a native reader shows in the gates, or if it cannot be built and reviewed inside 0.6, and that the smaller answer, `?0` and #1526's list, is then taken knowingly. Fourth: the premise over the form's word.
- For him, the session's: the third is a call on the scope of 0.6 and is his; until he answers, the smaller answer is what 0.6 builds, since it is contained in the larger.

The review of the design of the value a form is (2026-12-24, 11:55Z). `design/macros/reviews/form-value-review.md` on `review/form-value` at `77466b40`, 293 lines, with 19 asserting tests, `rust/dialog-notation/tests/form_value_review.rs`, by its author's run. Read at `d0d7ae71`; asked to look again at `b86868e7` and at the claim's document. Verdict: holds with named changes. The value can be kept. What the design says 0.6 has to carry does not hold as written. Given to the design's author for one revision.
- A quoted form where a value stands is stored today by ordinary rules and facts. `(deduce (?x :thing/code '(f ?y)) …)` holds today's value of `(f ?y)` in its body, `'(f ?y)` and `'(f ?z)` are two entities, `(assert (thing:1 :thing/code '(f ?y)))` stores it as a fact that no upgrade rewrites, and an ordinary rule can take it apart by the keys `type` and `operator`. The session checked the line: `rust/dialog-notation/src/compile.rs`, `([form], true) => form.value()?.into()`. So the value a form is, is bound to 0.6: either 0.6 carries the new value, or 0.6 refuses a quote where a value stands. A choice of his that neither design had.
- A type a claim gives is in a rule's entity, and the engine does not derive it: one rule with `:thing/size` claimed `integer` and claimed `any` is two entities. So one rule text under two replicas' claims is two rules, a way his sentence fails that the design did not list; and where a claim's type lives (#1484) moves every typed rule's entity, in 0.6 or by a break.
- That a rule's entity does not depend on its stored bytes holds, by five respelled bodies of one rule. But "the stored bytes can change later" needs the reader #1525 asks for to be in 0.6, since the first body under an entity is the one taken today; and if the entity stays the engine's, format 6's serializer is what names a rule for good.
- A value cannot tell a form from data: `[/?t /_]` is data the notation accepts and is the proposed value of the form `[?t _]`, so a datum built into an expansion reads back as a variable and a peer's map under `()` as a call. The design needs a rule for it.
- A struct pattern with a rest, `{... ?rest}`, takes every call, and an ordinary premise's struct pattern is open with no `...` written: the design's reason for marking a call as a map holds for a tuple only.
- `:a` and `"a"` differ in meaning today and one struct can hold both. No pattern takes only a blank or only one variable. Three more spellings of one rule are two entities: `(?n > 3)` and `(3 < ?n)`; a sum's inputs exchanged; a constant inside a pattern against one tied by an equality.
- Run by it, as the design had not: two branches of one repository write one rule two ways, pull each other, and each stores one body under one entity. Not two peers, and no source map of a rule is stored on that branch.
- `?0` with the tilde kept for the working spelling is sound; with an empty prefix two loops in `canonical.rs` would not end for a head field named in digits, so two constants are needed.
- Where the design leans, as it finds: in the first choice, under the call as the plain list every data list is a call, unsaid, and the design's own "wrong if" is answered against its proposal by its own count of 1,373 calls and 85 tuples; in the third, "as today" is put as free and a middle answer is absent (keep the merkle reference, clean the structure it is taken over in 0.6); the session's third way for a relation written on a form needs `@` carried through what a template builds.
- Interim taken for him, to confirm: 0.6 does not ship today's value of a form as stored data. It carries the new value if that is decided and built in time, and otherwise refuses a quote where a value stands, which a later release can allow with no break. The other way, shipping today's value, fixes for good the layout he found "very confusing".

The design of the value a form is, revised against its review (2026-12-24, 12:12Z). `design/form-value` at `1c17e0aa`, 700 lines; tests at `2e85c1b6`, 17 by its author's run. The session read its parts 1 and 8 in full and the rest by what changed. The reviewer reads this head a second time. Nothing is built.
- Taken from the review whole: a quoted form is stored today, so the value is bound to 0.6; the reader #1525 asks for is the condition of every "later" and has to be in 0.6; a type a claim gives is in a rule's entity; the map as the mark of a call proves less than was said, and with either layout the engine needs a rule that a map pattern which does not name `()` does not take a map holding it (not built); a struct that holds one key twice is refused; `?0` needs two constants in the engine; every table row is now asserted by a test.
- Two rules added so that data is not read as code, each with a test: a template variable that no pattern over the form binds is built under a quote; in a form, `/?t` is `'?t`.
- Withdrawn: the session's third way for a relation written on a form. A template that carries a tagged form builds it without the tag, by its author's test.
- Where its author disagrees with the reviewer, each with a case, to be judged by the second pass: the lifting does reach a variable inside a pattern (`{:a :open}` against `{:a ?a} (?a = :open)` is one entity), and what is not lifted is a number, on purpose (#1145); one rule text under two claims being two rules is right by R54, and the fault is that nobody is told.
- Its choices for him, in the order to answer:
  1. Does 0.6 carry the new value of a form, or refuse a quote where a value stands? Proposed: carry it. Never today's value in a release.
  2. Which of `( )` and `[ ]` is the plain list? Proposed still the tuple, now put with both costs: an eighth more bytes and the mark on the common case, against every list a fact holds being the value of a call.
  3. What names a rule? Leaned: the hash of the canonical core form's value, with only its writer bound to 0.6, and storing and reading it to follow. A retreat from "stored, read and named, all in 0.6". Its fallback is the reviewer's middle answer, the merkle reference over a structure cleaned in 0.6, and not "as today".
  4. A relation written on a form: about the form, the place, or the form as written? No answer proposed; instead, 0.6 records `@` and no rule about syntax reads it yet, by his "I'm ok with leaving it out or deferring".
  5. Whether a stored rule keeps the premise over the form's word: open until measured.
- To confirm, and not small: a field's name is text with one spelling; the variables of a form behind a plain quote are data; a type stays in identity; a number tied by an equality is not lifted; `(?n > 3)` and `(3 < ?n)` are one rule, in 0.6 or never; the engine lifts a constant too.
- Its author's warning, which the session shares: the document now proposes more for 0.6 than before, all of it unbuilt. If 0.6 cannot take it, the coherent small set is `?0`, what #1526 lists, #1525's reader, refusing the quote, and the middle answer for what names a rule.

`...` with nothing after it (#1408), borne out by his own spelling (2026-12-24). He wrote `#{... (assert ?a) ... (?op ?x) ...}` for a set pattern that lets other members through, beside `... ?other`. That is the call taken on 2026-12-23, a `...` with nothing after it is `... _`. Not asked of him as a question; the other three calls of #1408 stand as taken, to confirm.

Set aside by it, to confirm with him: the bound on what one form reaches and the comparison of two rules at the ends of their expansions (specification 001, invariants 2 to 4 and 7), which belong to rewriting; and the orderings sketched in that sitting. Kept: the spelling of a rule (#1234), the backtick, a variable the expansion alone names, and the conflict of 2026-12-22, which becomes a rule that concludes an error.

Built (2026-12-23, branch `feat/macro-every-match`, #1235), and what it showed about the narrowing. Dialog's own rules of one word now take forms apart from one another. Asked in the opposite order, every test target of the crate gives the same (1,468 tests), but the one test that reads the rules' names in the order written. The shape a form does not have, the agent's proposal for the narrowing, was needed once in sixteen rules, for an effect with no name. What the rules needed instead:
- A formula under `unless`, nine times in four rules: the general rules for `concept` leave a form to `bound`, `max-field` and `min-field` when the formula of each gives an output. A formula that refuses refuses there too; the first version let it pass, and in the opposite order a bound field read where a list cannot stand compiled without its error (`tests/bound_field.rs`).
- `(unless (?f :syntax/expansion* _))` on a rule that refuses, twice: "anything else is refused" becomes "a form no rule expands is refused", asked after the rules that expand. The specification already allowed it to a rule that concludes an error.
- A type test negated, twice.
So the narrowing by shape is the smaller part of keeping rules apart. A library's rules have no formulas of their own, and whether a shape is enough for them is not shown by this.

Found the same day, with every matching rule run and their expansions compared at once, not at their ends: three tests fail, and they are rules that take one member out of a set at a time (`tests/core_form.rs`, `app/do`: one rule takes an `(assert …)` out of `:effect #{…}`, one a `(derive …)`, one finishes). Two members of different kinds are two matches with different next forms and one end. Compared at their ends they agree, as the specification says, at the cost of every order of taking members: k members are k! chains over 2^k forms. The rule that finishes matches at every step as well, and its author has to say the shape it leaves. This is the case for the open bound of invariant 7. That change is set aside, not on the branch: rules a source text writes still take a form by the first match.

Decided, Irakli (2026-12-23): "all replicas must converge that's the primary goal of dialog and we can't make decisions undermining it", and "I would prefer us to address it so replicas converge even if rules got installed in them in different order". He also corrected the second session, which had argued for a bound from documents that compile alike for everyone: "It just evaluated forms and if evaluation succeeds compiled from get replicated and I don't expect others evaluating same source l, but if two replicas evaluated same forms from same state they should converge and not diverge". This is invariant 1 of specification 001. The implementation does not yet read rules about syntax from a replica's state: the rules in force are the prelude's and those of the source text being evaluated, and among several that match it takes the first in the order written, an interim that #1235 replaces.

Decided, Irakli (2026-12-23): "I don't have case for changing around so I'd keep it simpler until we need it". He said it was an answer "about user space unless and if we had use case for affecting forms around it". So an expansion changes only the place of the form it replaces, as specification 001 has it under "Forms inside a form". The second session first recorded these words under the naming of an expansion's own variables, which was wrong, and took that back the same day. The agent's reading, to confirm: an `unless` written by a library would have to move a premise into another part of the rule around it, so it stays Dialog's own.

Decided, Irakli (2026-12-22): "No, as written only", asked whether the form around a form inside is tried against the rules again once that form is expanded. The session had proposed that it is, and the algorithm of specification 001 followed that. It then recommended against its own proposal: a rule would match a part nobody wrote, one library's rule would fire by what another library's rule expands to, and without it steps in different parts never meet. Told as the cost: forms do not compose like nested calls; an author who takes any part writes `(app/total ?p)` and leaves `?p` in the expansion. The algorithm is rewritten as three lists of steps: a top-level form, the forms inside a tree, and one form inside in place. No list matches a rule against a tree whose part was expanded.

After the first session reviewed the handoff (`handoff-2026-12-22.md`, which holds its points and the second session's answers), Irakli said "Keep editing here": the second session edits specification 001. It merged `3d31337` and kept that commit's four calls. It removed the bound of 4,096 matches, which both sessions hold to depend on the method, and made the error of a bound name the bound and the form and no rule. Three questions of the first session are still with him, and each is an "Open:" note with a proposal: whether a declared claim wins over the one a `concept` gives, whether a bound on the distinct forms reached stands beside the chain, and whether the backtick stays. The cases of the specification run on a model, `simulator/conformance.py`: 40 of 41 pass and one is not modelled, after two cases were corrected.

Irakli then said "Also I want you to implement it". The session took task #1233, the first of the chain that its own decisions shaped, on the branch `feat/macro-inner-forms`, which stands on `feat/core-forms` (#1248). Building it found two things that the specification did not say, and each is an "Open:" note there now:

- A core form can hold an application as part of its own syntax. `(retract (effect :todo/toggle! :name :app.todo/flip))` is one, and expanding the `effect` inside it refuses a form that is correct. "Any depth, outside every backtick" is too wide for a core form.
- A rule that concludes several forms had no meaning for a form inside. The implementation puts each of them in that place where several can stand.

The model `simulator/conformance.py` has neither, because it has no core form that holds an application of its own.

Withdrawn by the session: that the fresh variable of a form inside could join two places of one rule. That needs one form of the same content in two scopes, where one name does no harm if the variables of a negation are its own.

## Worked examples: the prelude's macros under what is decided (agent's, to examine, 2026-12-22)

Each: what an author writes, what it expands to, and the macro written as the base spelling (relations, backtick, refinement in place). `~@?x` is the splice Irakli's 2026-11-26 decision allows "if it comes for free"; it stands for today's `... ?x`.

### `concept`, short name

```clj
(concept (?i :grocery/item {:name ?n}) (?i :grocery/name ?n))
;; expands to
(deduce {:when #{(?i :grocery/name ?n)} :assert #{(?i :grocery/item {:name ?n})} :name :grocery/item})
;; the macro
(deduce (?f :syntax/expansion `(deduce {:when #{~@?premises} :assert #{(~?s ~?r ~?v)} :name ~?r}))
  (?f :syntax/form `(concept (~?s ~(keyword ?r) ~?v) ~@?premises))
  (unless (relation ?r)))
```

### `concept`, full relation: one form becomes two

```clj
(concept (?i :app.grocery/item {:name ?n}) (?i :grocery/name ?n))
;; expands to two forms
(claim (:app.grocery/item {:name ?n}) {:the :app.grocery/item :cardinality :one})
(deduce {:when #{(?i :grocery/name ?n)} :assert #{(?i :app.grocery/item {:name ?n})} :name :app.grocery/item})
```

Gap 1. Under "two different expansions of one form are a conflict", two `:syntax/expansion` facts for one form read as a conflict, not as one expansion of two forms. Either an expansion's value is a sequence of forms, `` `[(claim …) (deduce …)] ``, or a form may expand to several and "conflict" is defined otherwise.

### `concept`, a head that is no concept: the fallback

Today `(refusal ?head "is no head of a concept…")` matches every concept and is reached only because it is written last. Under "run every match" plus "a fail prevents compilation", it would refuse every valid concept.

Gap 2. A fallback says so as a premise over the deduced relation, stratified negation, which `deduce` already has:

```clj
(deduce (?f :syntax/fail {:at ?head :why "is no head of a concept: one relation of one subject, `(?t :todo/card {:title ?x})`"})
  (?f :syntax/form `(concept ~?head ~@?_))
  (unless (?f :syntax/expansion ?_)))
```

The same holds for the four fallbacks of `effect` and one each of `assert*`, `retract*`, `deduce*`.

### `unless` and `send` inside a rule

```clj
(deduce {:when #{(?i :grocery/item ?x) (unless (?i :grocery/done true))}
         :assert #{(:grocery/toggle {:item ?i})}})
```

Both macros rewrite the whole `deduce`, by a pattern whose head is a variable, `(?core {…})`. Gap 3 is question 1 below: whether a macro may rewrite a form not headed by its word.

### `effect`

```clj
(effect (?todo :todo/toggle! {}) :name :app.todo/flip
  (?todo :todo/done false) (assert (?todo :todo/done true)))
```

Its clause leans on a formula over syntax, `syntax/effect`, which finds the `assert`/`retract` among the premises. That stays a formula premise; nothing new.

### `view/html`

```clj
(view/html (app:main :app/page [:h1 ?t]) (app:main :app/title ?t))
```

It is no rule today: a Rust `phase::Macro` (`analyze.rs`, `with_macro`) that a host can add to (`view/tui`), checking markup against the renderer's policies. Gap 4. Under "everything is relations" it is a native formula that deduces `:syntax/expansion`, and its markup checks are `:syntax/warn` and `:syntax/fail` facts at a part of the markup. That is the place Cinch's editor-facing diagnostics fit.

## Can the prelude be written so? (agent's check, 2026-12-21, from `phase/prelude.clj` and `phase/expand.rs` on integration)

What a clause can say today: tests `(:keyword ?x)` and its kin in `:when` and `:unless`, formulas over syntax in `:when` that bind or give nothing (and may refuse), and patterns. `:unless` takes tests only: no formula, no pattern. `:name` is already optional: without it, a clause is named by its pattern's word (`Rule::from`).

| Word | Overlap today (first match settles it) | Under the decision |
|---|---|---|
| `assert*`, `retract*`, `deduce*` | none: a list against a fact | disjoint as written |
| `send` inside a core form | a record payload, a variable payload, any payload | the third clause gains `:unless #{(:map ?value) (:variable ?value)}`: existing tests |
| `send` and `unless` on one core form | both rewrite the same form; today one step, then the other | **not alternatives but two steps toward one result.** Compared one step at a time they conflict. Compared once each candidate is fully expanded, they agree. Needs the decision's "different" to mean different complete expansions, compared by canonical rule identity. |
| `concept`, `:bound` against the plain clause | both match a head whose field an `=` binds to a list | agree under canonical identity, which already closes a rule over its equalities (`closure.rs`) |
| `concept`, `:max-field`/`:min-field` against the plain clause | the plain clause matches every keyword head | different results. Needs "the plain clause unless a max/min field", a negated formula `:unless` cannot say. Clean fix: one formula classifying a concept's head (`:max`, `:min`, `:plain`), each clause matching its constant, which makes them disjoint by a constant |
| `concept` "no head of a concept" | matches every fact head | guard by tests on the head's relation; existing tests |
| `effect`, "writes nothing" | matches every correct effect | `syntax/effect` fails itself when there is nothing to write (a formula can already refuse) |
| `effect`, ":name is no keyword" | matches every correct effect | `:unless #{(:keyword ?name)}`: existing test |
| `effect`, "no :name", "no head" | fallbacks, matching every effect | no clause applies, so the form is unhandled. Either the unhandled report names what each clause expected (syntax-parse's furthest progress, new work), or a test for a labelled part the form leaves out (small), so the two stay `fail` clauses |

So the prelude needs three things beyond the decision as worded: (1) "different expansions" means different complete expansions by canonical rule identity; (2) a formula that classifies a concept's head; (3) a test for an absent labelled part, or the furthest-progress report. To be confirmed by a probe: the prelude rewritten so, and the notation suite passing with the prelude's clauses in reverse order.

The proposal below is kept as the record of what was weighed.

## The four questions

- **What do we know?** Macros are rules about syntax (Irakli, 2026-11-11), and nothing about them may depend on written order, naming or arrival. Today several clauses of one word can match a form, and the clause written first wins. Five surveys of prior art are in [prior-art-metaprogramming.md](prior-art-metaprogramming.md).
- **What do we need to know?** How several matching clauses combine, where an error lands and what it stops, what a macro may read, and who may add clauses to a word someone else owns.
- **Where are we?** The approach below is a proposal assembled from the prior art. No part of it is decided.
- **Where are we going?** Irakli answers the questions at the end, one at a time.

## Description

A macro is a rule whose premise is `(expand pattern)` and whose conclusion is `(syntax template)` or `(refusal part "why")`:

```clj
(deduce {:when   #{(expand (app/greet ?who ?text))}
         :assert #{(syntax (assert (?who :app/greeting ?text)))}})

(app/greet person:ada "Hello")   ; becomes (assert (person:ada :app/greeting "Hello"))
```

Add a clause that catches a mistake, and both clauses match `(app/greet :someone "Hello")`:

```clj
(deduce {:when   #{(expand (app/greet ?who ?text)) (:keyword ?who)}
         :assert #{(refusal ?who "is a keyword, and a greeting names someone")}})
```

Today the clause written first wins (`phase/prelude.clj`: "The first rule written here that applies is the step"). The prelude depends on it. `effect` has one expanding clause and four refusals, and a correct effect matches all five, so the refusals are fallbacks only because they are written last. `concept` with a `(max ?rank)` field matches both `:max-field` and the plain `:concept` clause. The test `refusal_codes.rs` expects one refusal of three clauses that match.

The first macro design said otherwise: "No answer and two different answers are both refused" (`design/macros/primitive.md`, 2026-11-11). First match came in with the implementation.

On 2026-12-21 Irakli chose to keep every matching expansion (option U), and preferred variant ranks to `unless`. He then asked (this sitting):

> It seems like it would make sense for error to prevent expansion, although as written it's unclear to me where would error even land. … sometimes we may have multiple successful expansions so how do they merge is an interesting question, for which I have no clear answer.

He also asked how a macro such as `view/html` can know its own markup and give errors and warnings, as a language server does, without that knowledge in the core, and how a macro reads what inference knows, which in dialog is probably premises.

## Problem (draft)

A word's clauses cannot say how their results combine. Written order is the only place an author's intent ("this clause is a fallback", "this check overrides that expansion", "keep both") is recorded, and written order may not decide anything.

## What the prior art says

Two families answer "several rules match" without order:

| | Choose one by specificity | Keep all, combine by a declared merge |
|---|---|---|
| Who | GHC instances, Julia methods, Rust impls and specialization | Cinch tables, Flix and Bloom^L lattices, IncA, Datalog generally |
| Several match | the most specific wins; two where neither is more specific are an error ("rather than arbitrarily picking a method", Julia) | every result is kept, and the relation declares how results for one key combine: all, a join (max, set, or), or `Const`, where two different values are a conflict and an error |
| The fix for a clash | write a clause for the intersection | declare the merge, or make the results agree |
| Order | declared nowhere; computed from patterns | where order truly matters, declared as edges ("`wrap/outer-of` instead of a CSS-style magic priority number"), and an unordered pair or a cycle is an error |

Specificity was considered and set aside on 2026-12-21 in favour of U. U is the second family. The second family has an answer to "how do they merge" that dialog does not have yet: the merge is declared on the relation, and one of the declared merges is "must agree".

On errors:

- **Cinch.** A diagnostic is a row, with its span chosen by the rule that writes it. A refusal is a separate rule's row, not a candidate that competes with an expansion. "No rule handled this" is its own error, raised after everything else settles (`E-META-UNHANDLED-DERIVE`).
- **syntax-parse.** When nothing matches, it reports the failures that got furthest into the form. A failed check outranks a failed shape at the same node, and ties are reported together. The report does not depend on clause order.
- **JastAdd.** Errors are contributions from the node that is wrong to an unordered set.

On what a macro reads and says:

- **Turnstile.** A type is a property on syntax, and a rule reads a subterm's type after the subterm expands.
- **Lux.** A macro asks for the type of a name and for the type expected where it is used.
- **Cinch.** Rules read the compiler's tables. They write diagnostics with fixes, declared vocabularies (`meta attr`) that drive completion and "did you mean", and inline badges. All of it is the same data the command line checks.
- **jerd.** Its author stored inferred types in the program and abandoned it: "I tried implementing this, and was in fact a bad user experience." A stored inference depends on how the code got there. What held up was storing an author's decision, such as a pinned hash.

Third parties:

- **Rust's orphan rule** exists so "overlap cannot be created accidentally when linking crates together".
- **Cinch** lets a dependency's rules write diagnostics or code only with a grant.

## Proposal (the agent's, to examine)

1. **A refusal is a check, not a candidate.** `(refusal ?part "why")` is a diagnostic about the node `?part`, and any refusal of a form refuses it, whatever else matched. This is the "error prevents expansion" Irakli expects. A refusal clause must then say exactly when the form is wrong. Fallback refusals, the prelude's "no head" and "no name", stop being clauses.
2. **"Nothing applies" is the notation's, with syntax-parse's report.** A form whose word has clauses, none of which expands or refuses, is refused once, and the report names the furthest the clauses got into it. A failed premise outranks a failed shape, and ties are reported together. A word gets a description of its shapes, as syntax-parse's syntax classes do, so that the report is written in the author's terms.
3. **How expansions combine is declared on the word, with the cardinality concepts already use.**
   - An unstarred word: every expansion must be the same once variables are renamed. Two different expansions are a conflict, refused at the check where the author can act, and set aside and reported when they come from a peer. This is Cinch's `Const` and the 2026-11-11 rule. It elects nothing.
   - A starred word keeps every expansion: several concepts with alternative bodies.
   - A ranked word (A2's sentinel) keeps the expansion of the highest variant, as Cinch's `Priority` lattice does. A tie at the top between different expansions is the same conflict as above, which answers #1206's tie question by the same rule.
4. **Warnings and fixes are conclusions beside `syntax`.** `(warning ?part "why")` reports without blocking. A fix, an edit offered at a part, is checked before it is offered. `view/html` keeps its vocabulary as facts, the elements and the attributes each allows, and its rules conclude warnings and refusals from them. The same facts can drive completion. Nothing about HTML is in the core.
5. **A macro reads facts, never what it writes.** Premises read claims, concepts and facts about other syntax nodes, such as an inferred type, as ordinary premises. Those facts are computed and never stored as part of the program (jerd). A macro that reads facts about its own output is refused at the check, as an aggregation through a cycle is today.
6. **Who may add clauses to a word is a rule of its own** (open). Rust allows only the owner. Cinch requires a grant. Julia lets anyone, and errors at the use.
7. **`:name` is not part of a rule about syntax.** The word is in the `expand` pattern. A name to find or retract a rule by is the bookmark, `(deduce {…} :name :app/greet)` (Irakli, this sitting).

What it costs. The prelude's refusal clauses are rewritten as checks, which is roughly five clauses. Every word with overlapping expanding clauses (`concept`, `send`) must make them agree or become ranked. Concepts elect among data by "newest", and unstarred macro words would refuse instead: a deliberate difference, because an expansion has no "newest" and because a peer's rule would otherwise change what a document means.

## Questions for Irakli, in order

1. For an unstarred word, when two clauses expand one form differently, should the form be refused (both must agree), or should one be elected?
2. Should any refusal refuse the form (a refusal is a check), or should a refusal show only when nothing expands (syntax-parse)?
3. Who may add clauses to a word: only its owner, anyone with a grant, or anyone?

## History

- 2026-12-22, later. Irakli decided how an expansion's own variables are told apart: nothing declares them, and one named once refuses the rule (the record is under "Spelling, settled with Irakli"). The second session changed specification 001, its model and the #1234 branch to it, and ran a trial of the rule with the lowest-tier model (`trial-own-variables/README.md`): 48 of 48 rules right with the rule stated, 46 with the premise stated, 43 with nothing stated and the other 5 refused and then put right from the error text; none accepted and wrong.
- 2026-12-22, night. Irakli slept and had said to implement. The second session built #1233 (forms inside a form) and #1234 (a rule about syntax as relations of a form, the backtick, `syntax/fresh`), each on its own branch with every test of `dialog-notation` passing, and opened #1273 for the cost of the steps inside one form. It did not start #1235, which waits for his calls on the bound and on fresh names. Found by building and written into specification 001 as open notes: a rule whose expansion is a whole rule binds every variable of that rule with `syntax/fresh` (18 test rules needed it); the reader gives `(quasiquote form)` for a backtick; the variable that names the form is one variable. He asked that the tasks name the session as owner, which they do.

- 2026-12-22. Irakli asked for this topic written as a specification. Decided with him: the corpus is `design/` (the older topics stay as they are); specification 000 states that input an implementation does not recognize is kept, passed on unchanged where data passes on, and otherwise set aside and reported, after the design principle "data never breaks a working system"; the reader's forms and the rules about syntax are one specification, 001. Each point the agent proposed and Irakli has not confirmed is an "Open:" note in specification 001.

- 2026-12-21, night. The agent had written a made-up tree, `{head: … parts: …}`; replaced by the decided one. Irakli decided a form's location is a relation of its own and the rest shared, and asked for the pipeline from text to compiled, step by step, before more questions.

- 2026-12-21, latest. Irakli did not recognise `(:map ?value)` or `send`, both from the prelude as agents wrote it, and asked to slow down and align. Decided: everything as relations. The probe of the prelude is dropped until the vocabulary it rests on is reviewed.

- 2026-12-21, later still. Irakli confirmed compile-time expansion and `fail`/`warn` as conclusions, and made the decision conditional on the prelude being expressible under it. The agent's word-by-word check of the prelude is the section "Can the prelude be written so?".

- 2026-12-21, later. Irakli found the per-word combining declarations and `syntax`/`syntax*` too complicated to ship, and decided: run all matches, raise conflicting expansions at the form, resolve by precedence or retraction (above). Supersedes the proposal's points 3 and 6 for now; #1206's tie question is answered by it, and the sentinel spelling is deferred with precedence.

- 2026-12-21. Started from #1206. Irakli asked for prior art (Cinch part 2, Type Systems as Macros, Shen, "Type inference that sticks", Lux) and a coherent design. Five surveys written, key quotes checked. The agent withdrew two of its own earlier proposals: "a refusal applies only when no expansion does" (wrong for checks that override an expansion), and a `[:span.badge …]` template, which no rule about syntax can conclude.
