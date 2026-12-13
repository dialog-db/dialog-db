from pathlib import Path
p = Path("CHANGELOG.md")
s = p.read_text()
start = s.index("### A rule reads text as the entity it spells, `entity/parse`")
end = s.index("### A subscription to a ranked read keeps electing by rank")
new = '''### An agreed view selected alone is kept incrementally, and its handlers read the event inline

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
[design/views/event-bindings.md, §1](./design/views/event-bindings.md#1-where-the-mapping-is-written-inline-in-the-handler-decided-built).

An analyzer built `with_view_plans()` lowers each agreed `view` whose
head says its markup alone, `(view (?s :todo/list {:html ?h}) … (?h =
MARKUP))`, to a plan as well as to its rules. A `select` of that view
alone compiles to `Step::View`, which `Live::watch`, the mount layer and
`HtmlMount` keep: a change to the data gives the ops of what changed, a
`Set`, a `Create` and `Place` of a new row, a `Remove`, and never the
page drawn again. A view may read another view, which is placed where
its markup stands, and holds at most one repeat, `(... X)`, whose rows
are known by the key of its first keyed read, or the entity of its
first read.

A handler in its markup is keyed as HTML spells events, `:onclick`,
`:onchange`, `:onsubmit`, and is a send of a declared command or an
options map:

```clojure
[:input {:onchange (:todo/rename! {:item ?todo :title .target.value})}]
[:form {:onsubmit {:assert (:todo/add! {:title .currentTarget.elements.title.value
                                        :at .timeStamp})
                   :prevent-default true}} …]
```

A field is a row variable, a value, or a path into the event from a
closed set. Any other path, a field the command does not declare, one
it declares left out, and a string under an `on…` key are refused where
the view is defined. `dialog_html::Command::send` and `Command::text`
write the command a `Fired` builds as the send a person would type, for
the keeper to check and stage.

What this changes for you:

- Opt in with `Analyzer::with_view_plans()`, and watch the plan with
  `Live::watch(plan.clone(), plan.given.clone())`. Without it nothing
  changes.
- `view::Event` and `dialog_html::Binding` carry `prevent_default` and
  `stop_propagation`, which the page applier honours.
- On the value path, a view's markup read as a value, a handler that
  reads its event or gives options binds nothing, and nothing says so.
  Read such a view through its plan.
- Limits: one repeat per view, a head of `{:html ?h}` alone, and no
  call that only filters.
- What a replica stores and syncs is unchanged.

Why: the agreed views were drawn whole on every change, which loses
focus and caret in what a person is typing into; and a handler could
not read what was typed. The maintainer decided the inline form on
2026-12-02.

### A rule names the durable memory layer of a typed name, `layer/memory`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

`({:name ?name} layer/memory ?layer)` binds `?layer` to `memory:<name>`
where `?name` is a name a durable layer can have: one path segment of
letters, digits, `.`, `_` and `-`, not empty and not starting with `.`.
Any other name, `../x`, `a/b`, `my list`, or the empty one, which is
Base's, is no row.

What this changes for you:

- A rule can create a layer whose name a person typed; the layered todo
  notebook does.
- What a replica stores and syncs is unchanged.

Why: a durable layer must be named `memory:<name>`, so an entity
`entity/from` derives, `id:…`, cannot be one; and a rule that declared a
layer under a name the stack refuses left a notebook that does not open
again.

'''
s = s[:start] + new + s[end:]
p.write_text(s)
