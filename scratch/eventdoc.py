from pathlib import Path

p = Path("design/views/event-bindings.md")
s = p.read_text()

start = s.index("### 1. Where the mapping is written")
end = s.index("### 2. What a path may read")
section1 = '''### 1. Where the mapping is written: inline, in the handler (decided)

**Decided by the maintainer, 2026-12-02**
(`thr_efgcrzvpyg/human.md`, 07:11 and 07:32), after both sketches were
put side by side:

- 07:11: "I think inline version reads better to me although I would
  not go with :on/edit :on/change and instead use whichever spelling
  hiccup uses. I don't like :post though if anything I'd call it
  :assert".
- 07:32: "I don't get why it has to be :on-click vs :onclick policy does
  not has to just refuse anything there but rather only support form we
  define."

So an author writes the handler where the event is, in the agreed
spelling:

```clojure
[:input {:onchange (:todo/rename! {:item ?todo :title .target.value})}]
[:form {:onsubmit {:assert (:todo/add! {:title .currentTarget.elements.title.value})
                   :prevent-default true}}
  [:input {:name "title"}] [:button "Add"]]
```

- **The event key** is spelled as HTML and hiccup spell it: `:onclick`,
  `:onchange`, `:onsubmit`, `:oninput`. Not `:on/click`, not
  `:on-click`. The policy refuses everything under an `on…` name but the
  form below: a string there (`:onclick "alert(1)"`) and any other value
  are refused where the view is defined.
- **The value** is a send of a declared command, `(:todo/rename! {…})`,
  or an options map whose command is under `:assert`, with
  `:prevent-default` and `:stop-propagation`, each `false` unless said.
- **A field's value** is one of:
  - a row variable, `?todo`, the row's value as it is when the event
    fires;
  - a literal, kept as its value;
  - a path into the event from the closed set (§2), `.target.value`. Any
    other path is refused at definition, naming the set.
- **Completeness** stays a check at definition (§3): the handler gives
  every field the command declares and no other.

**On the wire (§4)** nothing changes. A `Binding` carries the event's
kind, its options and its reads. The keeper builds the command from the
binding's row values and literals, and from the reads filled by
`Fired`. The page never sees the command.

The named declaration this section used to describe is stopped; see
[Alternatives](#alternatives).

'''
s = s[:start] + section1 + s[end:]

s = s.replace(
    "## Alternatives\n\n",
    '''## Alternatives

- **A named event declaration** (`(event (on/add-item display: :html
  type: "submit" prevent-default: true) (reads title: …))`, bound as
  `:on/add-item (todo/add list: ?l)`). This section recorded it as
  decided on the strength of "I think reusable events concepts make
  sense to me". It was not: the maintainer asked for both sketches and
  then chose the inline form (2026-12-02, 07:11 and 07:32, quoted in
  §1). **Stopped.** It may come back later, at most as a shorthand that
  expands to the inline form.
''',
    1,
)
s = s.replace(
    "The mapping's form is no longer among the alternatives: the maintainer decided it (§1).",
    "The mapping's form is decided (§1): the inline handler.",
)
left = s.index("## Left for the maintainer")
s = s[:left] + '''## Left for the maintainer

1. The keeper builds (recommended, and built) or the page builds, as
   tonk does.
2. The rulings above: kept ids, two refusals, where typing lives, the
   applier's form and its size budget, wire version 3.
'''
p.write_text(s)
