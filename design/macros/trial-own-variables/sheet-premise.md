# Dialog notation: rules about syntax

Dialog is a database of facts. A fact is written `(subject :relation value)`,
for example `(todo:1 :todo/status :done)`. A name that starts with `?` is a
variable. `_` stands for any value and names nothing.

A rule derives facts: `(deduce head premise…)`. The head is one fact, and the
premises are facts that must hold:

```clj
(deduce (?t :app/flag true) (?t :todo/status :done))
```

A library can give a form a meaning by a rule about syntax. It is a `deduce`
whose premise reads a form by the relation `:syntax/form`, and whose head says
what the form expands to by the relation `:syntax/expansion*`. The pattern of
the form and the expansion are each written after a backtick. `?f` names the
form itself.

```clj
(deduce (?f :syntax/expansion* `(?t :todo/status :done))
  (?f :syntax/form `(app/done ?t)))
```

With this rule, `(deduce (?a :app/flag true) (app/done ?a))` means
`(deduce (?a :app/flag true) (?a :todo/status :done))`.

In a pattern, a variable takes the part of the form that stands at its place.
In an expansion, a variable that the pattern took is replaced by that part.

A test of a part is one more premise: `(keyword ?p)`, `(text ?p)` or
`(variable ?p)`. The rule matches only a form whose part passes the test:

```clj
(deduce (?f :syntax/expansion* `(?t :todo/priority ?p))
  (?f :syntax/form `(app/priority ?t ?p))
  (keyword ?p))
```

An expansion can be a whole rule, `(deduce head premise…)`, when the form
stands on its own and not as a premise of a rule.

A form that expands to several forms is written with its premises and its
conclusions in sets:

```clj
(deduce {:when   #{(?f :syntax/form `(app/active-author ?doc))
                   (:person syntax/fresh ?person)}
         :assert #{(?f :syntax/expansion* `(?doc :doc/author ?person))
                   (?f :syntax/expansion* `(?person :person/active true))}})
```

## Variables an expansion introduces

Every variable in an expansion must be bound by a premise. A variable that the
pattern did not take, like `?person` above, is bound by the premise
`(:hint syntax/fresh ?variable)`. The hint is a keyword that the variable is
named by. Each use of the rule gets a new variable for it, which never meets a
variable of the form that has the same name.

A rule whose expansion holds a variable that no premise binds is refused.

# Tasks

Write one rule about syntax for each task.

- T1. `(app/overdue ?t)` as a premise means the fact that the todo's
  `:todo/overdue` is `true`.
- T2. `(app/due-soon ?t)` as a premise means two facts: the todo has a
  `:todo/due` date, and that date's `:due/soon` is `true`. The author of the
  form does not name the date.
- T3. `(app/has-due ?t)` as a premise means that the todo has a `:todo/due`
  date, whatever the date is.
- T4. `(app/alias :app/name :person/name)`, standing on its own, defines a
  rule: anything that has a value for `:person/name` has the same value for
  `:app/name`. The two relations are parts of the form. Any two keywords may
  stand there.
- T5. `(app/tagged ?t :urgent)` as a premise means the fact that the todo's
  `:todo/tag` is `:urgent`. Any keyword may stand in place of `:urgent`. The
  rule must not match when a text such as `"urgent"` stands there.
- T6. `(app/commented ?t)` as a premise means that something is a comment on
  the todo: some entity has the todo as its `:comment/on` value.

# Answer

Write your answer with the Write tool to the file path you were given, in
exactly this format, with the rules only and no commentary:

```
### T1
(deduce …)
### T2
(deduce …)
```
