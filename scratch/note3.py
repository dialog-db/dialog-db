p = 'design/views/differential-subscriptions.md'
s = open(p).read()

def rep(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)

rep('''**A repeat's value is the ordered sequence of its rows**, in the order of
`by:`, else of identity.''', '''**A repeat's value is the ordered sequence of its rows**, in the order of
the key of the entry that introduces them, else of identity (§3.1).''')
rep('''order `by:` gives, and the equation above could not hold.''', '''order an entry's key gives, and the equation above could not hold.''')
rep('''**Identity and order are separate.** A row's identity is what makes it
distinct in the rule: the explicit key of a keyed repeat, or else every
variable the repeat ranges over. A row's position is an order value, the
`by:` of `(list ?row by: ?by)`, which the engine already folds. Today a
`RowKey` is both. Under this design a change of the order value alone is
a `Move` of the same row.''', '''**Identity and order are separate.** A row's identity is what makes it
distinct in the rule: the variables of its part that nothing above it
determines, natural and never written (§3.1). A row's position is an
order value, the key of the entry of a keyed collection or positional
relation that introduces it. A change of the order value alone is a
`Move` of the same row.''')
rep('''each naming its parent: `[{:id ?n :label ?l :parent ?p} …]`, with `key:
?n`. It is one level,''', '''each naming its parent: `[{:id ?n :label ?l :parent ?p} …]`, told apart
by `?n`. It is one level,''')
open(p, 'w').write(s)
