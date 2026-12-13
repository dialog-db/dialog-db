p = 'design/views/differential-subscriptions.md'
s = open(p).read()
for a, b in [
    ('''repeats, items and tags. A repeat's row written as a record alone,
`(... {:text ?it :done ?id})`, is read as the repeat's terms, so its
fields stand in the order of their names, `{:done … :text …}`.''',
     '''repeats, items and tags. A repeat's row is a value: written as a
record, `(... {:text ?it :done ?id})`, it keeps its fields in the order
written.'''),
    (':items [{:done false :text "2 L"}]', ':items [{:text "2 L" :done false}]'),
    ('{:done false :text "2 L"} :after nil)', '{:text "2 L" :done false} :after nil)'),
    ('{:done false :text "eggs"} :after i:1)', '{:text "eggs" :done false} :after i:1)'),
]:
    assert s.count(a) == 1, a
    s = s.replace(a, b)
open(p, 'w').write(s)
p = 'CHANGELOG.md'
s = open(p).read()
a = '''- `phase::compile` knows of no relation,'''
assert s.count(a) == 1
s = s.replace(a, '''- A repeat's row is a value: `(... {:text ?it :done ?id})` keeps its
  record's fields in the order written. A repeat holds its row alone;
  one written with terms, `(... text: ?it)`, is refused as `Malformed`.
''' + a)
open(p, 'w').write(s)
