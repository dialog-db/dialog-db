base = "rust/dialog-notation/tests/fixtures/"
path = base + "paged-query.clj"
with open(path) as f:
    text = f.read()
old_start = text.index("; A row in the window:")
new_tail = '''; The window's page: a place for each member of its list whose key is
; in the window, in key order, which says the member and the view that
; draws it. The renderer fills it.
(claim (:list/page {:html any}) :xyz.list/page)
(view (?w :list/page {:html ?page})
  (window ?w list: ?l from: ?lo to: ?hi)
  (list/item ?r list: ?l key: ?k view: ?v)
  (<= ?lo : ?k)
  (< ?k : ?hi)
  (?page = [:ol {:data-list ?l}
             (... [:list-row {:subject ?r :data-key ?k :data-view ?v}]
                  key: ?r by: ?k)]))
'''
text = text[:old_start] + new_tail
with open(path, "w") as f:
    f.write(text)

path = base + "paged-query-lists.clj"
with open(path) as f:
    text = f.read()
text = text.replace('''(query (todo/row ?t is: ?row)
  (todo ?t title: ?title)
  (view ?row [:li ?title]))''', '''(claim (:todo/row {:html any}) :xyz.todo/row)
(view (?t :todo/row {:html ?row})
  (todo ?t title: ?title)
  (?row = [:li ?title]))''')
text = text.replace('''(query (message/row ?m is: ?row)
  (message ?m at: ?at body: ?body)
  (view ?row [:p [:time ?at] " " ?body]))''', '''(claim (:message/row {:html any}) :xyz.message/row)
(view (?m :message/row {:html ?row})
  (message ?m at: ?at body: ?body)
  (?row = [:p [:time ?at] " " ?body]))''')
with open(path, "w") as f:
    f.write(text)
print("ok")
