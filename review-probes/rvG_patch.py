p = '/Users/gozala/.bb/thread-storage/thr_efgcrzvpyg/probes/rvG_probes.rs'
s = open(p).read()
s = s.replace('(concept (?o :o/tags {:tags (distinct ?t)}) (?o :o/card {:title ?t :due (option ?d)}))"#;',
              '(concept (?o :o/tags {:tags (distinct ?t)}) (?o :o/title _) (?o :o/card {:title ?t :due (option ?d)}))"#;')
start = s.index('    let view = "(claim (:c/tagv')
end = s.index('    say(&mut nb, "cost view", view).await;')
s = s[:start] + '''    let view = "(view/html (?l :c/page [:section [:h1 ?n] [:ul ... #{[:li ?in [:p ... #{[:b ?tag]}]]}]])
                 (?l :c/name ?n) (?i :c/list ?l) (?i :c/name ?in) (?i :c/tag* ?tag))";
''' + s[end:]
s = s.replace('''(claim (:x/rec {:n natural}) :demo.x/rec)''', '''(claim (:x/rec {:n integer}) :demo.x/rec)''')
s += open('/Users/gozala/.bb/thread-storage/thr_efgcrzvpyg/probes/rvG_more.rs').read()
open(p, 'w').write(s)
