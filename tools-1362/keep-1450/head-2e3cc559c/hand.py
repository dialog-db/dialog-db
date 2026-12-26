# hand.py : the hand cases, on each build; an entry a:1 stands at the keys c and d, a:2 at e
import os, re, subprocess
S = '/path/to/scratch'
K = S + '/keep-1450/kr'
FACTS = ('(assert (page:1 :z/title "T")) (assert (page:1 :z/log {"c" a:1})) (assert (page:1 :z/log {"d" a:1})) '
         '(assert (page:1 :z/log {"e" a:2})) (assert (a:1 :z/note "on")) (assert (a:2 :z/note "on")) '
         '(assert (a:1 :z/tag* "1x")) (assert (a:1 :z/by w:1)) (assert (a:2 :z/by w:1))')
HEAD = '(?p :z/title ?h) (?p :z/log {?k ?m}) '
VIEWS = '''(?view = [:main [:ul ... #{[:li ?k]}]])
(?m :z/note _) (?view = [:main [:ul ... #{[:li ?k]}]])
(unless (?m :z/hide _)) (?view = [:main [:ul ... #{[:li ?k]}]])
(?m :z/tag* ?t) (?view = [:main [:ul ... #{[:li ?k [:ol ... #{[:li ?t]}]]}]])
(?m :z/note _) (?m :z/tag* ?t) (?view = [:main [:ul ... #{[:li ?k [:ol ... #{[:li ?t]}]]}]])
(?m :z/note _) (?view = [:main (count ?k)])
(?m :z/note _) (?view = [:main [:ul ... {?k [:li ?k]}]])
(?m :z/by ?w) (?view = [:main [:ul ... #{[:li ?w [:ol ... #{[:li ?k]}]]}]])
(?m :z/by ?w) (?m :z/note _) (?view = [:main [:ul ... #{[:li ?w [:ol ... #{[:li ?k]}]]}]])
(?m :z/note _) (?view = [:main [:ul ... #{[:li ?k ?m]}]])'''.split('\n')


def ask(folder, cases, builds):
    os.makedirs(f'{K}/{folder}', exist_ok=True)
    names = []
    for i, (view, facts) in enumerate(cases):
        name = f'{K}/{folder}/{i:02}'
        open(name, 'w').write(view + '\n' + facts + '\n')
        names.append(name)
    said = {}
    for build in builds:
        subprocess.run(['bash', K + '/run.sh', 'zn-' + build, f'{folder}-{build}'] + names)
        page = ''
        for line in open(f'{K}/{folder}-{build}.out', errors='replace'):
            if line.startswith('  0'):
                page = re.sub('<!--.*?-->', '', line[line.index('<main'):]).strip()
            elif line.startswith('LIVE '):
                name = line.split()[1]
                said[name, build] = 'REFUSED ' + line[-160:].strip() if 'REFUSED' in line else page
                page = ''
    for (view, _), name in zip(cases, names):
        print(view.replace(HEAD, ''))
        for build in builds:
            print('   ', build, said.get((name, build)))


ask('twokeys', [(HEAD + v, FACTS) for v in VIEWS], ['base', 'c28', 'r1650'])
facts = open(S + '/keep-1450/cost/kdf.txt').read().strip()
print('kd.txt')
ask('kd', [(v, facts) for v in open(S + '/keep-1450/cost/kd.txt').read().strip().split('\n')], ['base', 'r1650'])
