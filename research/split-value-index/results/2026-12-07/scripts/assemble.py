"""Write results/2026-12-07.md from the sitting's generated tables.
Usage: assemble.py OUT"""
import os, subprocess, sys

here = os.path.dirname(os.path.abspath(__file__))


def run(*args):
    return subprocess.run([sys.executable, '-I', *args], cwd=here, capture_output=True, text=True, check=True).stdout


read = run('report.py', 'runs/read')
charts = run('charts.py', 'runs/read', 'svg', '1000,10000')
commit = run('commit.py', 'runs/commit')
single = run('commit.py', 'runs/commit1')
append = run('commit.py', 'runs/append')
catalog = run('catalog.py', 'runs/catalog')
gate = '\n'.join(line.strip() for line in open(os.path.join(here, 'cmp-r0.txt')) if line.startswith('  '))
intro = open(os.path.join(here, 'intro.md')).read()
read = read.replace('#### ', '### ')

out = intro.format(read=read, charts=charts, commit=commit, single=single, append=append, catalog=catalog, gate=gate)
open(sys.argv[1], 'w').write(out)
