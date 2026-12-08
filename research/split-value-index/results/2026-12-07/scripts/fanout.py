"""subscribe-fanout and subscribe-pulled at several sizes in both layouts:
allocation calls, retired instructions and the root's children (from
DIALOG_PERF_SHAPE), one process per run. Usage: fanout.py OUT scenario sizes runs
PERF_BIN names the perf binary: an absolute path (for example
$PWD/target/release/perf after `cargo build -p dialog-perf --release`),
or a name under $TMPDIR/split."""
import json, os, subprocess, sys
out, scenario, sizes, runs = sys.argv[1:5]
binary = os.path.join(os.environ.get('TMPDIR', '/tmp'), 'split', os.environ.get('PERF_BIN', 'perf-trace2'))
os.makedirs(out, exist_ok=True)
for size in sizes.split(','):
    for run in range(int(runs)):
        for variant, extra in (('main', {}), ('split', {'DIALOG_TREE_VALUE_ORDER': '1'})):
            path = os.path.join(out, f'{scenario}-n{size}-{variant}-r{run}.json')
            if os.path.exists(path):
                continue
            env = dict(os.environ, DIALOG_PERF_SHAPE='1', DIALOG_PERF_RETIRED='1', **extra)
            env.pop('DIALOG_TREE_VALUE_ORDER', None) if variant == 'main' else None
            p = subprocess.run([binary, 'run', scenario, '--size', size], env=env, capture_output=True, text=True)
            if p.returncode:
                print('FAILED', path, p.stderr[-1500:]); continue
            r = json.loads(p.stdout)
            shape = {l.split()[1]: int(l.split()[2]) for l in p.stderr.splitlines() if l.startswith('shape ')}
            r.update(variant=variant, shape=shape)
            json.dump(r, open(path, 'w'))
            print(scenario, size, variant, run, r['allocations']['alloc.calls'], r['counters'].get('retired.instructions'), shape.get('shape.level0.children'), flush=True)
