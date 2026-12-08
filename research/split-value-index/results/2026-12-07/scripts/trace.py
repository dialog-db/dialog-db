"""Run one research scenario per (N, K, variant, extra settings), each in
its own process, alternating variants, and keep each report.
Usage: trace.py OUT scenario Ns Ks runs variants [SETTING=VALUE ...]
The extra settings go into the run's environment and its file name.
PERF_BIN names the perf binary: an absolute path (for example
$PWD/target/release/perf after `cargo build -p dialog-perf --release`),
or a name under $TMPDIR/split."""
import json, os, subprocess, sys, time

out, scenario, ns, ks, runs, variants = sys.argv[1:7]
extra = dict(arg.split('=', 1) for arg in sys.argv[7:])
tag = '-'.join(f'{k.replace("DIALOG_PERF_", "").lower()}{v}' for k, v in sorted(extra.items())) or 'plain'
binary = os.path.join(os.environ.get('TMPDIR', '/tmp'), 'split', os.environ.get('PERF_BIN', 'perf-trace'))
settings = {'main': {}, 'split': {'DIALOG_TREE_VALUE_ORDER': '1'}}
os.makedirs(out, exist_ok=True)
for n in ns.split(','):
    for k in ks.split(','):
        for run in range(int(runs)):
            for variant in variants.split(','):
                path = os.path.join(out, f'{scenario}-n{n}-k{k}-{variant}-{tag}-r{run}.json')
                if os.path.exists(path):
                    continue
                env = dict(os.environ, DIALOG_PERF_K=k, **settings[variant], **extra)
                started = time.time()
                proc = subprocess.run([binary, 'run', scenario, '--size', n], env=env, capture_output=True, text=True)
                if proc.returncode != 0:
                    print('FAILED', path, proc.stderr[-2000:], flush=True)
                    continue
                report = json.loads(proc.stdout)
                report.update(variant=variant, settings=extra, seconds=time.time() - started)
                with open(path, 'w') as f:
                    json.dump(report, f)
                print(f'{scenario} n={n} k={k} {variant} {tag} r{run}: {report["seconds"]:.1f}s', flush=True)
