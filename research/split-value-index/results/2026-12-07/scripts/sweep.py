"""Interleaved sweep of overlap-read / overlap-commit: for each (N, K), run
every variant in turn, `runs` times (A, B, A, B, ...). Writes one JSON per
run under OUT. Usage: sweep.py OUT scenario Ns Ks runs variants"""
import json, os, subprocess, sys, time
out, scenario, ns, ks, runs, variants = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]), sys.argv[6]
binary = os.path.join(os.environ['TMPDIR'], 'split', os.environ.get('PERF_BIN', 'perf-split'))
os.makedirs(out, exist_ok=True)
settings = {'main': {}, 'split': {'DIALOG_TREE_VALUE_ORDER': '1'}, 'old': {}}
for n in ns.split(','):
    for k in ks.split(','):
        for run in range(runs):
            for variant in variants.split(','):
                path = os.path.join(out, f'{scenario}-n{n}-k{k}-{variant}-r{run}.json')
                if os.path.exists(path):
                    continue
                env = dict(os.environ, DIALOG_PERF_K=k, **settings[variant])
                exe = os.path.join(os.environ['TMPDIR'], 'split', 'perf-main') if variant == 'old' else binary
                started = time.time()
                proc = subprocess.run([exe, 'run', scenario, '--size', n], env=env, capture_output=True, text=True)
                if proc.returncode != 0:
                    print('FAILED', path, proc.stderr[-2000:], flush=True)
                    continue
                report = json.loads(proc.stdout)
                report['variant'] = variant
                report['seconds'] = time.time() - started
                report['stderr'] = proc.stderr
                with open(path, 'w') as f:
                    json.dump(report, f)
                print(f'{scenario} n={n} k={k} {variant} r{run}: {report["seconds"]:.1f}s', flush=True)
