import random, collections, model
for name, opt in [('nothing', {'side'}), ('all of it', {'note','side','carry','crash'})]:
    rng = random.Random(99); bad = collections.Counter()
    for _ in range(25000):
        f = model.run(rng, opt, rng.randrange(15, 50))
        if f: bad[f[0]] += 1
    print(name, dict(bad), flush=True)
