p = 'CHANGELOG.md'
s = open(p).read()
start = s.index('### A stack sets aside a layer declaration it cannot build, and opens')
end = s.index('### An agreed view selected alone is kept incrementally')
block = s[start:end]
s = s[:start] + s[end:]
at = s.index('### A rule whose value holds repeats is kept as a shape')
s = s[:at] + block + s[at:]
open(p, 'w').write(s)
