S=/tmp/claude-0/s/470504024691/scratchpad; IFS='|' read L T <<<"$1"; o=$(mktemp -p $S)
ZZ_C=$L ZZ_T=$T valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*zz_measured*' --callgrind-out-file=$o $S/newbin zz_commit --nocapture --test-threads=1 > $o.log 2>&1
echo "$1|$(grep -o 'Collected : [0-9]*' $o.log | grep -o '[0-9]*$')|$(grep -o 'WROTE.*' $o.log)|$(python3 - $o <<'P'
import re,sys
names={};n=0;cur=None
for l in open(sys.argv[1]):
    if l.startswith('cfn='):
        m=re.match(r'cfn=\((\d+)\)(?: (.*))?',l); 
        if m[2]: names[m[1]]=m[2]
        cur=names.get(m[1],'')
    elif l.startswith('fn='):
        m=re.match(r'fn=\((\d+)\)(?: (.*))?',l)
        if m[2]: names[m[1]]=m[2]
    elif l.startswith('calls=') and re.match(r"(malloc|calloc|aligned_alloc|posix_memalign)(@|'|$)",cur or ''): n+=int(l[6:].split()[0])
print(n)
P
)"; rm -f $o $o.log
