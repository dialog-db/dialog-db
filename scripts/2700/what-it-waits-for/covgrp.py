import sys,json,re
from size import load
F=load(sys.argv[2]); R=json.load(open(sys.argv[1])); al=lambda k:set.intersection(*[set(r[k]) for r in R]); a,d=al('ready'),al('drawn')
cl=lambda s:re.sub(r'\[[0-9a-f]{13,16}\]','',s); N={i:cl(F[i][1]) for i in d}
def g(t,p,I=d):
    L=[i for i in I if re.search(p,N[i])]; print('%-52s %5d fn %5d KB  (before ready %4d, after %4d)'%(t,len(L),sum(F[i][0] for i in L)/1000,sum(F[i][0] for i in L if i in a)/1000,sum(F[i][0] for i in L if i not in a)/1000)); return set(L)
g('dialog_notation anywhere in the name','dialog_notation')
first=lambda c:{i for i in d if (m:=re.search(r'([a-z][a-z_0-9]+)::',N[i])) and m.group(1)==c}
no=first('dialog_notation'); print('notation as the first crate',sum(F[i][0] for i in no)/1000)
import collections as C
m=C.Counter()
for i in no:
    x=re.search(r'dialog_notation::(\w+)(?:::(\w+))?',N[i]); m[x.group(1)+('::'+x.group(2) if x.group(1) in('phase','view') and x.group(2) else '')]+=F[i][0]
print('   ',[(k,v//1000) for k,v in m.most_common(18)])
g('FormulaQuery','FormulaQuery'); g('ResolverQuery','ResolverQuery'); g('reading (de) serde',r'serde|Deserializ|::decode|from_value|read_stamped'); g('  of these named with a rule/query type',r'(?=.*(serde|Deserial))(?=.*dialog_query)')
g('of 0.5: migration, moving, upgrade','tonk_migration|::moving::|migrate|upgrade'); g('sorts','slice::sort'); g('maps and sets','hashbrown|btree|BTree|HashMap'); g('drop_glue','drop_glue'); g('commit: induce, mint, write_instructions','induce|mint|write_instructions'); g('subscriptions','ubscription')
g('dialog_query::rule','^.{0,3}dialog_query::rule'); g('planner','dialog_query::planner')
print('big ones: KB in functions >20 KB',sum(F[i][0] for i in d if F[i][0]>20000)/1000,sum(F[i][0]>20000 for i in d))
