import json
v=lambda n,k=None: {"?":{"name":n,**({"type":{"type":{k:{}}}} if k else {})}}
def rd(the,x,k,card="one",this="this"): return {"assert":{"the":{"symbol:":the},"cardinality":card},"where":{"of":v(this,"entity"),"is":v(x,k) if k else v(x)}}
F=lambda n,**c: {"assert":n,"where":{("of" if a=="of" else a):b for a,b in c.items()}}
def rule(out,when,card="many"): return {"deduce":{"with":{"v":{"the":out,"cardinality":card}}},"when":when}
R={
 'price':rule('o/price',[rd('x/n','n','uint'),rd('x/f','f','float'),F('math/product',of=v('n'),times=v('f'),**{'is':v('v')})]),
 'priceF':rule('o/pricef',[rd('x/n','n','float'),rd('x/f','f','float'),F('math/product',of=v('n'),times=v('f'),**{'is':v('v')})]),
 'three':rule('o/three',[rd('x/n','n','uint'),F('math/sum',of=1,**{'with':2,'is':v('s')}),F('math/product',of=v('s'),times=1.5,**{'is':v('v')})]),
 'len':rule('o/len',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('v')}),rd('x/n','m','uint')]),
 'lenint':rule('o/lenint',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('n')}),{"assert":"==","where":{"this":v('n'),"is":v('v')}},rd('x/n','m','int')]),
 'over':rule('o/over',[rd('o/price','p',None,'many'),F('math/sum',of=v('p'),**{'with':0,'is':v('v')})]),
 'overthree':rule('o/overthree',[rd('o/three','v',None,'many'),rd('x/n','n','uint')]),
 'cycP':rule('o/p',[rd('x/n','n','uint'),rd('x/f','f','float'),F('math/product',of=v('n'),times=v('f'),**{'is':v('v')})]),
 'cycP2':rule('o/p',[rd('o/q','v',None,'many')]),
 'cycQ':rule('o/q',[rd('o/p','v',None,'many')]),
 'cycQ2':rule('o/q',[rd('x/n','v','uint')]),
 'cycThree':rule('o/p',[rd('o/q','n','uint','many'),F('math/sum',of=1,**{'with':2,'is':v('s')}),F('math/product',of=v('s'),times=1.5,**{'is':v('v')})]),
 'notthree':dict(rule('o/not',[rd('x/n','v','uint')]),unless=[dict(rd('o/three','z',None,'many'),where={'of':v('this','entity'),'is':{'?':{}}})]),
 'plain':rule('o/plain',[rd('x/n','v','uint')]),
 'lenx':rule('o/lenx',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('n')}),F('math/product',of=v('n'),times=1.5,**{'is':v('v')})]),
 'lenxf':rule('o/lenxf',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('n')}),rd('x/n3','n','float'),F('math/product',of=v('n'),times=1.5,**{'is':v('v')})]),
 'lenneg':rule('o/lenneg',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('n')}),F('math/product',of=v('n'),times=-1,**{'is':v('v')})]),
 'lennegi':rule('o/lennegi',[rd('x/t','t','text'),F('text/length',of=v('t'),**{'is':v('n','int')}),F('math/product',of=v('n'),times=-1,**{'is':v('v')})]),
}
open('rules.txt','w').write(''.join(f'{k}\t{json.dumps(r)}\n' for k,r in R.items()))
