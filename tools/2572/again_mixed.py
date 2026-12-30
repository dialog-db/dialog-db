from again import *
short=lambda l:[x.replace('Some(Some(','').replace('))','') for x in l]
def fresh2(): return fresh()
P='p/x e:1 '
for one,two,name in(('u2','tt','2,t'),('ta','u3','a,3'),('ee:9','tt','e,t')):
    print('==',name)
    for off in(True,False):
        tag='before' if off else '#2572'
        # written by 0.6, read and written on by an older one
        for oname,o in(('0.5.0',lambda d,s:old(d,s,'player50')),('0.5.1',old),('older 0.6',lambda d,s:new(d,[x for x in (['new b'] if not os.path.exists(d+'/b') else [])]+s,True))):
            d=fresh()
            r=new(d,['vault','new a',f'put a {P}{one}',f'put a {P}{two}',f'put a {P}{one}','push a','any a p/x'],off)
            r+=o(d,['pull b','any b p/x',f'put b {P}{two}','any b p/x','push b'])
            r+=new(d,['pull a','any a p/x',f'put a {P}{one}','any a p/x','push a'],off)
            r+=o(d,['pull b','any b p/x'])
            print(f'  {tag:7} a, then b on {oname:9}',*short(r),sep='\n       '); shutil.rmtree(d)
        # a store the older release made, opened by the new one
        for b in('player50','player51'):
            d=fresh()
            r=old(d,[f'put a {P}{one}',f'put a {P}{two}','push a'],b)+new(d,['any a p/x',f'put a {P}{one}','any a p/x','push a'],off)+old(d,['pull b','any b p/x'],b)
            print(f'  {tag:7} store of {b}',*short(r),sep='\n       '); shutil.rmtree(d)
