import sys,re,collections


def rd(f):
    o={};c=None
    for l in open(f):
        l=l.rstrip('\n')
        if l.startswith('## '): c=o[int(l[3:])]=[]
        elif c is not None and l and not l.startswith(('test ','test result')): c.append(l)
    return o
