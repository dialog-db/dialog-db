p='rust/dialog-notation/tests/lists.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''/// rows of a subject only the rows read, whose value with no rows could
/// not be there. A rule written as a primitive form with a repeat in a
/// premise is refused where it is compiled. Two repeats side by side are
/// two parts of one shape, and rows that read a variable the view reads
/// outside the repeat are joined on it, each a shape kept.''','''/// two repeats side by side whose rows one premise reads, which would
/// join the two; and rows of a subject only the rows read, whose value
/// with no rows could not be there. A rule written as a primitive form
/// with a repeat in a premise is refused where it is compiled. Rows that
/// read a variable the view reads outside the repeat are joined on it,
/// and kept.''')
start=s.index('    let two = "(view (?list :list/view {:html ?view})')
end=s.index('    let other = "(view')
two=s[start:end]
s=s[:start]+s[end:]
rep('''    let inside = "(view''', two.rstrip('\n')+'\n    let inside = "(view')
rep('''    for (text, says) in [
        (inside,''','''    for (text, says) in [
        (two, "two repeats beside each other"),
        (inside,''')
rep('''    for (text, parts) in [(two, 3), (other, 2)] {''','''    for (text, parts) in [(other, 2)] {''')
open(p,'w').write(s)
