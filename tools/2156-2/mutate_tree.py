"""The same switches in the search tree's reading ahead: 61 to 65.
   python3 mutate_tree.py <checkout>"""
import sys
p=sys.argv[1]+'/rust/dialog-search-tree/src/hitchhiker.rs'; s=open(p).read()
def sub(a,b):
    global s
    assert s.count(a)==1,(s.count(a),a); s=s.replace(a,b)
sub('Some(live) if deferred.len() > 1 => {','Some(live) if deferred.len() > 1 && !zz_out(61) => {')
sub('let existing = if held > limit {','let existing = if held > limit && !zz_out(62) {')
sub('        if seam_cut_dissolves::<D>(edge.hashed(), moved.hashed(), manifest) {\n            self.beside','        if !zz_out(63) && seam_cut_dissolves::<D>(edge.hashed(), moved.hashed(), manifest) {\n            self.beside')
sub('            if joined {\n                let emptied','            if joined && !zz_out(64) {\n                let emptied')
sub('        while low > 0 && forced(low) {','        while low > 0 && forced(low) && !zz_out(65) {')
s+='''
fn zz_out(at: u32) -> bool {
    std::env::var("ZZ_OUT").is_ok_and(|out| out == at.to_string())
}
'''
open(p,'w').write(s)
