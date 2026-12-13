p = "rust/dialog-notation/tests/conformance.rs"
s = open(p).read()
start = s.index("const UNKEYED_STEPS")
end = s.index("#[dialog_common::test]\nasync fn it_keeps_a_structure_with_no_key")
block = s[start:end]
block = block.replace('{:name "To do" :cards []}', '{:cards [] :name "To do"}')
block = block.replace('{:name "Done" :cards []}', '{:cards [] :name "Done"}')
block = block.replace('''{:name "To do"
                     :cards [{:title "Milk"''', '''{:name "To do"
                     :cards [{:title "Milk"''')
import re
# Rows of a repeat written as a record alone are read as its terms, kept
# in the order of their names.
block = re.sub(r'\{:name "To do"\n(\s+):cards \[\{:title "Milk"\n\s+:items (\[[^\]]*\])\n\s+:tags (\[[^\]]*\])\}\]\}',
               lambda m: '{:cards [{:items %s :tags %s :title "Milk"}]\n%s:name "To do"}' % (m.group(2), m.group(3), m.group(1)),
               block)
s = s[:start] + block + s[end:]
s = s.replace("""/// Each change to the unkeyed boards, and the value the rule means after:
/// two items of one card and two tags are each two rows, never their
/// product.""", """/// Each change to the unkeyed boards, and the value the rule means after:
/// two items of one card and two tags are each two rows, never their
/// product. A row written as a record alone, `(... {:name ?ln …})`, is
/// read as the repeat's terms, so its fields stand in the order of their
/// names.""")
open(p, "w").write(s)
print(block)
