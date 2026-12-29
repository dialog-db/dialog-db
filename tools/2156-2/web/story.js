// The story both targets play: [release, script]. The third part is closed and
// opened between each.
module.exports = [
  ['old', `vault
new a
rules a labels later alias
write a app.user/name user:ann Ann app.user/name user:bob Bob
write a app.out/label user:ann Edited
view a id:view alias
push a
new b
pull b
write b app.user/name user:cat Cat
show a
show b`],
  ['new', `needs a
show a
write a app.user/note user:ann early
push a
show a
migrate a
needs a
show a
head a
migrate a
head a
concept a alias
write a app.user/name user:dan Dan
push a
show a`],
  ['new', `needs b
pull b
needs b
migrate b
needs b
show b
push b
pull a
needs a
show a
show b`],
  ['old', `write a app.user/name user:eve Eve
show a`],
  ['new', `needs a
migrate a
needs a
show a
push a
pull b
needs b
show b`],
];
