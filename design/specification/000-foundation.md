# 000 Foundation

- Status: draft
- Builds on: none
- Implementations: none
- Explored in: none

## Introduction

This specification is the foundation of the specifications of Dialog. It
sets the conventions that every specification follows, and the process by
which specifications change. Every later specification builds on it.

## Goals

- A reader of any specification knows what each requirement word means, and
  which statement to follow when two disagree.
- An implementer knows which specifications to read, in what order, and which
  text a given implementation was built against.
- Implementations of different ages work together where the specifications
  expect growth.

## Non-goals

- The design of any part of Dialog. Later specifications hold it.

## Requirement words

In a specification, the words must, must not, should, and may set
requirements, with the meanings that [RFC 2119] gives them. They are written in
lowercase, as the [WHATWG Infra Standard] writes them, and a specification uses
them where interoperation depends on the requirement.

- must: a conforming implementation does this.
- must not: a conforming implementation refrains from this.
- should: a conforming implementation does this, unless a reason in its
  situation outweighs it, and the implementers understand what they give up.
- may: an implementation chooses whether to do this. An implementation that
  leaves the option out still works with one that includes it, and the other
  way around.

Other sentences use can, will, and might. Examples and notes set no
requirements. The steps of an algorithm carry the requirement word that
introduces the algorithm, and must when no word introduces it.

## The order of precedence

Statements that add to each other all apply. When two statements of a
specification contradict each other, an implementer follows the one that
appears first in this list:

1. Formal definitions: grammars, schemas, and interface definitions such as
   WIT.
2. Contracts: definitions, and numbered invariants.
3. Rules stated in prose with a requirement word.
4. Algorithms. An algorithm shows one way to meet everything above, and any
   method with the same observable result conforms.
5. Conformance cases. A case that disagrees with the statements above is wrong.
6. Examples and notes, which set no requirements.

A contradiction is a defect, and the next revision of the specification fixes
it. A specification never overrides a specification it builds on. When the two
conflict, one of them changes, as the process below describes.

## Growth and unknown input

A specification names the places where it expects to grow. An implementation
that receives a field, a value, or a kind of message that it does not recognize
keeps it, and passes it on unchanged where it passes data on. Otherwise the
implementation sets it aside and reports it. A query can ask what was set aside
and why. The rest of the data keeps working as before.

A replica holds data that it did not write: what a peer synced, and what an
older or a newer release stored. That data never stops a replica from opening,
reading, committing or syncing. Input that breaks a rule of a specification
gets the response that the specification states for it. A specification
states that response twice when the two differ: once for a local writer, who
is refused where the author can act on it, and once for data a peer already
wrote, which is set aside and reported.

## How specifications change

- Each specification has a number in three digits and a title. A new
  specification takes the next free number when it first merges, as a draft. A
  number is never reused.
- Each specification has a status, which a person sets:
  - draft: the authors are still writing it, and any part of it can change.
  - proposed: the authors consider it complete and ask for review.
  - accepted: a person accepted it, and an implementation can rely on it.
  - declined: a person declined it, and it stays as a record.

  A draft moves to proposed or to declined. A proposed specification moves to
  accepted or to declined. Accepted and declined are final.
- A specification states the design as it stands. A change that provides more,
  requires less, or fixes a bug revises the text in place. A change that
  requires more, provides less, or gives a name a different meaning breaks the
  implementations that rely on the text. A person decides whether such a change
  re-imagines the specification in place, or adds a new specification beside it
  that replaces it. The index of specifications records each replacement.
- An implementation names the commit of each specification that it was built
  against.
- A specification builds on lower-numbered specifications, each at its own
  status or further along, and lists them under "Builds on".
- The corpus's `glossary.md` lists every term in use, with its meaning. A
  document that introduces or retires a term says so under a "Vocabulary"
  heading, and that heading keeps the history of the term.
- A specification is cited as "specification 007 (Key handles)" the first time,
  and "specification 007" after that.

## Security and privacy considerations

This specification sets conventions and defines terms. It adds no mechanism,
so it has no security or privacy considerations of its own.

## Conformance

This specification sets no requirement on an implementation by itself. A
reader can check that every later specification uses the requirement words as
this specification defines them, and that each one builds only on
specifications at its own status or further along.

## References

### Normative

- [RFC 2119], Key words for use in RFCs to Indicate Requirement Levels.

### Informative

- [WHATWG Infra Standard], section 2.1, Conformance.
- Rich Hickey, [Spec-ulation], on growing a specification without breaking
  the implementations that rely on it.

[RFC 2119]: https://www.rfc-editor.org/rfc/rfc2119
[WHATWG Infra Standard]: https://infra.spec.whatwg.org/#conformance
[Spec-ulation]: https://github.com/matthiasn/talk-transcripts/blob/master/Hickey_Rich/Spec_ulation.md
