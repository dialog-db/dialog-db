# A formula application reads like a concept read, and its required inputs are not said

**Phase: Designing.** Direction decided on 2026-12-01: approach C, a spelling the notation maps onto the engine's existing cells ([decision](formula-application/direction.md#decided)). To be built on the notation branch before 0.6.

## Description

A query or rule asks a formula, a constraint or a resolver as a premise, written `{"assert": <name>, "where": {<cell>: <term>, …}}`, the same shape as a concept read. Every formula, constraint and resolver the engine registers is listed, with its cells, rows and binding behaviour, in [the inventory](formula-application/inventory.md). From it:

- **The registry is closed:** 29 formulas plus `notation/read`, 8 constraints and 6 resolvers. Each premise has fixed, named cells.
- **Cell names vary by premise:**
  - math: `of`, `with`, `subtract`, `times`, `by`;
  - text: `first`, `second`, `text`, `pattern`;
  - boolean: `left`, `right`, `value`;
  - multi-output premises have named outputs and no `is`.
- **Required inputs:** a formula or resolver has cells that must be bound before it runs, while a concept has none. A rule whose body cannot bind them is refused when it compiles (`TypeError::RequiredBindings`).
- **One direction only:** no formula runs backwards; `==` is the one premise that binds in either direction.

What the maintainer has said, as relayed:
- in the notation, `(+ 2 with: 3 is: ?f)` is tedious;
- positional parameters are not wanted just for this;
- a formula or resolver application can be mistaken for a concept read.

## Problem

In the maintainer's words, relayed by the coordinating session:

1. A formula or resolver application should not be mistaken for a concept read, or else the difference should not matter.
2. Writing a formula by its named cells (`(+ 2 with: 3 is: ?f)`) is tedious, but positional parameters are not wanted just for this.
3. Formulas and resolvers have parameters that must be bound; concepts today do not.

Not yet refined into one paragraph.

## Approach

**C, as a spelling only.**
- **Bare parts are the call's `of`.** One bare part is that value; several are a tuple.
- **The result is always `is:`.** Everything else is named.
- **The notation maps tuple positions** onto the engine's existing cell names. No engine cell is renamed, and nothing stored changes.
- **The exception:** `=`, `!=`, `<`, `<=`, `>`, `>=` take two bare operands and no `is:`.
- **A nested call in value position supplies `is`:** `(= (+ 2 3) ?five)`.
- **An attribute read writes its value as `is:`.**

Binding-pattern modes (D) are not pursued now. A distinct form (E) is left open. The implementation decisions left open are in the [journal](formula-application/journal.md).
