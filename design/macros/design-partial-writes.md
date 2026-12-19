# What an evaluation left out, said to its caller

**For:** the coordinating session, 2026-11-30. Read by it the same day, which chose (a) and asked for items 1 to 4 and tests T1 to T5. **Built, 2026-11-30**, on `feat/notation-poc`: tests `6982a29e2` (and `2d7a27b64`, a fix of the select test's own document), the change `152a26729`. The fixture is the quarantined pair, from the notation's own tests through public API. E1 and E2 are the engine's, with the rules worker. Not built: the `left-out:` select row.

**Given,** decided by the maintainer on 2026-11-26 (journal, "four answers of the maintainer's, relayed"; `design-pipeline.md`, What a query left out, item 1): "Write partial and report." A write whose read left a rule out is applied with the statements its read gave, and what the read left out is reported beside it. It is not refused. Today nothing reports it (`gaps.md` row 59), so a write can write fewer statements than its document says, and say nothing.

## What the engine gives a caller today

Facts, read at `feat/notation-poc` `faf2b2e29`:

- **The report.** Since #889 a one-shot query's `perform` returns `Answered`: the rows, and a `Report` beside them (`dialog-repository/src/report.rs`).
  - It is read with `Answered::report()` at any point, or with `Answered::try_report()`, which drains the rows and hands back both.
  - Its one entry kind is `Entry::RuleSkipped { rule, concludes, reason: RuleError }`, `#[non_exhaustive]`.
  - An entry is recorded once per rule (`Report::record` dedupes), while a concept's rules are assembled, before the first row that concept gives.
- **What is recorded.** Two causes, both in `QueryEnv`'s rule assembly:
  - a rule that does not compile here (`session.rs:2574`);
  - a rule program analysis quarantines (`session.rs:2176`).
- **Who records.** `QueryEnv::record` writes to the report only when the env was built `reporting` (`session.rs:1030-1035`). Only the two one-shot selects build one so: `SelectQuery::perform` (`session.rs:526-546`) and `TransactionSelectQuery::perform` (`transaction/query.rs:200-237`). Every other env comes from `QueryEnv::new` or `QueryEnv::over` with a fresh, unread `Report` (`session.rs:753`, `804`). By a count of the sites that build one outside tests, eleven: four in `subscription.rs`, one in `transaction/induce.rs`, four in `transaction/succession.rs`, one in `transaction/oracle.rs`, and `session.rs`'s own. So these evaluations leave rules out and report to nobody:
  - **A subscription.** All four of its evaluation sites build `QueryEnv::over` (`subscription.rs`). `Subscription::poll` returns a `Delta` and nothing else.
  - **Commit-time induction.** Its round view is `QueryEnv::over` (`transaction/induce.rs:332`). A commit returns its revision, and an inductive rule's body that reaches a skipped rule derives less, silently.

  - **The rest of a commit.** Succession, settled against derived candidates (`transaction/succession.rs`), and the commit's oracle (`transaction/oracle.rs`) read through non-reporting envs too. What each can reach of a skipped rule was not traced for this note.

  All of these are the engine's, not the notation's.

## Where the notation drops it

- **One-shot reads, one drop point.** Since S2 every one-shot read of the notation goes through `store::Read`: a write's premises, a query's rows, a select's queries and folds, and a view's layers. All four implementations (`store/repository.rs`) end in `.try_vec()`, which reads the rows and drops the `Report`. That is the one place a one-shot omission is lost.
- **Standing reads, nothing to drop.** `Live::standing` and `Live::watch` poll subscriptions, which carry no report (above).

## What an evaluation should return

1. **`Read::read` returns what it left out beside its rows.** Something like `Rows { rows, left_out: Vec<LeftOut> }`, in place of the bare `Vec`, read with `.try_report()` in each implementation. The notation cannot name `Entry` or `RuleError`: they are the repository's, and after S4 the notation does not depend on it. Two ways:
   - **(a)** `LeftOut` is the notation's own: `{ rule: Entity, concludes: Entity, reason: String }`, the implementation converting each `Entry`. A future `Entry` variant becomes a `LeftOut` with its debug text until the notation learns it.
   - **(b)** `Entry` and `RuleError` move to dialog-query, re-exported where they are, as `Delta` did. Whether `RuleError` can move without taking more of the repository with it is a hypothesis, unchecked.

   The agent's recommendation is (a): smaller, and the reason is shown as text anyway.
2. **A write reports, and is applied whole.** In `stage`, a write's read gives `Did::LeftOut(Vec<LeftOut>)` beside `Did::Read`. `DocumentReport` carries it per form, and `Applied` with it. The statements written are exactly those the rows gave, as today. Nothing is refused for an omission.
3. **An answer reports.** `FormAnswer` gains its `left_out`. One form runs several reads (its query, one per fold, one per layer of a view), so the form's entries are gathered and deduplicated by rule.
4. **A diagnostic, at the form, in the author's terms.** Each `LeftOut` of a form is a `Diagnostic` of severity warning, code `left-out`, at the form's span.
   - Its message names the concept or attribute the form read, not the `on:` entity. The compiler has that mapping when it lowers a form and keeps it nowhere today, so building this means keeping it on the compiled step. Until then the message names the entity.
   - This is what an Inspector document shows: a refusal is an error, and a document with one applies none of its writes (`ApplyError::Refused`, as today). A rule left out is a warning beside a write that was applied.
   - The two never meet in one rule: an omission is never a refusal, and a refusal is never downgraded to an omission.
5. **Standing reads need the engine first**, not built here and not decided here:
   - **E1.** A subscription's evaluation reports what it left out, per evaluation, so a rule that compiles later (after `upgrade_rules`, or under a newer release) stops being reported. A `Report` only grows, so it is not the report of a standing query as it is. `Watch::poll` then returns the omissions beside the `Delta`.
   - **E2.** A commit says what its induction, and its succession where it reads rules, left out. That is the soundness gap closest to the maintainer's decision: an inductive rule writes facts, and today it writes fewer with no word.

## Tests that would pin it

Each asserts with `matches!` on the variant and names the rule's entity.

- **The fixture they need.** A branch holding a rule this replica leaves out. Since #903 a transaction cannot write one that does not compile here.
  - Two candidates, each a hypothesis to try first: a rule pair that program analysis quarantines (a cycle through negation compiles, and is quarantined at assembly), or a rule body written by `Branch::commit`'s machinery path in a repository test.
  - If neither works from the notation's tests, the fixture is a dialog-repository helper.
- **T1, a write.** A write whose read reaches the left-out rule writes the statements the rest of its read gave. They are the rows a read without that rule gives, no fewer and no more. Its `DocumentReport` names the rule in a `Did::LeftOut`, and the commit lands.
- **T2, an answer.** A query, a select over two folds, and a view over two layers, each reaching the rule, each report it once for their form.
- **T3, a diagnostic.** The form carries one warning at its span, coded `left-out`. It is not an error, and `checked.refusals()` is empty.
- **T4, a refusal.** A document with a refusal and a left-out rule applies nothing, `ApplyError::Refused`, and writes nothing, the write beside it included.
- **T5, nothing left out.** A read that reaches no left-out rule reports nothing, on a branch, a stack and both transactions: no false omission.
- **Engine, with E1 and E2:**
  - **T6.** A subscription's poll reports the rule, and after the rule becomes compilable, a later poll does not.
  - **T7.** A commit whose induction reaches the rule reports it, and writes what the rest derived.

## Not decided here

- (a) or (b) for the type of what was left out.
- Whether E1 and E2 are one engine change or two, and whether they come before the notation's part or after.
- Whether an omission in a select's answer should also be a row the select can read, `(select … left-out: ?r)`, in place of only a diagnostic. Nobody has asked for it.
