//! The integration tests of this crate, one program: each file of `tests`
//! is a module of it.
//!
//! A program of its own for each file compiled its own copy of the engine:
//! 131 of them took most of each test job's time.
//!
//! - **To add a file**, name it below. One that is not named would never
//!   run, so [`it_names_every_file`] fails.
//! - **To run one file**, `cargo test -p dialog-notation --test suite view::`.
//! - `cargo nextest run`, which CI uses, gives each test a process of its
//!   own. Under `cargo test` the tests of all files share one.
//! - The `path` of each is what lets a file name its own modules
//!   (`support/session.rs`) from `tests`, as it did as a program.

// Each file names the helpers it uses as modules of its own, as it did as
// a program, so they are here once for each file that does.
#![allow(clippy::duplicate_mod)]

#[path = "absent_twice.rs"]
mod absent_twice;
#[path = "accepted.rs"]
mod accepted;
#[path = "answer_places.rs"]
mod answer_places;
#[path = "answer_shapes.rs"]
mod answer_shapes;
#[path = "answers.rs"]
mod answers;
#[path = "answers_kept.rs"]
mod answers_kept;
#[path = "any_as_stored.rs"]
mod any_as_stored;
#[path = "apply.rs"]
mod apply;
#[path = "assert_rule.rs"]
mod assert_rule;
#[path = "attribute_named_of.rs"]
mod attribute_named_of;
#[path = "blank_inputs.rs"]
mod blank_inputs;
#[path = "bound_field.rs"]
mod bound_field;
#[path = "channel_shorthand.rs"]
mod channel_shorthand;
#[path = "chat.rs"]
mod chat;
#[path = "chat_scale.rs"]
mod chat_scale;
#[path = "check_state.rs"]
mod check_state;
#[path = "claim_spelling.rs"]
mod claim_spelling;
#[path = "claim_takes.rs"]
mod claim_takes;
#[path = "claimed_names.rs"]
mod claimed_names;
#[path = "claimed_names_cost.rs"]
mod claimed_names_cost;
#[path = "closure.rs"]
mod closure;
#[path = "collection_member.rs"]
mod collection_member;
#[path = "collections.rs"]
mod collections;
#[path = "commands.rs"]
mod commands;
#[path = "computed_numbers.rs"]
mod computed_numbers;
#[path = "concept_layer.rs"]
mod concept_layer;
#[path = "conformance.rs"]
mod conformance;
#[path = "core_form.rs"]
mod core_form;
#[path = "core_writes.rs"]
mod core_writes;
#[path = "counts_in_layers.rs"]
mod counts_in_layers;
#[path = "cycle_beside_number.rs"]
mod cycle_beside_number;
#[path = "cycle_pick.rs"]
mod cycle_pick;
#[path = "cycle_trips.rs"]
mod cycle_trips;
#[path = "declared_names.rs"]
mod declared_names;
#[path = "deep_chain.rs"]
mod deep_chain;
#[path = "deep_keyed_chain.rs"]
mod deep_keyed_chain;
#[path = "default_layer.rs"]
mod default_layer;
#[path = "definition_built.rs"]
mod definition_built;
#[path = "definition_forms.rs"]
mod definition_forms;
#[path = "definition_layer.rs"]
mod definition_layer;
#[path = "definition_syntax.rs"]
mod definition_syntax;
#[path = "definition_types.rs"]
mod definition_types;
#[path = "derived_age.rs"]
mod derived_age;
#[path = "derived_layers.rs"]
mod derived_layers;
#[path = "descriptions.rs"]
mod descriptions;
#[path = "determined.rs"]
mod determined;
#[path = "display.rs"]
mod display;
#[path = "display_macro.rs"]
mod display_macro;
#[path = "distinct_spread.rs"]
mod distinct_spread;
#[path = "effect.rs"]
mod effect;
#[path = "effect_after_pull.rs"]
mod effect_after_pull;
#[path = "effect_ends.rs"]
mod effect_ends;
#[path = "effect_trigger.rs"]
mod effect_trigger;
#[path = "elected_shapes.rs"]
mod elected_shapes;
#[path = "election.rs"]
mod election;
#[path = "engine_rules.rs"]
mod engine_rules;
#[path = "equalities.rs"]
mod equalities;
#[path = "evaluation_trips.rs"]
mod evaluation_trips;
#[path = "every_problem.rs"]
mod every_problem;
#[path = "fallback_types.rs"]
mod fallback_types;
#[path = "fired_numbers.rs"]
mod fired_numbers;
#[path = "float_boundaries.rs"]
mod float_boundaries;
#[path = "float_class.rs"]
mod float_class;
#[path = "float_joins.rs"]
mod float_joins;
#[path = "float_members.rs"]
mod float_members;
#[path = "float_rereview.rs"]
mod float_rereview;
#[path = "float_ties.rs"]
mod float_ties;
#[path = "fold_beside_an_entry.rs"]
mod fold_beside_an_entry;
#[path = "folds_over_the_head.rs"]
mod folds_over_the_head;
#[path = "form_values.rs"]
mod form_values;
#[path = "forms.rs"]
mod forms;
#[path = "formula_names.rs"]
mod formula_names;
#[path = "fresh.rs"]
mod fresh;
#[path = "gaps.rs"]
mod gaps;
#[path = "gathered_keys.rs"]
mod gathered_keys;
#[path = "guarded_cases.rs"]
mod guarded_cases;
#[path = "guide_adapting.rs"]
mod guide_adapting;
#[path = "guide_channels.rs"]
mod guide_channels;
#[path = "guide_commands.rs"]
mod guide_commands;
#[path = "guide_converging.rs"]
mod guide_converging;
#[path = "guide_definitions.rs"]
mod guide_definitions;
#[path = "guide_layers.rs"]
mod guide_layers;
#[path = "guide_macros.rs"]
mod guide_macros;
#[path = "guide_model.rs"]
mod guide_model;
#[path = "guide_queries.rs"]
mod guide_queries;
#[path = "guide_sharing.rs"]
mod guide_sharing;
#[path = "guide_view.rs"]
mod guide_view;
#[path = "h2_review.rs"]
mod h2_review;
#[path = "handlers.rs"]
mod handlers;
#[path = "head_constants.rs"]
mod head_constants;
#[path = "head_fold_names.rs"]
mod head_fold_names;
#[path = "inert_rule.rs"]
mod inert_rule;
#[path = "inferred.rs"]
mod inferred;
#[path = "inherited.rs"]
mod inherited;
#[path = "inner_forms.rs"]
mod inner_forms;
#[path = "joined_reads.rs"]
mod joined_reads;
#[path = "kept_rule.rs"]
mod kept_rule;
#[path = "key_range_trips.rs"]
mod key_range_trips;
#[path = "key_ranges.rs"]
mod key_ranges;
#[path = "keyed.rs"]
mod keyed;
#[path = "keyed_chain_probes.rs"]
mod keyed_chain_probes;
#[path = "keyed_entries.rs"]
mod keyed_entries;
#[path = "keyed_read.rs"]
mod keyed_read;
#[path = "keyed_read_cycle.rs"]
mod keyed_read_cycle;
#[path = "laid_families.rs"]
mod laid_families;
#[path = "landed.rs"]
mod landed;
#[path = "landed_together.rs"]
mod landed_together;
#[path = "landed_words.rs"]
mod landed_words;
