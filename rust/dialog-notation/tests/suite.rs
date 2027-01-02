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
#[path = "added_on_each_device.rs"]
mod added_on_each_device;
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
#[path = "any_layer.rs"]
mod any_layer;
#[path = "any_number_heads.rs"]
mod any_number_heads;
#[path = "apply.rs"]
mod apply;
#[path = "asked_members.rs"]
mod asked_members;
#[path = "asked_of_a_cycle.rs"]
mod asked_of_a_cycle;
#[path = "assert_rule.rs"]
mod assert_rule;
#[path = "attribute_named_of.rs"]
mod attribute_named_of;
#[path = "begun_with_the_rarer.rs"]
mod begun_with_the_rarer;
#[path = "blank_inputs.rs"]
mod blank_inputs;
#[path = "bound_field.rs"]
mod bound_field;
#[path = "bypassed_records.rs"]
mod bypassed_records;
#[path = "channel_select.rs"]
mod channel_select;
#[path = "channel_shorthand.rs"]
mod channel_shorthand;
#[path = "chat.rs"]
mod chat;
#[path = "chat_scale.rs"]
mod chat_scale;
#[path = "check_state.rs"]
mod check_state;
#[path = "choices.rs"]
mod choices;
#[path = "claim_spelling.rs"]
mod claim_spelling;
#[path = "claim_takes.rs"]
mod claim_takes;
#[path = "claimed_names.rs"]
mod claimed_names;
#[path = "claimed_names_cost.rs"]
mod claimed_names_cost;
#[path = "closes_cycle.rs"]
mod closes_cycle;
#[path = "closure.rs"]
mod closure;
#[path = "collection_member.rs"]
mod collection_member;
#[path = "collections.rs"]
mod collections;
#[path = "commands.rs"]
mod commands;
#[path = "competing_values.rs"]
mod competing_values;
#[path = "computed_numbers.rs"]
mod computed_numbers;
#[path = "concept_layer.rs"]
mod concept_layer;
#[path = "concepts_of_two_types.rs"]
mod concepts_of_two_types;
#[path = "conformance.rs"]
mod conformance;
#[path = "core_form.rs"]
mod core_form;
#[path = "core_writes.rs"]
mod core_writes;
#[path = "count_used.rs"]
mod count_used;
#[path = "counts_in_layers.rs"]
mod counts_in_layers;
#[path = "counts_up.rs"]
mod counts_up;
#[path = "cycle_beside_number.rs"]
mod cycle_beside_number;
#[path = "cycle_pick.rs"]
mod cycle_pick;
#[path = "cycle_read_otherwise.rs"]
mod cycle_read_otherwise;
#[path = "cycle_trips.rs"]
mod cycle_trips;
#[path = "declared_names.rs"]
mod declared_names;
#[path = "deduce_declared.rs"]
mod deduce_declared;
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
#[path = "definition_lowered.rs"]
mod definition_lowered;
#[path = "definition_round.rs"]
mod definition_round;
#[path = "definition_syntax.rs"]
mod definition_syntax;
#[path = "definition_types.rs"]
mod definition_types;
#[path = "derived_age.rs"]
mod derived_age;
#[path = "derived_join_trips.rs"]
mod derived_join_trips;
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
#[path = "each_conclusion.rs"]
mod each_conclusion;
#[path = "effect.rs"]
mod effect;
#[path = "effect_after_pull.rs"]
mod effect_after_pull;
#[path = "effect_ends.rs"]
mod effect_ends;
#[path = "effect_trigger.rs"]
mod effect_trigger;
#[path = "elected_fields.rs"]
mod elected_fields;
#[path = "elected_shapes.rs"]
mod elected_shapes;
#[path = "election.rs"]
mod election;
#[path = "engine_rules.rs"]
mod engine_rules;
#[path = "entry_elections.rs"]
mod entry_elections;
#[path = "entry_loops.rs"]
mod entry_loops;
#[path = "entry_restated.rs"]
mod entry_restated;
#[path = "entry_trips.rs"]
mod entry_trips;
#[path = "equalities.rs"]
mod equalities;
#[path = "evaluation_trips.rs"]
mod evaluation_trips;
#[path = "every_problem.rs"]
mod every_problem;
#[path = "failed_frames.rs"]
mod failed_frames;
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
#[path = "follows_the_winner.rs"]
mod follows_the_winner;
#[path = "form_values.rs"]
mod form_values;
#[path = "forms.rs"]
mod forms;
#[path = "formula_arguments.rs"]
mod formula_arguments;
#[path = "formula_names.rs"]
mod formula_names;
#[path = "fresh.rs"]
mod fresh;
#[path = "gaps.rs"]
mod gaps;
#[path = "gathered_cycles.rs"]
mod gathered_cycles;
#[path = "gathered_keys.rs"]
mod gathered_keys;
#[path = "gathered_of_a_gathered.rs"]
mod gathered_of_a_gathered;
#[path = "gathers_one.rs"]
mod gathers_one;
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
#[path = "imported_library.rs"]
mod imported_library;
#[path = "induce_kept_edits.rs"]
mod induce_kept_edits;
#[path = "inert_rule.rs"]
mod inert_rule;
#[path = "inherited.rs"]
mod inherited;
#[path = "inner_forms.rs"]
mod inner_forms;
#[path = "joined_reads.rs"]
mod joined_reads;
mod kept_as_written;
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
#[path = "large_picked.rs"]
mod large_picked;
#[path = "last_installed_goes.rs"]
mod last_installed_goes;
#[path = "layer_after_commit.rs"]
mod layer_after_commit;
#[path = "layer_cardinality.rs"]
mod layer_cardinality;
#[path = "layered_todo.rs"]
mod layered_todo;
#[path = "layers.rs"]
mod layers;
#[path = "left_out.rs"]
mod left_out;
#[path = "legacy3_review_probes.rs"]
mod legacy3_review_probes;
#[path = "legacy4_neighbours.rs"]
mod legacy4_neighbours;
#[path = "legacy4_review_probes.rs"]
mod legacy4_review_probes;
#[path = "legacy5_neighbours.rs"]
mod legacy5_neighbours;
#[path = "legacy5_review_probes.rs"]
mod legacy5_review_probes;
#[path = "legacy6_one_type.rs"]
mod legacy6_one_type;
#[path = "legacy6_review.rs"]
mod legacy6_review;
#[path = "legacy7_review.rs"]
mod legacy7_review;
#[path = "legacy8_review.rs"]
mod legacy8_review;
#[path = "legacy9_review.rs"]
mod legacy9_review;
#[path = "legacy_rereview.rs"]
mod legacy_rereview;
#[path = "legacy_review.rs"]
mod legacy_review;
#[path = "levels.rs"]
mod levels;
#[path = "lines.rs"]
mod lines;
#[path = "list_by.rs"]
mod list_by;
#[path = "list_values.rs"]
mod list_values;
#[path = "listed_cases.rs"]
mod listed_cases;
#[path = "listings.rs"]
mod listings;
#[path = "lists.rs"]
mod lists;
#[path = "live.rs"]
mod live;
#[path = "live_entry_loops.rs"]
mod live_entry_loops;
#[path = "live_equal_rows.rs"]
mod live_equal_rows;
#[path = "live_in_layers.rs"]
mod live_in_layers;
#[path = "live_recursion_in_layers.rs"]
mod live_recursion_in_layers;
#[path = "lone_of_member.rs"]
mod lone_of_member;
#[path = "lower.rs"]
mod lower;
#[path = "made_numbers.rs"]
mod made_numbers;
#[path = "many_negated.rs"]
mod many_negated;
#[path = "match_bound.rs"]
mod match_bound;
#[path = "max_fields.rs"]
mod max_fields;
#[path = "member_election.rs"]
mod member_election;
#[path = "merge_order.rs"]
mod merge_order;
#[path = "missing_in_markup.rs"]
mod missing_in_markup;
#[path = "model.rs"]
mod model;
#[path = "mount.rs"]
mod mount;
#[path = "moving_reads.rs"]
mod moving_reads;
#[path = "mutual_concepts.rs"]
mod mutual_concepts;
#[path = "narrowing.rs"]
mod narrowing;
#[path = "natural_and_integer.rs"]
mod natural_and_integer;
#[path = "negated_patterns.rs"]
mod negated_patterns;
#[path = "never_holds.rs"]
mod never_holds;
#[path = "new_entry.rs"]
mod new_entry;
#[path = "newcomer.rs"]
mod newcomer;
#[path = "no_order.rs"]
mod no_order;
#[path = "node_chain.rs"]
mod node_chain;
#[path = "node_commands.rs"]
mod node_commands;
#[path = "not_accepted.rs"]
mod not_accepted;
#[path = "notation.rs"]
mod notation;
#[path = "nothing_counted.rs"]
mod nothing_counted;
#[path = "number_bounds.rs"]
mod number_bounds;
#[path = "number_grid.rs"]
mod number_grid;
#[path = "number_meet.rs"]
mod number_meet;
mod number_reads;
#[path = "number_verdicts.rs"]
mod number_verdicts;
#[path = "numbers.rs"]
mod numbers;
#[path = "numbers_apart.rs"]
mod numbers_apart;
#[path = "numbers_as_written.rs"]
mod numbers_as_written;
#[path = "older_reports.rs"]
mod older_reports;
#[path = "older_store.rs"]
mod older_store;
#[path = "one_answer.rs"]
mod one_answer;
#[path = "one_gathered_trips.rs"]
mod one_gathered_trips;
#[path = "one_identity.rs"]
mod one_identity;
#[path = "one_name.rs"]
mod one_name;
#[path = "one_rule.rs"]
mod one_rule;
#[path = "one_text.rs"]
mod one_text;
#[path = "one_written_one_stored.rs"]
mod one_written_one_stored;
#[path = "opened_again.rs"]
mod opened_again;
#[path = "option_select.rs"]
mod option_select;
#[path = "option_typed.rs"]
mod option_typed;
#[path = "optional.rs"]
mod optional;
#[path = "optional_claim.rs"]
mod optional_claim;
#[path = "optional_layer.rs"]
mod optional_layer;
#[path = "optional_layer_live.rs"]
mod optional_layer_live;
#[path = "optional_lists.rs"]
mod optional_lists;
#[path = "optional_reads.rs"]
mod optional_reads;
#[path = "optional_through_concept.rs"]
mod optional_through_concept;
#[path = "optional_two_types.rs"]
mod optional_two_types;
#[path = "optional_written.rs"]
mod optional_written;
#[path = "overlapping_claims.rs"]
mod overlapping_claims;
#[path = "own_name.rs"]
mod own_name;
#[path = "paged_query.rs"]
mod paged_query;
#[path = "pages.rs"]
mod pages;
#[path = "passing_rule.rs"]
mod passing_rule;
#[path = "pattern_equality.rs"]
mod pattern_equality;
#[path = "phases.rs"]
mod phases;
#[path = "pick_fits_its_claim.rs"]
mod pick_fits_its_claim;
#[path = "pick_of_one_value.rs"]
mod pick_of_one_value;
#[path = "picked_beside.rs"]
mod picked_beside;
#[path = "picked_trips.rs"]
mod picked_trips;
#[path = "places.rs"]
mod places;
#[path = "plain_is_one.rs"]
mod plain_is_one;
#[path = "plain_rule_under_a_view.rs"]
mod plain_rule_under_a_view;
#[path = "plan_order.rs"]
mod plan_order;
#[path = "policy.rs"]
mod policy;
#[path = "positional.rs"]
mod positional;
#[path = "positions.rs"]
mod positions;
#[path = "prelude_identities.rs"]
mod prelude_identities;
#[path = "premise_folds.rs"]
mod premise_folds;
#[path = "premise_layers.rs"]
mod premise_layers;
#[path = "premised.rs"]
mod premised;
mod primitive_writes;
#[path = "query.rs"]
mod query;
#[path = "query_rules.rs"]
mod query_rules;
#[path = "query_word.rs"]
mod query_word;
#[path = "quoted_symbols.rs"]
mod quoted_symbols;
#[path = "quotient.rs"]
mod quotient;
#[path = "ranked_choices.rs"]
mod ranked_choices;
#[path = "record_reads.rs"]
mod record_reads;
#[path = "record_trips.rs"]
mod record_trips;
#[path = "recursion_over_derived.rs"]
mod recursion_over_derived;
#[path = "recursive_retraction.rs"]
mod recursive_retraction;
#[path = "refreshed.rs"]
mod refreshed;
#[path = "refusal_codes.rs"]
mod refusal_codes;
#[path = "refusal_words.rs"]
mod refusal_words;
#[path = "refused_reads.rs"]
mod refused_reads;
#[path = "relations.rs"]
mod relations;
#[path = "required_member.rs"]
mod required_member;
#[path = "rereview_neighbours.rs"]
mod rereview_neighbours;
#[path = "reserved_names.rs"]
mod reserved_names;
#[path = "retract_derived.rs"]
mod retract_derived;
#[path = "retract_pattern.rs"]
mod retract_pattern;
#[path = "retract_rule.rs"]
mod retract_rule;
#[path = "review_port_a.rs"]
mod review_port_a;
#[path = "review_port_a_2.rs"]
mod review_port_a_2;
#[path = "review_port_a_3.rs"]
mod review_port_a_3;
#[path = "review_port_a_4.rs"]
mod review_port_a_4;
#[path = "review_port_a_5.rs"]
mod review_port_a_5;
#[path = "review_port_a_6.rs"]
mod review_port_a_6;
#[path = "revision_relations.rs"]
mod revision_relations;
#[path = "rewriting_rule.rs"]
mod rewriting_rule;
#[path = "round_trip.rs"]
mod round_trip;
#[path = "rule_identities.rs"]
mod rule_identities;
#[path = "rule_relations.rs"]
mod rule_relations;
#[path = "said_and_taken_back.rs"]
mod said_and_taken_back;
#[path = "said_of_definitions.rs"]
mod said_of_definitions;
#[path = "said_of_forms.rs"]
mod said_of_forms;
#[path = "saved_again.rs"]
mod saved_again;
#[path = "second_rule.rs"]
mod second_rule;
#[path = "select_heads.rs"]
mod select_heads;
#[path = "select_orders.rs"]
mod select_orders;
#[path = "select_trips.rs"]
mod select_trips;
#[path = "send.rs"]
mod send;
#[path = "set_after_dots.rs"]
mod set_after_dots;
#[path = "set_members.rs"]
mod set_members;
#[path = "set_pattern.rs"]
mod set_pattern;
#[path = "shaped.rs"]
mod shaped;
#[path = "shared_reads.rs"]
mod shared_reads;
#[path = "signature.rs"]
mod signature;
#[path = "sized.rs"]
mod sized;
#[path = "sized_conclusions.rs"]
mod sized_conclusions;
#[path = "sized_members.rs"]
mod sized_members;
#[path = "sized_numbers.rs"]
mod sized_numbers;
#[path = "star.rs"]
mod star;
#[path = "star_at_use.rs"]
mod star_at_use;
#[path = "store.rs"]
mod store;
#[path = "stored_constants.rs"]
mod stored_constants;
#[path = "stored_pick.rs"]
mod stored_pick;
#[path = "stored_shapes.rs"]
mod stored_shapes;
#[path = "supplied.rs"]
mod supplied;
#[path = "synced_views.rs"]
mod synced_views;
#[path = "syntax_approval.rs"]
mod syntax_approval;
#[path = "syntax_differential.rs"]
mod syntax_differential;
#[path = "syntax_either.rs"]
mod syntax_either;
#[path = "syntax_identity.rs"]
mod syntax_identity;
#[path = "syntax_keyed.rs"]
mod syntax_keyed;
#[path = "syntax_layer.rs"]
mod syntax_layer;
#[path = "syntax_names.rs"]
mod syntax_names;
#[path = "syntax_origin.rs"]
mod syntax_origin;
#[path = "syntax_rule_told.rs"]
mod syntax_rule_told;
#[path = "syntax_rules_engine.rs"]
mod syntax_rules_engine;
#[path = "syntax_rules_synced.rs"]
mod syntax_rules_synced;
#[path = "syntax_select.rs"]
mod syntax_select;
#[path = "syntax_set_meaning.rs"]
mod syntax_set_meaning;
#[path = "syntax_value_cost.rs"]
mod syntax_value_cost;
#[path = "text_suffix.rs"]
mod text_suffix;
#[path = "tied_constants.rs"]
mod tied_constants;
#[path = "tied_number_types.rs"]
mod tied_number_types;
#[path = "tied_shapes.rs"]
mod tied_shapes;
#[path = "ties_any_order.rs"]
mod ties_any_order;
#[path = "touched_rows.rs"]
mod touched_rows;
#[path = "transaction.rs"]
mod transaction;
#[path = "tree_reads.rs"]
mod tree_reads;
#[path = "tree_trips.rs"]
mod tree_trips;
#[path = "type_hole.rs"]
mod type_hole;
#[path = "typed_blanks.rs"]
mod typed_blanks;
#[path = "typed_constants.rs"]
mod typed_constants;
#[path = "typed_listings.rs"]
mod typed_listings;
#[path = "typed_numbers.rs"]
mod typed_numbers;
#[path = "undeclared_names.rs"]
mod undeclared_names;
#[path = "uninstall.rs"]
mod uninstall;
#[path = "unless_any_key.rs"]
mod unless_any_key;
#[path = "unless_beyond_floats.rs"]
mod unless_beyond_floats;
#[path = "unless_facts.rs"]
mod unless_facts;
#[path = "unless_missing.rs"]
mod unless_missing;
#[path = "unless_number_types.rs"]
mod unless_number_types;
#[path = "unless_parts.rs"]
mod unless_parts;
#[path = "unless_trips.rs"]
mod unless_trips;
#[path = "unplaced.rs"]
mod unplaced;
#[path = "view.rs"]
mod view;
#[path = "view_shapes.rs"]
mod view_shapes;
#[path = "views.rs"]
mod views;
#[path = "whole_record.rs"]
mod whole_record;
#[path = "whole_records.rs"]
mod whole_records;
#[path = "within.rs"]
mod within;
#[path = "writes.rs"]
mod writes;
#[path = "written_back.rs"]
mod written_back;
#[path = "written_constants.rs"]
mod written_constants;
#[path = "written_number_heads.rs"]
mod written_number_heads;
#[path = "written_number_trips.rs"]
mod written_number_trips;
#[path = "written_through.rs"]
mod written_through;
#[path = "written_types.rs"]
mod written_types;

/// Each file of `tests` is a module above.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_names_every_file() -> anyhow::Result<()> {
    // Read when the test runs: an archived test runs outside the
    // directory it was built in, and its runner says where.
    let tests = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("tests");
    let named: Vec<&str> = include_str!("suite.rs")
        .lines()
        .filter_map(|line| line.strip_prefix("mod ")?.strip_suffix(';'))
        .collect();
    let mut missing = Vec::new();
    for entry in std::fs::read_dir(tests)? {
        let path = entry?.path();
        let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
            continue;
        };
        if path.extension().is_some_and(|kind| kind == "rs")
            && name != "suite"
            && !named.contains(&name)
        {
            missing.push(name.to_string());
        }
    }
    assert!(
        missing.is_empty(),
        "name each in tests/suite.rs, or its tests never run: {missing:?}"
    );
    Ok(())
}
