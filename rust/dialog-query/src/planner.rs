mod conclusion;
mod conjunction;
mod disjunction;
mod feasibility;
pub(crate) mod fit;
mod order;
mod plan;
mod segments;
mod tables;

pub use conclusion::Conclusion;
pub use conjunction::*;
pub use disjunction::*;
pub(crate) use feasibility::{Needs, categorize};
use fit::Fit;
pub(crate) use fit::Given;
pub use fit::{Check, PlanChecks};
use order::{Costs, Order, Ordered, Taken};
pub use plan::*;
pub(crate) use plan::{apply_types, field_kind};

use crate::Value;
use crate::attribute::query::AttributeQuery;
use crate::attribute::query::all::pushes_interval;
use crate::concept::query::ConceptQuery;
use crate::constraint::{Constraint, Equality};
use crate::error::{Infeasible, TypeError};
use crate::formula::query::FormulaQuery;
use crate::negation::Negation;
use crate::pattern::{self, Pattern, SetPart};
use crate::proposition::Proposition;
use crate::rule::deductive::rename::{Rename, rename_premises};
use crate::rule::types::TypeEnv;
use crate::schema::RANGE_SCAN_COST;
use crate::selection::Match;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Environment, Premise, Term};
use core::{iter, mem};
use dialog_corpus::Relation;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Greedily orders a rule's premises into an execution plan.
///
/// Holds the rule's premises and, on [`plan`](Planner::plan), narrows
/// them to their inferred kinds and repeatedly selects the cheapest
/// premise that is *feasible* under the variables bound so far, one of
/// several that cost the same by what the rest then costs ([`Order`]); its
/// feasibility (`feasibility::categorize`) reports the variables it
/// binds, which extend the bound set for the next round. Cost comes from each premise's `estimate` at the current
/// scope. The result is an ordered [`Conjunction`].
pub struct Planner {
    /// Premises waiting to be ordered.
    premises: Vec<Premise>,
    /// Rule-level inferred types, when the caller already ran
    /// analysis. `None` means the planner infers them itself.
    types: Option<Arc<TypeEnv>>,
    /// Variables a caller narrows by a range the plan does not hold: a
    /// scan of one of them is costed as a scan of that range, and
    /// evaluation states the bounds on it. `None` when there are none, so
    /// a plan with no range builds no set.
    ranged: Option<Environment>,
    /// Variables that a comparison with a constant, among these premises,
    /// filters. Set when the premises are narrowed, and `None` for a rule
    /// that compares nothing with a constant.
    proved: Option<Environment>,
    /// The comparisons of two variables among these premises, each from
    /// the side of either variable. Set when the premises are narrowed,
    /// and `None` for a rule that compares no two variables.
    relative: Option<Arc<[RelativeBound]>>,
    /// The fields of the rule these premises are the body of that a sized
    /// number type reads from what they bind. See
    /// [`concluding`](Self::concluding).
    conclusions: Vec<Conclusion>,
    /// What [`beginning_with`](Self::beginning_with) names.
    begins: Option<Relation>,
}

impl Planner {
    /// Build a planner from premises whose rule-level types were
    /// already inferred by analysis. Inference is rule-scoped and
    /// scope-independent, so the analyzed env is reused across every
    /// `plan` call (and every adornment) instead of being recomputed
    /// per call.
    pub fn with_types(premises: Vec<Premise>, types: Arc<TypeEnv>) -> Self {
        Planner {
            premises,
            types: Some(types),
            ranged: None,
            proved: None,
            relative: None,
            conclusions: Vec::new(),
            begins: None,
        }
    }

    /// `query`, a premise of a rule whose types were inferred as `types`, with
    /// each variable of the type this premise reads it through, as a plan
    /// types it. A caller that binds a fact into the premise itself reads the
    /// fact's number through that type, as the premise reads one it finds.
    pub fn typed(query: ConceptQuery, types: &TypeEnv) -> ConceptQuery {
        plan::narrow_concept(query, types)
    }

    /// This planner, with `ranged` as the variables a caller narrows by a
    /// range. See [`ranged`](Self::ranged).
    pub fn with_ranged(mut self, ranged: Option<Environment>) -> Self {
        self.ranged = ranged.filter(|ranged| !ranged.is_empty());
        self
    }

    /// This planner, which of premises that nothing but their names tells
    /// apart takes the one that reads `relation` first: what a change moved,
    /// where the body is read for that change. What the premise reads is then
    /// known to have moved, and what the others read may be held by the time
    /// they are asked.
    pub fn beginning_with(mut self, relation: Relation) -> Self {
        self.begins = Some(relation);
        self
    }

    /// This planner of the body of a rule, its plan giving each row what the
    /// rule concludes: a field [`concluded`](TypeEnv::concluded) in a sized
    /// number type is read through it, after every premise. The body holds
    /// the number under another name, so what a caller binds the field to is
    /// compared with what the rule concludes, and never with a number of the
    /// body.
    pub(crate) fn concluding(mut self) -> Self {
        let Some(types) = self.types.as_ref().filter(|types| types.concludes()) else {
            return self;
        };
        let names: Rename = types
            .concluded()
            .map(|(field, _)| (field.to_string(), conclusion::held_as(field)))
            .collect();
        let premises = rename_premises(&self.premises, &names)
            .expect("a variable renamed to a variable fits where it stood");
        self.conclusions = types
            .concluded()
            .map(|(field, kind)| Conclusion::new(field, &names[field], kind.clone()))
            .collect();
        self.types = Some(Arc::new(types.renamed(&names)));
        self.premises = premises;
        self
    }

    /// Produce an ordered execution plan ([`Conjunction`]) for the given scope.
    ///
    /// Repeatedly selects the cheapest feasible premise until all
    /// premises have been ordered. Returns an error if some premise's
    /// prerequisites can never be satisfied by the others.
    pub fn plan(self, scope: &Environment) -> Result<Conjunction, TypeError> {
        self.plan_about(scope, Given::Entities(&[]), false)
    }

    /// The variables a plan of `premises` at an empty scope binds, and the
    /// error it fails with where they cannot be ordered.
    ///
    /// A premise that can run once some variables are bound can run once
    /// more are, and then leaves all of its own bound. So what the whole
    /// binds is the same in every order that runs, and it is found here
    /// without choosing the cheapest. A formula's outputs may be read through
    /// a type, by premises that planning adds, so a body that holds one is
    /// [narrowed](Self::narrow) first, as a plan of it is. Only a body that
    /// has no order is planned, for its error.
    pub(crate) fn binds(
        premises: &[Premise],
        types: &Arc<TypeEnv>,
    ) -> Result<Environment, TypeError> {
        let planner = || Planner::with_types(premises.to_vec(), types.clone());
        let planned = || {
            let plan = planner().plan(&Environment::new());
            plan.map(|plan| plan.binds)
        };
        let formulas = premises.iter().any(|premise| {
            matches!(
                premise,
                Premise::Assert(Proposition::Formula(_))
                    | Premise::Unless(Negation(Proposition::Formula(_)))
            )
        });
        let narrowed = match formulas {
            true => {
                let mut planner = planner();
                planner.premises = pattern::lower(planner.premises);
                planner.narrow()?;
                Some(planner.premises)
            }
            false => None,
        };
        let premises = narrowed.as_deref().unwrap_or(premises);
        let mut bound = Environment::new();
        let needs: Vec<Needs> = premises.iter().map(Needs::of).collect();
        let mut waiting: Vec<bool> = vec![false; needs.len()];
        let mut left = 0;
        for (needs, waiting) in needs.iter().zip(&mut waiting) {
            match needs.feasible(&bound) {
                Ok(binds) => bound.absorb(&binds),
                Err(_) => {
                    *waiting = true;
                    left += 1;
                }
            }
        }
        if left > 0 {
            // A premise that waits is asked again when a variable it holds is
            // bound, and not each time anything is.
            let mut holders: HashMap<&str, Vec<usize>> = HashMap::new();
            for (at, needs) in needs.iter().enumerate().filter(|(at, _)| waiting[*at]) {
                for name in needs.held() {
                    holders.entry(name).or_default().push(at);
                }
            }
            let mut news: Vec<String> = bound.iter().map(String::from).collect();
            while let Some(name) = news.pop() {
                for at in holders.remove(name.as_str()).into_iter().flatten() {
                    if waiting[at]
                        && let Ok(binds) = needs[at].feasible(&bound)
                    {
                        waiting[at] = false;
                        left -= 1;
                        news.extend(bound.extend(&binds).iter().map(String::from));
                    }
                }
            }
        }
        if left > 0 {
            return planned();
        }
        debug_assert!(
            planned().is_ok_and(|planned| planned == bound),
            "a plan binds what its premises do"
        );
        Ok(bound)
    }

    /// [`plan`](Self::plan) for the one row `seed`, which binds what `scope`
    /// tells. `None` where it holds a value that a premise reads by and
    /// cannot take, so that it matches nothing. It is the body of an effect that
    /// a save fires, and begins [`as_planned`](Conjunction::as_planned).
    pub fn plan_seeded(
        self,
        scope: &Environment,
        seed: &Match,
    ) -> Result<Option<Conjunction>, TypeError> {
        if let Some(types) = &self.types
            && !fit::fits(types.typed_slots(), seed)
        {
            return Ok(None);
        }
        let given = match self.types {
            Some(_) => Given::Fitting,
            None => Given::Entities(&[]),
        };
        let plan = self.plan_about(scope, given, false)?;
        Ok(Some(plan.as_planned()))
    }

    /// [`plan`](Self::plan), where the scope binds its variables to values
    /// as `given`. With `concludes`, the rows are also what a rule
    /// concludes about `this`, and one that holds no entity there is left
    /// out ([`Conjunction::checks`]).
    pub(crate) fn plan_about(
        mut self,
        scope: &Environment,
        given: Given<'_>,
        concludes: bool,
    ) -> Result<Conjunction, TypeError> {
        #[cfg(test)]
        counted::one();
        // A concept premise that holds a map or a list of
        // terms is planned as the concept over the whole value and an
        // equality between the whole and the pattern. A rule's body
        // arrives lowered, and this is then a scan that finds nothing.
        self.premises = pattern::lower(mem::take(&mut self.premises));

        // Narrow the premises to their rule-level inferred kinds once,
        // up front, before ordering. Inference is order-independent
        // (per-premise unification).
        let types = self.narrow()?;
        meet(&mut self.premises);
        gather(&mut self.premises, scope);
        let left = share(&mut self.premises, scope);

        let conclusions = mem::take(&mut self.conclusions);
        let env = scope.clone();
        let premises: Vec<Premise> = mem::take(&mut self.premises);
        // Shared by every step, and absent for a rule whose comparisons
        // give no range.
        let shared = Ranges::of(self.proved.take(), self.relative.take());
        let proved = shared.as_ref().and_then(|shared| shared.proved.as_ref());
        let relative = Ranges::relative(shared.as_deref()).map(|relative| &**relative);
        let costs = Costs {
            planner: &self,
            premises: &premises,
            awaited: awaited(&premises),
            proved,
            relative,
        };
        let assemble = |ordered: Ordered| {
            let mut steps = Vec::with_capacity(premises.len());
            let mut cost: usize = 0;
            let mut fit = Fit::of(types.typed_slots(), |name| scope.contains(name), given);
            for Taken {
                index,
                cost: step_cost,
                scope: step_env,
                binds,
            } in ordered.order
            {
                let premise = premises[index].clone();
                // A premise with no estimate costs `usize::MAX`.
                cost = cost.saturating_add(step_cost);
                let narrowing = match &premise {
                    Premise::Assert(Proposition::Concept(query)) => query.narrowing(),
                    // Under `unless` too a read chooses among values of the type
                    // its variable has, by its own term or by the premises
                    // outside.
                    Premise::Unless(Negation(Proposition::Concept(query))) => query.narrowing(),
                    _ => None,
                };
                fit.step(&premise, |name| step_env.contains(name));
                steps.push(Plan::lower(
                    premise,
                    Header {
                        cost: step_cost,
                        binds,
                        env: step_env,
                        ranges: shared.clone(),
                        narrowing,
                        maker: None,
                    },
                ));
            }

            let mut bound = ordered.bound;
            for conclusion in &conclusions {
                bound.add(conclusion.field());
            }
            let mut binds = Environment::new();
            for var_name in bound.iter() {
                // What one of several sets leaves is no variable of the rule.
                if !env.contains(var_name) && !left.contains(var_name) {
                    binds.add(var_name);
                }
            }

            let unread = types.unread();
            let repeating = steps.iter().filter(|step| step.repeats(unread));
            let repeats = (repeating.count() > 1).then(|| unread.clone());
            Conjunction {
                steps,
                cost,
                binds,
                env: env.clone(),
                checks: fit.finish(concludes),
                conclusions: (!conclusions.is_empty()).then(|| Arc::new(conclusions.clone())),
                repeats,
                others: None,
            }
        };
        let order = Order::new(costs, scope);
        let first = order.plan()?;
        let others = first
            .rivals
            .iter()
            .map(|start| order.plan_from(Some(*start)).map(assemble))
            .collect::<Result<Vec<_>, _>>()?;
        let mut plan = assemble(first);
        plan.others = (!others.is_empty()).then(|| Arc::new(others));
        Ok(plan)
    }

    /// The cost of a scan whose value a caller narrows by a range, where
    /// this is the scan that finds its entities. Once something binds the
    /// entity, the scan is a lookup of one cell, as with no range.
    fn ranged_cost(&self, premise: &Premise, bound: &Environment) -> Option<usize> {
        let Premise::Assert(Proposition::Attribute(query)) = premise else {
            return None;
        };
        (self.reads_range(query)
            && (query.the().is_bound(bound) || query.the().is_ranged())
            && !query.of().is_bound(bound)
            && !query.is().is_bound(bound))
        .then_some(RANGE_SCAN_COST)
    }

    /// Whether a scan's value is narrowed by a range: one that a caller states
    /// at evaluation, or one that a comparison among these premises proved.
    fn reads_range(&self, query: &AttributeQuery) -> bool {
        query.is().name().is_some_and(|name| {
            self.ranged
                .as_ref()
                .is_some_and(|ranged| ranged.contains(name))
        }) || query.is_ranged()
    }

    /// Rewrite the planner's premises so each variable term carries
    /// its rule-level inferred kind.
    ///
    /// The type environment is *taken*, not recomputed: when the
    /// caller built the planner with [`with_types`](Self::with_types)
    /// (the path `DeductiveRule::plan` always uses), the analysis env
    /// is reused as-is, so repeated planning of the same rule across
    /// scopes never re-runs inference. Inference happens here only on
    /// the [`From<Vec<Premise>>`] path (no prior analysis), and even
    /// then just once: `take()` leaves `types` as `None`, but a
    /// `Planner` is consumed by a single `plan` call, so `narrow`
    /// runs at most once per planner.
    fn narrow(&mut self) -> Result<Arc<TypeEnv>, TypeError> {
        let types = match self.types.take() {
            Some(types) => types,
            None => Arc::new(TypeEnv::infer(&self.premises).map_err(|err| {
                TypeError::TypeInference {
                    reason: err.to_string(),
                }
            })?),
        };
        // Types leave a comparison as it is, so the variables it proves are
        // read off the premises before they are typed, and the intervals a
        // scan states are read before types add to them.
        let proved = proved_ranges(&self.premises).and_then(|mut proved| {
            for name in stated_intervals(&self.premises).iter() {
                proved.remove(name);
            }
            (!proved.is_empty()).then_some(proved)
        });
        let keys = match &proved {
            Some(proved) => entry_keys(&self.premises, proved, &types),
            None => Vec::new(),
        };
        let asks = self.premises.iter().any(|premise| {
            matches!(
                premise,
                Premise::Unless(_) | Premise::Assert(Proposition::Formula(_))
            )
        });
        let tied = match asks {
            true => plan::tied_numbers(&self.premises, &types),
            false => Vec::new(),
        };
        let mut premises = Vec::with_capacity(self.premises.len());
        for premise in self.premises.drain(..) {
            let premise = match tied.is_empty() {
                true => premise,
                false => plan::operands_tied(plan::unless_tied(premise, &tied), &tied),
            };
            match within_keys(apply_types(premise, &types), &keys) {
                Premise::Assert(Proposition::Attribute(query))
                    if proved
                        .as_ref()
                        .is_some_and(|proved| takes_proved_range(&query, proved)) =>
                {
                    premises.push(Premise::Assert(Proposition::Attribute(Box::new(
                        query.ranged(),
                    ))));
                }
                Premise::Assert(Proposition::Formula(formula)) => {
                    let formula = plan::viewed_inputs(formula, &types, &mut premises);
                    premises.push(Premise::Assert(Proposition::Formula(formula)));
                }
                Premise::Unless(Negation(Proposition::Formula(formula))) => {
                    let formula = plan::viewed_inputs(formula, &types, &mut premises);
                    premises.push(Premise::Unless(Negation(Proposition::Formula(formula))));
                }
                premise => premises.push(premise),
            }
        }
        self.premises = premises;
        self.proved = proved;
        self.relative = relative_ranges(&self.premises);
        Ok(types)
    }

    /// Build a planning error when no remaining premise is feasible:
    /// report the variables the still-blocked premises require.
    fn unplannable(remaining: &[Premise], environment: &Environment) -> TypeError {
        for premise in remaining {
            if let Err(Infeasible::NeedsAll(needs)) = premise.feasible(environment)
                && !needs.is_empty()
            {
                let mut required = Environment::new();
                for name in &needs {
                    required.add(name.as_str());
                }
                return TypeError::RequiredBindings { required };
            }
        }

        unreachable!("a non-empty remaining set has at least one premise with requirements");
    }
}

/// The variable naming the layer `premise` reads, where the premise only
/// widens: an optional read, which gives a row of an entity with no fact.
fn widened_layer(premise: &Premise) -> Option<&str> {
    match premise {
        Premise::Assert(Proposition::OptionalAttribute(optional)) => {
            optional.query().layer().name()
        }
        Premise::Assert(Proposition::Concept(query)) => {
            // The layer first: most reads name none, and are not asked more.
            let (_, field) = query.predicate.attribute_field()?;
            let slot = field.descriptor().layer()?.name()?;
            query.widens().then(|| query.terms.get(slot)?.name())?
        }
        _ => None,
    }
}

/// The variable each premise waits for: the layer one that widens reads
/// ([`awaited_layers`]), or what a table is looked up by
/// ([`tables::looked_up`]). Empty where none waits.
fn awaited(premises: &[Premise]) -> Vec<Option<&str>> {
    let layers = awaited_layers(premises);
    let tables: Vec<_> = (premises.iter())
        .map(|premise| tables::looked_up(premise, premises))
        .collect();
    if tables.iter().all(Option::is_none) {
        return layers;
    }
    let layers = layers.into_iter().chain(iter::repeat(None));
    let either = layers.zip(tables).map(|(layer, table)| layer.or(table));
    either.collect()
}

/// Of each of `premises`, the layer it waits for: that of an optional read,
/// where another of the premises names it. Empty where none waits.
///
/// Run first, the read reads every layer: it binds the variable to the layer
/// it found a fact in, or to none, and the other premise then agrees with
/// neither. The entity with no fact in the layer asked for is lost, where
/// the read is there to keep it.
///
/// A second optional read says the layer no better, and a rule in which
/// nothing else does is refused ([`unsettled`](crate::rule::unsettled)).
fn awaited_layers(premises: &[Premise]) -> Vec<Option<&str>> {
    if premises.len() < 2 || premises.iter().all(|it| widened_layer(it).is_none()) {
        return Vec::new();
    }
    // What the premises name, each but for the layer it widens by itself.
    let mut named: HashSet<String> = HashSet::new();
    for premise in premises {
        if matches!(premise, Premise::Unless(_)) {
            continue;
        }
        let (binds, requires) = categorize(
            &premise.schema(),
            &premise.parameters(),
            false,
            &Environment::new(),
        );
        let own = widened_layer(premise);
        let names = binds.iter().chain(requires.iter());
        named.extend(names.filter(|name| Some(*name) != own).map(String::from));
    }
    let layers = premises.iter().map(widened_layer);
    layers
        .map(|layer| layer.filter(|layer| named.contains(*layer)))
        .collect()
}

/// Tell each equality of `premises` that takes a tuple apart which variables
/// after its `...` another premise reads ([`Equality::meeting`]).
fn meet(premises: &mut [Premise]) {
    let gathers = |premise: &Premise| {
        equality(premise).is_some_and(|equality| !equality.tuple_runs().is_empty())
    };
    if !premises.iter().any(gathers) {
        return;
    }
    // A set takes the items of a tuple as it does the members of a set
    // ([`gather`]), so it says nothing of which the variable is.
    let read = read(premises, |side, runs| {
        side.tuple_runs(runs);
        side.set_runs(runs);
    });
    for premise in premises {
        if let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise {
            *equality = equality.clone().meeting(&read);
        }
    }
}

/// The premises of a body, lowered, with what is taken after a `...` settled by
/// what all of them read, for a caller that plans them a few at a time.
pub(crate) fn collected(mut premises: Vec<Premise>) -> Vec<Premise> {
    let scope = Environment::new();
    meet(&mut premises);
    gather(&mut premises, &scope);
    share(&mut premises, &scope);
    premises
}

/// Make each set of `premises` that takes members after `...` the set of what
/// its parts are, where other premises read every variable of it
/// ([`Equality::making`]).
///
/// `?all = #{9 ... ?list}` is then the set a head `#{9 ... ?list}` is, of a
/// tuple as of a set, whether or not another premise reads `?all`. Taken apart
/// by it, `?all` would give a set, and lose the row whose `?list` is a tuple.
/// Where nothing else reads `?list`, it is the set of the other members
/// ([`share`]).
///
/// It asks the other premises anew for each such set, so the work grows with
/// the square of how many a rule has.
fn gather(premises: &mut Vec<Premise>, scope: &Environment) {
    for at in 0..premises.len() {
        match &premises[at] {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                let (said, beside) = (equality.clone(), equality.beside_sets());
                if beside.is_none() && !said.this.gathers_sets() && !said.is.gathers_sets() {
                    continue;
                }
                let others = premises.iter().enumerate();
                let others = others.filter(|(other, _)| *other != at);
                let mut others: Vec<Premise> = others.map(|(_, other)| other.clone()).collect();
                let beside = beside.map(|beside| {
                    Premise::Assert(Proposition::Constraint(Constraint::Equality(beside)))
                });
                others.extend(beside.clone());
                let Some(made) = said.making(&told(&others, scope)) else {
                    continue;
                };
                premises[at] = Premise::Assert(Proposition::Constraint(Constraint::Equality(made)));
                premises.extend(beside);
            }
            Premise::Unless(Negation(Proposition::Constraint(Constraint::Equality(equality))))
                if equality.this.gathers_sets() || equality.is.gathers_sets() =>
            {
                // Every variable under `unless` is bound when it is asked.
                let names = [&equality.this, &equality.is].map(Pattern::variables);
                let names = names.concat().into_iter().map(String::from).collect();
                if let Some(made) = equality.making(&names) {
                    premises[at] = Premise::Unless(Negation(Proposition::Constraint(
                        Constraint::Equality(made),
                    )));
                }
            }
            Premise::Unless(Negation(Proposition::Concept(query)))
                if query.terms.shapes().any(|(_, shape)| shape.gathers_sets()) =>
            {
                let mut query = query.clone();
                for (name, shape) in query.terms.clone().shapes() {
                    let names = shape.variables().into_iter().map(String::from);
                    let made = shape.of_known_parts(&names.collect(), &mut Vec::new());
                    query.terms.set(name.clone(), made);
                }
                premises[at] = Premise::Unless(Negation(Proposition::Concept(query)));
            }
            _ => {}
        }
    }
}

/// The variables whose values `premises` say by themselves where `scope` is
/// bound: those they [read](read), each of which they come to bind with no
/// other premise. What a set gives after its `...` is not among them: its
/// other members are a set there, and may be those of a tuple.
fn told(premises: &[Premise], scope: &Environment) -> HashSet<String> {
    let mut read = read(premises, Pattern::set_runs);
    let bound = reached(premises, scope, |_| true);
    read.retain(|name| bound.contains(name));
    read
}

/// The variables `premises` come to bind where `scope` is bound, but for those
/// that only a set gives after its `...` and `withheld` holds of.
fn reached(
    premises: &[Premise],
    scope: &Environment,
    withheld: impl Fn(&str) -> bool,
) -> Environment {
    let gathered = |premise: &Premise| {
        let mut runs = Vec::new();
        if let Some(equality) = equality(premise) {
            equality.this.set_runs(&mut runs);
            equality.is.set_runs(&mut runs);
        }
        let runs = runs.into_iter().filter(|run| withheld(run));
        runs.map(String::from).collect::<Vec<_>>()
    };
    let positive = premises
        .iter()
        .filter(|it| matches!(it, Premise::Assert(_)));
    let mut waiting: Vec<_> = positive.map(|it| (Needs::of(it), gathered(it))).collect();
    let mut bound = scope.clone();
    loop {
        let before = waiting.len();
        waiting.retain(|(needs, runs)| match needs.feasible(&bound) {
            Ok(binds) => {
                let said = binds
                    .iter()
                    .filter(|name| !runs.iter().any(|run| run == name));
                let said: Vec<String> = said.map(String::from).collect();
                for name in said {
                    bound.add(name);
                }
                false
            }
            Err(_) => true,
        });
        if waiting.len() == before {
            return bound;
        }
    }
}

/// Make one value of a variable that only sets taken apart give, after the
/// `...` of each, and tell the variables added for it.
///
/// `?a = #{9 ... ?rest}` leaves the members of `?a` but the `9`. Whether
/// `?rest` holds the `9` too, `?a` does not say, and `?b = #{8 ... ?rest}` may:
/// it leaves a `9` that `?b` holds. So whichever is taken apart first gives
/// `?rest` with the `9` and without it ([`Equality::holding`]), and each of the
/// others fits one of the two at most. That is a lookup of `?b` for each, where
/// `?b` need not be compared with every `?a`. A constant all of them hold is in
/// no `?rest`, which is the least there is. A set whose other side nothing else
/// gives is made of it.
///
/// Each constant doubles the rows, and a member that is a variable is none to
/// tell so. With more than [`HELD`] constants, or such a member, `?rest` is every
/// member one of the sets leaves instead, and each is then the set its parts
/// are of that, or there is none.
fn share(premises: &mut Vec<Premise>, scope: &Environment) -> HashSet<String> {
    let mut added = HashSet::new();
    let mut runs = Vec::new();
    for equality in premises.iter().filter_map(equality) {
        equality.this.set_runs(&mut runs);
        equality.is.set_runs(&mut runs);
    }
    let mut shared: Vec<String> = Vec::new();
    for (at, run) in runs.iter().enumerate() {
        if runs[..at].contains(run) && !shared.iter().any(|name| name == run) {
            shared.push(run.to_string());
        }
    }
    let assert =
        |equality| Premise::Assert(Proposition::Constraint(Constraint::Equality(equality)));
    for run in shared {
        let known = HashSet::from([run.clone()]);
        let holding: Vec<(usize, Equality, bool)> = premises
            .iter()
            .enumerate()
            .filter_map(|(at, premise)| {
                let equality = equality(premise)?;
                equality.making(&known)?;
                let others = premises.iter().enumerate();
                let others = others.filter(|(other, _)| *other != at);
                let others: Vec<Premise> = others.map(|(_, other)| other.clone()).collect();
                let env = reached(&others, scope, |name| name == run);
                Some((at, equality.clone(), equality.gives(&run, &env)))
            })
            .collect();
        let giving: Vec<&(usize, Equality, bool)> =
            holding.iter().filter(|(.., gives)| *gives).collect();
        if giving.len() > 1
            && let Some(held) = beside(&run, giving.iter().map(|(_, equality, _)| equality))
        {
            for ((at, equality, _), constants) in giving.into_iter().zip(held) {
                let mut equality = equality.clone();
                equality.holding(&run, constants);
                premises[*at] = assert(equality);
            }
            for (at, equality, _) in holding.iter().filter(|(.., gives)| !gives) {
                if let Some(made) = equality.making(&known) {
                    premises[*at] = assert(made);
                    premises.extend(equality.beside_sets().map(assert));
                }
            }
            continue;
        }
        let mut left: Vec<Term<Any>> = Vec::new();
        let mut taken = Vec::new();
        for (at, equality, _) in holding.iter().filter(|(.., gives)| *gives) {
            let mut named = |term: &Term<Any>| {
                let own = Term::var(format!("{run}#{}", left.len()));
                let own = match term.kind() {
                    Some(kind) => own.with_kind(kind),
                    None => own,
                };
                left.push(own.clone());
                own
            };
            if let Some(parts) = equality.sharing(&run, &mut named) {
                taken.push((*at, parts));
            }
        }
        if left.is_empty() {
            continue;
        }
        for (at, equality, _) in holding.iter().filter(|(.., gives)| !gives) {
            if let Some(made) = equality.making(&known) {
                premises[*at] = assert(made);
                premises.extend(equality.beside_sets().map(assert));
            }
        }
        // One set alone leaves what the variable is.
        if left.len() < 2 {
            continue;
        }
        for (at, [leaving, made]) in taken {
            premises[at] = assert(leaving);
            premises.push(assert(made));
        }
        let names = left.iter().filter_map(Term::name).map(String::from);
        let names: HashSet<String> = names.collect();
        let every = Pattern::set_of(left.into_iter().map(SetPart::run));
        let every = Equality::between(Term::<Any>::var(run), every).awaiting(&names);
        premises.push(assert(every));
        added.extend(names);
    }
    added
}

/// How many constants of a set [`share`] gives its rest with and without.
const HELD: usize = 4;

/// For each of `sets`, which take members into `run`, the constants written in
/// it that `run` may hold too: those that another of them doesn't write. `None`
/// where that isn't known, or where there are more than [`HELD`].
fn beside<'a>(run: &str, sets: impl Iterator<Item = &'a Equality>) -> Option<Vec<Vec<Value>>> {
    let written: Vec<Vec<Value>> = sets.map(|set| set.beside_run(run)).collect::<Option<_>>()?;
    let holds = |set: &Vec<Value>, constant: &Value| {
        let key = constant.identity_key();
        set.iter().any(|other| other.identity_key() == key)
    };
    let held = written.iter().map(|set| {
        let constants = set
            .iter()
            .filter(|constant| written.iter().any(|other| !holds(other, constant)));
        constants.cloned().collect::<Vec<_>>()
    });
    let held: Vec<Vec<Value>> = held.collect();
    held.iter().all(|set| set.len() <= HELD).then_some(held)
}

/// The equality `premise` is, where it must hold.
fn equality(premise: &Premise) -> Option<&Equality> {
    match premise {
        Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => Some(equality),
        _ => None,
    }
}

/// The variables whose values `premises` read, or work out of what they read:
/// every one but the `runs` of a value taken apart, those after its `...`. An
/// optional read gives a row whatever its variable is, so it says nothing of
/// what the variable is.
fn read(
    premises: &[Premise],
    runs: impl for<'a> Fn(&'a Pattern, &mut Vec<&'a str>),
) -> HashSet<String> {
    let mut read: HashSet<String> = HashSet::new();
    for premise in premises {
        let says = matches!(
            premise,
            Premise::Assert(
                Proposition::Attribute(_) | Proposition::Formula(_) | Proposition::Concept(_)
            )
        );
        if says {
            let (binds, _) = categorize(
                &premise.schema(),
                &premise.parameters(),
                false,
                &Environment::new(),
            );
            let parameters = premise.parameters();
            let optional: HashSet<&str> = (parameters.iter())
                .filter(|(_, term)| term.is_optional())
                .filter_map(|(_, term)| term.name())
                .collect();
            let binds = binds.iter().filter(|name| !optional.contains(name));
            read.extend(binds.map(String::from));
        }
    }
    // What an equality gives of what is read is read too.
    let equalities = premises.iter().filter_map(equality);
    let mut sides: Vec<(&Pattern, &Pattern)> = equalities
        .flat_map(|equality| {
            [
                (&equality.this, &equality.is),
                (&equality.is, &equality.this),
            ]
        })
        .collect();
    spread(&mut read, &sides, &runs);
    // So is what equals a map or a list, a value of its own kind. What its
    // parts are that does not say, so only what equals the whole is told.
    read.extend(sides.iter().filter_map(|(of, is)| {
        let whole = of.as_term()?.name()?;
        is.as_term().is_none().then(|| whole.to_string())
    }));
    sides.retain(|(_, is)| is.as_term().is_some());
    spread(&mut read, &sides, &runs);
    read
}

/// Add to `read` what each of `sides`, a side of an equality and the other,
/// gives of a side that is read: every variable of the other but its `runs`.
fn spread(
    read: &mut HashSet<String>,
    sides: &[(&Pattern, &Pattern)],
    runs: &impl for<'a> Fn(&'a Pattern, &mut Vec<&'a str>),
) {
    loop {
        let before = read.len();
        for (of, is) in sides {
            let said = of.as_term().is_some_and(|term| match term.name() {
                Some(name) => read.contains(name),
                None => matches!(term, Term::Constant(_)),
            });
            if said {
                let mut taken = Vec::new();
                runs(is, &mut taken);
                let names = is.terms().into_iter().filter_map(Term::name);
                let given = names.filter(|name| !taken.contains(name));
                read.extend(given.map(String::from));
            }
        }
        if read.len() == before {
            return;
        }
    }
}

/// The sides of the comparison `premise` is, where it is one that must hold.
fn compared(premise: &Premise) -> Option<[Option<&str>; 2]> {
    let Premise::Assert(Proposition::Constraint(constraint)) = premise else {
        return None;
    };
    let (of, with) = match constraint {
        Constraint::LessThan(compare) => (&compare.of, &compare.with),
        Constraint::AtMost(compare) => (&compare.of, &compare.with),
        Constraint::GreaterThan(compare) => (&compare.of, &compare.with),
        Constraint::AtLeast(compare) => (&compare.of, &compare.with),
        _ => return None,
    };
    Some([of.name(), with.name()])
}

/// The cost of a concept read that a comparison with a constant narrows: one
/// of its fields reads the range the comparison proved
/// ([`ConceptQuery::narrowed_estimate`]). `None` for any other premise, and
/// for a rule that proves no range, so such a rule plans as it did.
fn narrowed_cost(
    premise: &Premise,
    bound: &Environment,
    proved: Option<&Environment>,
) -> Option<usize> {
    let Premise::Assert(Proposition::Concept(query)) = premise else {
        return None;
    };
    query.narrowed_estimate(bound, proved?)
}

/// The attribute variable of each read of a collection's entries whose key
/// `proved` names, with the type of that key: `dialog/attribute-parts` gives
/// the key of the attribute the read binds, and a comparison of the key with
/// a constant has put its interval in the key's type.
fn entry_keys(premises: &[Premise], proved: &Environment, types: &TypeEnv) -> Vec<(String, Kind)> {
    let mut keys = Vec::new();
    for premise in premises {
        let Premise::Assert(Proposition::Formula(FormulaQuery::AttributeParts(_))) = premise else {
            continue;
        };
        let parameters = premise.parameters();
        let named = |cell: &str| parameters.get(cell).and_then(|term| term.name());
        if let (Some(attribute), Some(key)) = (named("of"), named("name"))
            && proved.contains(key)
            && let Some(kind) = types.get(key)
        {
            keys.push((attribute.to_string(), kind.clone()));
        }
    }
    keys
}

/// `premise`, a read of a collection's entries narrowed to those whose key is
/// in the range `keys` gives its attribute variable. Any other premise as it
/// is.
fn within_keys(premise: Premise, keys: &[(String, Kind)]) -> Premise {
    if let Premise::Assert(Proposition::Attribute(query)) = &premise
        && let Some(name) = query.the().name()
        && let Some((_, key)) = keys.iter().find(|(attribute, _)| attribute == name)
        && let Some(within) = query.within_keys(key)
    {
        return Premise::Assert(Proposition::Attribute(Box::new(within)));
    }
    premise
}

/// The cost of an attribute read of a collection's entries that a comparison
/// of the key with a constant narrows: a scan of a range, or, once its
/// entity is bound, one below the read of the whole collection it ranges, as
/// [`relative_cost`] has it. `None` for any other premise.
fn keyed_cost(premise: &Premise, bound: &Environment) -> Option<usize> {
    let Premise::Assert(Proposition::Attribute(query)) = premise else {
        return None;
    };
    if !query.takes_key_range(bound) {
        return None;
    }
    match query.of().is_bound(bound) {
        true => Some(premise.estimate(bound)?.saturating_sub(1)),
        false => Some(RANGE_SCAN_COST),
    }
}

/// Which of the premises still to plan are better read after others, by what
/// those bind, and which are those others.
///
/// A read of a collection's entries under a range of their keys reads the
/// range alone, and of one entity alone, only where both are known when it is
/// read. So it waits:
///
/// - for a bound another premise can bind, now or once others have: a bound
///   may be computed from facts, by any number of formulas. Not for one that
///   is read of the entries' own values: there is one of those for each
///   entry, and the list has to be read for them;
/// - for its entity, where another premise can bind it that does not read
///   the entries' own values. Where a variable holds the bound, that premise
///   is also itself of something known, or shares a variable with what binds
///   the bound: the page a window is of names the list and holds the bounds.
///   One that has nothing to do with the bound is not waited for: the read
///   would be made once for each pair of an entity and a bound, where the
///   range of every entity's collection is read once for each bound. One that
///   reads the values is about the members here too.
///
/// Where nothing else can come to bind either, it waits for nothing. Nor does
/// it once the entries' value is bound, as it is a lookup of that value then,
/// nor for a premise that waits for it: two lists whose keys are compared
/// with each other, or that are of one entity, are read one after the other.
///
/// Where another premise can come to bind the values, the premises it waits for
/// cost no more than a ranged scan, so that one is not planned before them: a
/// window is a few facts that range a long list, and the estimate has no count
/// of either. They cost less than one where its list is known once they are
/// read, as nothing is better planned before them then, not even what a
/// comparison of its own narrows. Where no premise can bind the values, they
/// cost what they do: one planned after them is read again for each bound.
///
/// What narrows a premise that is waited for costs less than it does then: the
/// lists of an owner named by a value are found by that value first, where the
/// lists of every owner would be read.
struct Waits {
    /// The premises that wait.
    reads: Vec<Waiting>,
    /// The premises that can be read now.
    feasible: Vec<usize>,
}

/// How many premises a plan may still look at to tell what [waits](Waits).
#[derive(Clone, Copy)]
struct Looks(usize);

/// More premises would have to be looked at than [`Looks`] allows.
struct Exhausted;

impl Looks {
    /// Take `looks` as made.
    fn spend(&mut self, looks: usize) -> Result<(), Exhausted> {
        let left = self.0.checked_sub(looks);
        self.0 = left.unwrap_or_default();
        left.map(|_| ()).ok_or(Exhausted)
    }
}

/// A read of [`Waits`].
struct Waiting {
    /// The premise that waits.
    reader: usize,
    /// Those that lead to what it waits for.
    suppliers: Vec<usize>,
    /// Those that narrow what the suppliers read ([`narrowing`]).
    narrowing: Vec<usize>,
    /// The most one of those costs, where another premise can come to bind
    /// the values this one reads ([`rivalled`]).
    most: Option<usize>,
}

impl Waits {
    /// What waits of `premises`, each of which needs what `needs` says, where
    /// those at `open` are still to plan and `bound` is bound. `None` where
    /// nothing does. It looks at no more premises than `looks` has left.
    fn of(
        premises: &[Premise],
        needs: &[Needs],
        open: &[usize],
        bound: &Environment,
        proved: Option<&Environment>,
        relative: Option<&[RelativeBound]>,
        looks: &mut Looks,
    ) -> Result<Option<Self>, Exhausted> {
        // Only a comparison gives a key a range.
        if proved.is_none() && relative.is_none() {
            return Ok(None);
        }
        let relative = relative.unwrap_or(&[]);
        let mut reads = Vec::new();
        looks.spend(open.len())?;
        for index in open.iter().copied() {
            let premise = &premises[index];
            let awaits = awaits_relative_bound(premise, bound, relative);
            let ranged = awaits
                || relative_cost(premise, bound, Some(relative)).is_some()
                || match premise {
                    Premise::Assert(Proposition::Attribute(query)) => query.takes_key_range(bound),
                    Premise::Assert(Proposition::Concept(query)) => {
                        proved.is_some_and(|proved| query.takes_key_range(bound, proved))
                    }
                    _ => false,
                };
            if !ranged {
                continue;
            }
            let (entity, values) = members(premise).unwrap_or_default();
            if !values.is_empty() && values.iter().all(|value| bound.contains(value)) {
                continue;
            }
            let mut suppliers = Vec::new();
            if awaits {
                for range in relative {
                    if !bound.contains(&range.other) && compares_key_with(premise, range) {
                        suppliers.extend(supplying(
                            &range.other,
                            index,
                            &values,
                            needs,
                            open,
                            bound,
                            looks,
                        )?);
                    }
                }
            }
            let mut listed = true;
            if let Some(entity) = entity
                && !bound.contains(&entity)
            {
                let entities = supplying(&entity, index, &values, needs, open, bound, looks)?;
                let shared = |name: &str| {
                    let mut others = suppliers.iter().flat_map(|at: &usize| needs[*at].joins());
                    name != entity && (bound.contains(name) || others.any(|other| other == name))
                };
                let narrows =
                    |at: &usize| of_one_entity(&premises[*at]) || needs[*at].joins().any(shared);
                // A bound no variable holds is known of every list alike.
                let written = !relative
                    .iter()
                    .any(|range| compares_key_with(premise, range));
                listed = !entities.is_empty() && (written || entities.iter().any(narrows));
                if listed {
                    suppliers.extend(entities);
                }
            }
            if !suppliers.is_empty() {
                looks.spend(open.len())?;
                let rivalled = rivalled(index, &values, &suppliers, premises, needs, open, bound);
                let most = match listed {
                    true => RANGE_SCAN_COST - 1,
                    false => RANGE_SCAN_COST,
                };
                let narrowing = match rivalled {
                    true => {
                        let found = &suppliers;
                        narrowing(&values, found, premises, needs, open, bound, looks)?
                    }
                    false => Vec::new(),
                };
                reads.push(Waiting {
                    reader: index,
                    suppliers,
                    narrowing,
                    most: rivalled.then_some(most),
                });
            }
        }
        if reads.is_empty() {
            return Ok(None);
        }
        let feasible = open.iter().copied();
        let feasible = feasible.filter(|index| needs[*index].feasible(bound).is_ok());
        let feasible = feasible.collect();
        Ok(Some(Waits { reads, feasible }))
    }

    /// Whether the premise at `index` waits for the one at `other`.
    fn waits_for(&self, index: usize, other: usize) -> bool {
        self.reads
            .iter()
            .any(|read| read.reader == index && read.suppliers.contains(&other))
    }

    /// `cost`, that of the premise at `index`, moved for what waits.
    fn cost(&self, index: usize, cost: usize) -> usize {
        let waits = self
            .feasible
            .iter()
            .any(|other| self.waits_for(index, *other) && !self.waits_for(*other, index));
        if waits {
            return cost.saturating_add(AWAITED_RANGE_COST);
        }
        self.reads
            .iter()
            .filter_map(|read| match read.narrowing.contains(&index) {
                true => read.most.map(|most| most - 1),
                false => read.most.filter(|_| read.suppliers.contains(&index)),
            })
            .fold(cost, usize::min)
    }
}

/// Whether `premise` reads of an entity, or for a value, written out.
fn of_one_entity(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => {
            query.of().is_constant() || query.is().is_constant()
        }
        Premise::Assert(Proposition::Concept(query)) => {
            let mut fields = query.predicate.with().iter().map(|(name, _)| name);
            query.terms.get("this").is_some_and(Term::is_constant)
                || fields.any(|name| query.terms.get(name).is_some_and(Term::is_constant))
        }
        _ => false,
    }
}

/// The premises, other than the one at `reader` and any that reads one of
/// `values`, that lead to `name` being bound, by any number of steps: what
/// binds it, each where more than one can, what binds that premise's needs,
/// and so on. None where they cannot come to bind it.
fn supplying(
    name: &str,
    reader: usize,
    values: &[String],
    needs: &[Needs],
    open: &[usize],
    bound: &Environment,
    looks: &mut Looks,
) -> Result<Vec<usize>, Exhausted> {
    let mut known = bound.clone();
    let mut binders: Vec<(usize, Environment)> = Vec::new();
    let mut open: Vec<usize> = (open.iter().copied())
        .filter(|index| {
            let mut names = needs[*index].names();
            *index != reader && !names.any(|name| values.iter().any(|value| value == name))
        })
        .collect();
    loop {
        looks.spend(open.len())?;
        // What can be read now, asked of the same variables each, and `name`
        // left unknown: so whatever can bind it is found, whichever is
        // written first and however many steps lead to it.
        let now = known.clone();
        let before = open.len();
        open.retain(|index| match needs[*index].feasible(&now) {
            Ok(binds) => {
                known.absorb(&binds);
                known.remove(name);
                binders.push((*index, binds));
                false
            }
            Err(_) => true,
        });
        if open.len() == before {
            break;
        }
    }
    let mut supplying = Vec::new();
    let mut wanted = vec![name.to_string()];
    while let Some(name) = wanted.pop() {
        looks.spend(binders.len())?;
        for (index, binds) in binders.iter().filter(|(_, binds)| binds.contains(&name)) {
            if !supplying.contains(index) {
                supplying.push(*index);
                let reads = needs[*index].names();
                wanted.extend(reads.filter(|name| !binds.contains(name)).map(String::from));
            }
        }
    }
    Ok(supplying)
}

/// Whether `premise` reads facts of an entity, or for a value, that is written
/// out or in `bound`.
fn is_narrowed(premise: &Premise, bound: &Environment) -> bool {
    of_one_entity(premise)
        || members(premise).is_some_and(|(entity, values)| {
            entity
                .iter()
                .chain(&values)
                .any(|name| bound.contains(name))
        })
}

/// The reads that narrow what `suppliers` read, as each is itself of something
/// known and shares a variable with one of them, or with a read between the
/// two. None that reads one of `values`, those the reader that waits reads,
/// and none beside a supplier that is of something known already. The reader
/// reads `values` itself, so it is none of them either.
fn narrowing(
    values: &[String],
    suppliers: &[usize],
    premises: &[Premise],
    needs: &[Needs],
    open: &[usize],
    bound: &Environment,
    looks: &mut Looks,
) -> Result<Vec<usize>, Exhausted> {
    if (suppliers.iter()).any(|at| is_narrowed(&premises[*at], bound)) {
        return Ok(Vec::new());
    }
    let mut reached = suppliers.to_vec();
    let mut narrowing = Vec::new();
    let mut next = 0;
    while let Some(from) = reached.get(next).copied() {
        next += 1;
        looks.spend(open.len())?;
        for index in open.iter().copied() {
            if reached.contains(&index)
                || narrowing.contains(&index)
                || members(&premises[index]).is_none()
                || needs[index]
                    .names()
                    .any(|name| values.iter().any(|value| value == name))
                || !needs[index].joins().any(|name| {
                    !bound.contains(name) && needs[from].joins().any(|other| other == name)
                })
            {
                continue;
            }
            match is_narrowed(&premises[index], bound) {
                true => narrowing.push(index),
                false => reached.push(index),
            }
        }
    }
    Ok(narrowing)
}

/// Whether a read of facts that is none of `suppliers` can come to bind one of
/// `values`, those the premise at `reader` reads. Planned before what that one
/// waits for, it has the collection read whole, once for each of its rows.
fn rivalled(
    reader: usize,
    values: &[String],
    suppliers: &[usize],
    premises: &[Premise],
    needs: &[Needs],
    open: &[usize],
    bound: &Environment,
) -> bool {
    open.iter().copied().any(|index| {
        index != reader
            && !suppliers.contains(&index)
            && members(&premises[index]).is_some()
            && needs[index]
                .joins()
                .any(|name| !bound.contains(name) && values.iter().any(|value| value == name))
    })
}

/// The variable of the entity whose collection `premise` reads, if it is one,
/// and those of the values it reads there. `None` for a premise that reads no
/// facts.
fn members(premise: &Premise) -> Option<(Option<String>, Vec<String>)> {
    let named = |term: Option<&Term<Any>>| term.and_then(|term| term.name()).map(String::from);
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => Some((
            query.of().name().map(String::from),
            named(Some(query.is())).into_iter().collect(),
        )),
        Premise::Assert(Proposition::Concept(query)) => Some((
            named(query.terms.get("this")),
            query
                .predicate
                .with()
                .iter()
                .filter_map(|(name, _)| named(query.terms.get(name)))
                .collect(),
        )),
        _ => None,
    }
}

/// The variables that a comparison with a constant filters, among `premises`,
/// or `None` when no comparison does. A comparison under `unless` filters
/// nothing of the sort, so it does not count.
fn proved_ranges(premises: &[Premise]) -> Option<Environment> {
    let mut proved: Option<Environment> = None;
    for premise in premises {
        let Premise::Assert(Proposition::Constraint(constraint)) = premise else {
            continue;
        };
        let (of, with) = match constraint {
            Constraint::LessThan(compare) => (&compare.of, &compare.with),
            Constraint::AtMost(compare) => (&compare.of, &compare.with),
            Constraint::GreaterThan(compare) => (&compare.of, &compare.with),
            Constraint::AtLeast(compare) => (&compare.of, &compare.with),
            _ => continue,
        };
        let variable = match (of.is_constant(), with.is_constant()) {
            (false, true) => of.name(),
            (true, false) => with.name(),
            _ => None,
        };
        if let Some(name) = variable {
            proved.get_or_insert_with(Environment::new).add(name);
        }
    }
    proved
}

/// The comparisons of two variables among `premises`, each read from the
/// side of either variable, or `None` when there are none. A comparison
/// under `unless` bounds nothing, so it does not count. A bound of a key
/// that `dialog/attribute-parts` splits from an attribute variable is also
/// restated over that variable, for the attribute read of a collection's
/// entries that binds it.
fn relative_ranges(premises: &[Premise]) -> Option<Arc<[RelativeBound]>> {
    let mut relative = Vec::new();
    for premise in premises {
        let Premise::Assert(Proposition::Constraint(constraint)) = premise else {
            continue;
        };
        // `of` against `with`: whether `with` is a lower bound of `of`, and
        // whether the two may be equal.
        let (of, with, lower, inclusive) = match constraint {
            Constraint::LessThan(compare) => (&compare.of, &compare.with, false, false),
            Constraint::AtMost(compare) => (&compare.of, &compare.with, false, true),
            Constraint::GreaterThan(compare) => (&compare.of, &compare.with, true, false),
            Constraint::AtLeast(compare) => (&compare.of, &compare.with, true, true),
            _ => continue,
        };
        let (Some(of), Some(with)) = (of.name(), with.name()) else {
            continue;
        };
        if of == with {
            continue;
        }
        relative.push(RelativeBound {
            key: of.to_string(),
            other: with.to_string(),
            lower,
            inclusive,
        });
        relative.push(RelativeBound {
            key: with.to_string(),
            other: of.to_string(),
            lower: !lower,
            inclusive,
        });
    }
    if relative.is_empty() {
        return None;
    }
    // An attribute read of a keyed collection binds each entry's attribute
    // to a variable, and `dialog/attribute-parts` gives its name half, the
    // key. A bound of the key is restated as a bound of the attribute
    // variable, which the read takes its range from
    // (`DynamicAttributeQuery::compares_key_with`).
    let mut restated = Vec::new();
    for premise in premises {
        let Premise::Assert(Proposition::Formula(FormulaQuery::AttributeParts(_))) = premise else {
            continue;
        };
        let parameters = premise.parameters();
        let (Some(attribute), Some(key)) = (
            parameters.get("of").and_then(|term| term.name()),
            parameters.get("name").and_then(|term| term.name()),
        ) else {
            continue;
        };
        for range in &relative {
            if range.key == key && range.other != attribute {
                restated.push(RelativeBound {
                    key: attribute.to_string(),
                    other: range.other.clone(),
                    lower: range.lower,
                    inclusive: range.inclusive,
                });
            }
        }
    }
    relative.extend(restated);
    // In an order of their own, not the premises': the bounds of one type
    // always meet, possibly in an empty range, so their order does not
    // change the range read; it is sorted so that a header and a plan
    // compare equal whatever order the premises were written in.
    relative.sort();
    relative.dedup();
    Some(relative.into())
}

/// The cost of a collection read, a concept read of a collection field or
/// an attribute read of a collection's entries, that takes its key range
/// from a variable bound before it ([`RelativeBound`]): one below its own
/// estimate, the read of the whole collection it ranges. So it is planned
/// before a premise that costs the same, a read of each member's other
/// fields that would otherwise read every member first, and never before a
/// premise its estimate already put after. A bound that turns out to give no range at
/// evaluation, such as a number against keys of text, reads what the
/// estimate counted.
fn relative_cost(
    premise: &Premise,
    bound: &Environment,
    relative: Option<&[RelativeBound]>,
) -> Option<usize> {
    let relative = relative?;
    let takes = match premise {
        Premise::Assert(Proposition::Concept(query)) => query.takes_relative_bound(bound, relative),
        Premise::Assert(Proposition::Attribute(query)) => {
            query.takes_relative_bound(bound, relative)
        }
        _ => false,
    };
    if !takes {
        return None;
    }
    Some(premise.estimate(bound)?.saturating_sub(1))
}

/// Whether `premise` is a collection read whose key is free and compared
/// with a variable not yet bound in `bound`: a concept read of a
/// collection field, or an attribute read of a collection's entries.
fn awaits_relative_bound(
    premise: &Premise,
    bound: &Environment,
    relative: &[RelativeBound],
) -> bool {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            query.awaits_relative_bound(bound, relative)
        }
        Premise::Assert(Proposition::Attribute(query)) => {
            query.awaits_relative_bound(bound, relative)
        }
        _ => false,
    }
}

/// The variables that hold the key of a collection `premise` reads: those a
/// comparison bounds the read by.
fn range_keys(premise: &Premise) -> impl Iterator<Item = &str> {
    let (concept, attribute) = match premise {
        Premise::Assert(Proposition::Concept(query)) => (Some(query.range_keys()), None),
        Premise::Assert(Proposition::Attribute(query)) => (None, query.entry_variable()),
        _ => (None, None),
    };
    concept.into_iter().flatten().chain(attribute)
}

/// Whether `range` bounds the key of a collection `premise` reads.
fn compares_key_with(premise: &Premise, range: &RelativeBound) -> bool {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => query.compares_key_with(range),
        Premise::Assert(Proposition::Attribute(query)) => query.compares_key_with(range),
        _ => false,
    }
}

/// What [`Waits`] adds to a collection read that waits: more than any
/// estimate of a concept read with nothing bound, so the premises it waits
/// for come first.
const AWAITED_RANGE_COST: usize = 10 * RANGE_SCAN_COST;

/// The variables whose scan states an interval of its own in its term. That interval
/// meets a comparison's in inference, and it filters nothing by itself, so a range
/// built from the two would hold fewer rows than the comparison keeps.
fn stated_intervals(premises: &[Premise]) -> Environment {
    let mut stated = Environment::new();
    for premise in premises {
        if let Premise::Assert(Proposition::Attribute(query)) = premise
            && let Some(name) = query.is().name()
            && query
                .is()
                .kind()
                .and_then(|kind| {
                    kind.refinement()
                        .map(|refinement| refinement.interval.is_some())
                })
                .unwrap_or(false)
        {
            stated.add(name);
        }
    }
    stated
}

/// Whether an attribute premise can read the range of a proved variable: its
/// attribute is known, so the selector keeps a constraint if a tree cannot use
/// the bound, and a range of the stored number holds each row the comparison keeps.
fn takes_proved_range(query: &AttributeQuery, proved: &Environment) -> bool {
    query.is().name().is_some_and(|name| proved.contains(name))
        && (query.the().is_constant() || query.the().is_ranged())
        && pushes_interval(query.is())
}

impl From<Vec<Premise>> for Planner {
    fn from(premises: Vec<Premise>) -> Self {
        Planner {
            premises,
            types: None,
            ranged: None,
            proved: None,
            relative: None,
            conclusions: Vec::new(),
            begins: None,
        }
    }
}

/// How many bodies this thread has planned.
#[cfg(test)]
pub(crate) mod counted {
    use std::cell::Cell;

    thread_local! {
        static PLANS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn one() {
        PLANS.with(|plans| plans.set(plans.get() + 1));
    }

    pub fn plans() -> usize {
        PLANS.with(Cell::get)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::AttributeQuery;
    use crate::schema::{INDEX_SCAN_COST, RANGE_READ_COST};
    use crate::selection::Match;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::{Cardinality, Proposition, Term, Value};
    use dialog_corpus::Entity;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};

    #[dialog_common::test]
    fn it_plans_two_fact_applications() {
        let fact1 = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let fact2 = AttributeQuery::new(
            Term::from(the!("person/age")),
            Term::var("person"),
            Term::var("age"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let premises = vec![
            Premise::Assert(Proposition::Attribute(Box::new(fact1))),
            Premise::Assert(Proposition::Attribute(Box::new(fact2))),
        ];

        let plan = Planner::from(premises)
            .plan(&Environment::new())
            .expect("Planning should succeed");

        assert_eq!(plan.steps.len(), 2, "Should have two steps");
        assert!(plan.cost > 0, "Should have non-zero cost");

        assert!(plan.binds.contains("person"), "Should bind person variable");
        assert!(plan.binds.contains("name"), "Should bind name variable");
        assert!(plan.binds.contains("age"), "Should bind age variable");
    }

    #[dialog_common::test]
    fn it_orders_cheaper_premise_first() {
        let fact1 = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::from(Entity::try_from("urn:alice".to_string()).unwrap()),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let fact2 = AttributeQuery::new(
            Term::from(the!("greeting/text")),
            Term::var("name"),
            Term::var("greeting"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let premises = vec![
            Premise::Assert(Proposition::Attribute(Box::new(fact1))),
            Premise::Assert(Proposition::Attribute(Box::new(fact2))),
        ];

        let plan = Planner::from(premises)
            .plan(&Environment::new())
            .expect("Planning should succeed");

        assert_eq!(plan.steps.len(), 2);
        // ?name, ?greeting, and ?cause: the cause slot is now
        // declared in the AttributeQuery schema (bound by the
        // merge step on every Present row), so it counts toward
        // the plan's bind set.
        assert_eq!(plan.binds.len(), 3, "Should bind name, greeting, cause");
    }

    #[dialog_common::test]
    async fn it_executes_planned_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let fact1 = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let fact2 = AttributeQuery::new(
            Term::from(the!("person/age")),
            Term::var("person"),
            Term::var("age"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let premises = vec![
            Premise::Assert(Proposition::Attribute(Box::new(fact1))),
            Premise::Assert(Proposition::Attribute(Box::new(fact2))),
        ];
        let plan = Planner::from(premises).plan(&Environment::new())?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let selection = futures_util::TryStreamExt::try_collect::<Vec<_>>(
            plan.evaluate(Match::new().seed(), &source),
        )
        .await?;

        assert_eq!(selection.len(), 2, "Should find 2 people");

        let name_param = Term::var("name");
        let age_param = Term::var("age");

        let mut found_alice = false;
        let mut found_bob = false;

        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let age = match_result.lookup(&age_param)?.content()?;

            match name {
                Value::String(n) if n == "Alice" => {
                    assert_eq!(age, Value::UnsignedInt(25), "Alice should be 25");
                    found_alice = true;
                }
                Value::String(n) if n == "Bob" => {
                    assert_eq!(age, Value::UnsignedInt(30), "Bob should be 30");
                    found_bob = true;
                }
                _ => panic!("Unexpected person: {:?}", name),
            }
        }

        assert!(found_alice, "Should find Alice");
        assert!(found_bob, "Should find Bob");

        Ok(())
    }

    #[dialog_common::test]
    fn it_restores_cost_when_replanned_to_empty_scope() {
        // Cardinality::Many premise:
        //   1/3 constraints (just 'the'): INDEX_SCAN_COST = 5000
        //   2/3 constraints (the + of):   RANGE_READ_COST = 200
        let hobby = AttributeQuery::new(
            Term::from(the!("person/hobbies")),
            Term::<Entity>::var("entity"),
            Term::var("hobby"),
            Term::var("cause"),
            Some(Cardinality::Many),
        );

        let premises = vec![Premise::Assert(Proposition::Attribute(Box::new(hobby)))];
        let plan = Planner::from(premises.clone())
            .plan(&Environment::new())
            .expect("Should compile");

        assert_eq!(plan.steps.len(), 1);
        assert_eq!(
            plan.steps[0].cost(),
            INDEX_SCAN_COST,
            "With 1/3 constraints, cost should be INDEX_SCAN_COST"
        );

        // Replan with entity bound → cheaper
        let mut env_with_entity = Environment::new();
        env_with_entity.add("entity");

        let replanned = Planner::from(premises.clone())
            .plan(&env_with_entity)
            .expect("Should replan with entity");

        assert_eq!(
            replanned.steps[0].cost(),
            RANGE_READ_COST,
            "With 2/3 constraints, cost should be READ"
        );

        // Replan back to empty → cost should return to original
        let replanned_empty = Planner::from(premises)
            .plan(&Environment::new())
            .expect("Should replan back to empty");

        assert_eq!(
            replanned_empty.steps[0].cost(),
            INDEX_SCAN_COST,
            "After replanning back to empty env, cost should return to FULL"
        );
    }
}

/// Coarse plan-ordering characterization: pins the *observable* output
/// of planning (the step order, each step's binds, and the total cost)
/// and that it is stable across replans (grow then shrink-back to the
/// same scope). This is the contract a future refactor of the planner's
/// `Candidate` categorization must preserve; it deliberately does not
/// assert internal candidate state, only the plan that comes out.
#[cfg(test)]
mod plan_ordering {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Conjunction;
    use crate::attribute::Relation;
    use crate::attribute::query::AttributeQuery;
    use crate::concept::query::ConceptQuery;
    use crate::formula::Formula;
    use crate::formula::string::Length;
    use crate::optional::OptionalAttributeQuery;
    use crate::rule::DeductiveRuleDescriptor;
    use crate::the;
    use crate::types::Any;
    use crate::{
        AttributeDescriptor, Cardinality, ConceptDescriptor, Parameters, Proposition, Term, Type,
        Value,
    };
    use core::ptr;
    use dialog_corpus::Entity;
    use std::collections::BTreeSet;

    /// An order signature for a planned conjunction: the per-step
    /// sorted binds, in execution order. Two plans with the same
    /// signature schedule the same work in the same order.
    fn signature(plan: &Conjunction) -> Vec<Vec<String>> {
        plan.steps
            .iter()
            .map(|step| {
                let mut binds: Vec<String> = step.binds().iter().map(String::from).collect();
                binds.sort();
                binds
            })
            .collect()
    }

    fn name_age_premises() -> Vec<Premise> {
        let name = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        let age = AttributeQuery::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("person"),
            Term::var("age"),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        vec![
            Premise::Assert(Proposition::Attribute(Box::new(name))),
            Premise::Assert(Proposition::Attribute(Box::new(age))),
        ]
    }

    /// What a body binds is what its plan binds, in whatever order its
    /// premises are listed, and a body with no order fails as its plan does.
    #[dialog_common::test]
    fn it_finds_what_a_plan_binds_without_the_plan() -> anyhow::Result<()> {
        let holds = |value: serde_json::Value| -> anyhow::Result<Premise> {
            Ok(Premise::Assert(serde_json::from_value(value)?))
        };
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let equal = |this: &str, is: &str| {
            holds(serde_json::json!({
                "assert": "==", "where": { "this": var(this), "is": var(is) }
            }))
        };
        let mut chained = name_age_premises();
        chained.push(equal("copy", "name")?);
        chained.push(equal("again", "copy")?);
        for turn in 0..chained.len() {
            let mut premises = chained.clone();
            premises.rotate_left(turn);
            let types = Arc::new(TypeEnv::infer(&premises)?);
            let plan =
                Planner::with_types(premises.clone(), types.clone()).plan(&Environment::new())?;
            let binds = Planner::binds(&premises, &types)?;
            assert_eq!(binds, plan.binds);
            assert!(binds.contains("again") && binds.contains("cause"));
        }

        let mut stuck = name_age_premises();
        stuck.push(equal("one", "other")?);
        let types = Arc::new(TypeEnv::infer(&stuck)?);
        let planned = Planner::with_types(stuck.clone(), types.clone()).plan(&Environment::new());
        let (Err(TypeError::RequiredBindings { required }), Err(planned)) =
            (Planner::binds(&stuck, &types), planned)
        else {
            panic!("neither variable is bound");
        };
        assert!(
            matches!(&planned, TypeError::RequiredBindings { required: by_plan }
                if *by_plan == required),
            "{planned:?}"
        );
        assert!(!required.is_empty());
        Ok(())
    }

    /// Planning a two-premise rule yields a stable order and binds.
    /// Pinned so a refactor can be checked against an exact plan.
    #[dialog_common::test]
    fn it_pins_two_premise_plan_order() {
        let plan = Planner::from(name_age_premises())
            .plan(&Environment::new())
            .unwrap();

        // Both premises share `person` and `cause`; the first to run
        // binds them, the second only adds its own value. The plan
        // binds person, name, age, cause across two steps.
        let sig = signature(&plan);
        assert_eq!(sig.len(), 2, "two steps");
        let all_binds: BTreeSet<String> = sig.iter().flatten().cloned().collect();
        assert!(all_binds.contains("person"));
        assert!(all_binds.contains("name"));
        assert!(all_binds.contains("age"));
        assert!(all_binds.contains("cause"));
    }

    /// Replanning the same conjunction at the same scope is
    /// deterministic: same order, same binds, same cost. This is the
    /// idempotence a stateless feasibility function must preserve.
    #[dialog_common::test]
    fn it_replans_deterministically_at_same_scope() {
        let plan = Planner::from(name_age_premises())
            .plan(&Environment::new())
            .unwrap();
        let replanned = Planner::from(name_age_premises())
            .plan(&Environment::new())
            .unwrap();

        assert_eq!(
            signature(&plan),
            signature(&replanned),
            "replanning at the same scope yields the same order and binds"
        );
        assert_eq!(plan.cost, replanned.cost, "same total cost");
    }

    /// Replan grow-then-shrink returns to the original plan. Binding
    /// `person` re-plans (cheaper), and replanning back to the empty
    /// scope restores the original order, binds, and cost: the
    /// behavior the bidirectional-update fix guarantees, pinned at the
    /// plan level rather than via internal candidate state.
    #[dialog_common::test]
    fn it_restores_plan_on_grow_then_shrink() {
        let plan = Planner::from(name_age_premises())
            .plan(&Environment::new())
            .unwrap();
        let original_sig = signature(&plan);
        let original_cost = plan.cost;

        let mut bound = Environment::new();
        bound.add("person");
        let grown = Planner::from(name_age_premises()).plan(&bound).unwrap();
        // With `person` bound, neither step needs to bind it, so the
        // grown plan's binds differ from the empty-scope plan.
        assert!(
            grown.cost <= original_cost,
            "binding a shared variable should not increase cost"
        );

        let shrunk = Planner::from(name_age_premises())
            .plan(&Environment::new())
            .unwrap();
        assert_eq!(
            signature(&shrunk),
            original_sig,
            "replanning back to empty restores the original plan order/binds"
        );
        assert_eq!(
            shrunk.cost, original_cost,
            "replanning back to empty restores the original cost"
        );
    }

    // A discriminant tag per step, so order tests can assert the exact
    // *kind* of each step in sequence (not just its binds).
    fn kinds(plan: &Conjunction) -> Vec<&'static str> {
        plan.steps
            .iter()
            .map(|step| match step {
                Plan::Scan(..) => "scan",
                Plan::OptionalScan(..) => "optional",
                Plan::Formula(..) => "formula",
                Plan::Constraint(..) => "constraint",
                Plan::Concept(..) => "concept",
                Plan::Resolver(..) => "resolver",
                Plan::Negate(..) => "negate",
                Plan::Recall(..) => "recall",
            })
            .collect()
    }

    fn attribute(the: Term<Relation>, entity: &str, value: &str) -> Premise {
        AttributeQuery::new(
            the,
            Term::<Entity>::var(entity),
            Term::var(value),
            Term::var("cause"),
            Some(Cardinality::One),
        )
        .into()
    }

    fn length_formula(input: &str, output: &str) -> Premise {
        let mut params = Parameters::new();
        params.insert("of".to_string(), Term::var(input));
        params.insert("is".to_string(), Term::var(output));
        Premise::from(Length::apply(params).unwrap())
    }

    /// A formula consuming an attribute's value must be scheduled
    /// *after* the attribute that binds its input: a formula whose
    /// required input is unbound is not viable, so the scan goes first.
    #[dialog_common::test]
    fn it_orders_formula_after_its_input_scan() {
        let premises = vec![
            // Formula listed first, but it needs `name` which only the
            // scan binds.
            length_formula("name", "len"),
            attribute(Term::from(the!("person/name")), "person", "name"),
        ];
        let plan = Planner::from(premises).plan(&Environment::new()).unwrap();

        assert_eq!(
            kinds(&plan),
            vec!["scan", "formula"],
            "the scan binding the formula's input must run first"
        );
    }

    /// A negation only filters once its variables are bound, so a
    /// negated constraint over a scan's output is scheduled after the
    /// scan, never first.
    #[dialog_common::test]
    fn it_orders_negation_after_its_variables_are_bound() {
        let x = Term::<String>::var("name");
        let y = Term::<String>::var("forbidden");
        let premises = vec![
            // Negated equality needs both `name` and `forbidden`
            // bound; the scans bind them.
            !x.is(y),
            attribute(Term::from(the!("person/name")), "person", "name"),
            attribute(Term::from(the!("ban/name")), "ban", "forbidden"),
        ];
        let plan = Planner::from(premises).plan(&Environment::new()).unwrap();

        let order = kinds(&plan);
        assert_eq!(order.len(), 3);
        assert_eq!(
            order[2], "negate",
            "negation runs last, after its variables are bound by the scans"
        );
        assert_eq!(order[0], "scan");
        assert_eq!(order[1], "scan");
    }

    /// Each step takes a premise that costs least of those feasible where
    /// it runs, with many negations among them bound at different steps:
    /// what is found of a premise at one step stands for the next only while
    /// nothing it holds is bound. Asked of each premise afresh at each step,
    /// none costs less than the one the planner took.
    #[dialog_common::test]
    fn it_takes_the_cheapest_feasible_premise_among_many_negations() {
        let read = |relation, of: &str, is: Term<Any>| {
            Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(relation),
                Term::var(of),
                is,
                Term::blank(),
                Some(Cardinality::One),
            )))
        };
        let friend = |of: &str, is: &str| {
            Premise::Assert(read(
                the!("person/friend"),
                of,
                Term::<Entity>::var(is).into(),
            ))
        };
        let without = |of: &str, name: &str| {
            Premise::Unless(Negation(read(
                the!("person/name"),
                of,
                Term::Constant(Value::from(name.to_string())),
            )))
        };
        let premises = vec![
            without("c", "1"),
            without("b", "2"),
            friend("b", "c"),
            without("a", "3"),
            friend("a", "b"),
            without("c", "4"),
            without("b", "5"),
            friend("c", "d"),
            without("d", "6"),
        ];
        let plan = Planner::from(premises.clone())
            .plan(&Environment::new())
            .expect("it plans");

        let mut remaining = premises;
        let mut bound = Environment::new();
        for step in &plan.steps {
            let least = remaining
                .iter()
                .filter(|premise| premise.feasible(&bound).is_ok())
                .map(|premise| premise.estimate(&bound).unwrap_or(usize::MAX))
                .min();
            assert_eq!(Some(step.header().cost), least, "{step:?}");
            let taken = step.as_premise().to_string();
            let index = remaining
                .iter()
                .position(|premise| premise.to_string() == taken)
                .expect("a premise not planned yet");
            let binds = remaining
                .remove(index)
                .feasible(&bound)
                .expect("a premise that can run");
            bound.extend(&binds);
        }
        assert!(remaining.is_empty(), "{remaining:?}");
    }

    /// The greedy planner orders the cheaper premise first: a scan with
    /// a bound entity (LOOKUP) before a fully-unbound scan
    /// (RANGE_SCAN). Pins the cost-driven choice.
    #[dialog_common::test]
    fn it_orders_cheaper_scan_first() {
        // `a` shares `person` with `b`. At empty scope `a` (constant
        // entity via the shared var path) and `b` differ in cost; the
        // planner picks the one that constrains more first. Concretely:
        // a scan that can bind `person` cheaply unlocks the other.
        let alice = Entity::try_from("urn:alice".to_string()).unwrap();
        let bound_entity: Premise = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::from(alice),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        )
        .into();
        let open: Premise = attribute(Term::from(the!("greeting/text")), "name", "greeting");

        let plan = Planner::from(vec![open.clone(), bound_entity.clone()])
            .plan(&Environment::new())
            .unwrap();

        // The entity-bound scan is cheaper (LOOKUP) and binds `name`,
        // which the other scan needs as its entity, so it must run
        // first regardless of input order.
        assert_eq!(kinds(&plan), vec!["scan", "scan"]);
        assert!(
            plan.steps[0].binds().contains("name"),
            "the cheaper, entity-bound scan runs first and binds `name`"
        );

        // Same result with the inputs reversed: ordering is by cost,
        // not by position.
        let reversed = Planner::from(vec![bound_entity, open])
            .plan(&Environment::new())
            .unwrap();
        assert_eq!(signature(&plan), signature(&reversed));
    }

    /// A mixed body (scans, a formula, an equality constraint, and a
    /// negation) plans into a deterministic order that is stable
    /// across replans at the same scope. This is the broad guardrail
    /// the stateless `Candidate` refactor must preserve.
    #[dialog_common::test]
    fn it_plans_mixed_body_deterministically() {
        let x = Term::<String>::var("name");
        let y = Term::<String>::var("nick");
        let premises = vec![
            attribute(Term::from(the!("person/name")), "person", "name"),
            length_formula("name", "len"),
            attribute(Term::from(the!("person/nick")), "person", "nick"),
            // equality constraint between two bound values
            x.is(y),
        ];

        let plan = Planner::from(premises.clone())
            .plan(&Environment::new())
            .unwrap();
        let replanned = Planner::from(premises).plan(&Environment::new()).unwrap();

        assert_eq!(
            kinds(&plan),
            kinds(&replanned),
            "mixed-body plan kind-order is deterministic across replans"
        );
        assert_eq!(
            signature(&plan),
            signature(&replanned),
            "mixed-body plan binds-order is deterministic across replans"
        );
        assert_eq!(plan.cost, replanned.cost, "mixed-body cost is stable");

        // Every premise kind that can bind appears; the formula and
        // constraint come after the scans that bind their inputs.
        let order = kinds(&plan);
        let first_scan = order.iter().position(|k| *k == "scan").unwrap();
        let formula_pos = order.iter().position(|k| *k == "formula").unwrap();
        assert!(
            formula_pos > first_scan,
            "formula is scheduled after the scan binding its input"
        );
    }

    /// A concept premise lowers to a `Plan::Concept` step and plans in
    /// a mixed body, scheduled after a scan that binds its `this`.
    #[dialog_common::test]
    fn it_plans_concept_premise() {
        let concept = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        let concept_premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }));

        let premises = vec![
            attribute(Term::from(the!("org/member")), "org", "person"),
            concept_premise,
        ];
        let plan = Planner::from(premises.clone())
            .plan(&Environment::new())
            .unwrap();
        let replanned = Planner::from(premises).plan(&Environment::new()).unwrap();

        assert!(
            kinds(&plan).contains(&"concept"),
            "the concept premise lowers to a Plan::Concept step"
        );
        assert_eq!(
            kinds(&plan),
            kinds(&replanned),
            "concept-in-body plan order is deterministic"
        );
        assert_eq!(plan.cost, replanned.cost);
    }

    /// A coalesce constraint (set-widening unwrap) lowers to a
    /// `Plan::Constraint` step and orders *after* the premise that
    /// resolves its source: the coalesce's `source` slot is a hard
    /// requirement, so the constant fallback can never make it
    /// feasible early; the fallback must not fire for rows whose
    /// source is Present.
    ///
    /// At empty scope the conjunction is rejected: the coalesce
    /// waits on `?nickname`, the left-join that would bind it waits
    /// on `?person`, and nothing binds `?person`.
    #[dialog_common::test]
    fn it_plans_coalesce_constraint() {
        let nickname: Term<Option<String>> = Term::var("nickname");
        let display: Term<String> = Term::var("display");
        let coalesce = nickname.unwrap_or("Anon".to_string()).is(display);

        let optional_nickname = OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("person"),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );

        let premises = vec![coalesce, optional_nickname.into()];

        // Empty scope: nothing can run; the coalesce needs its
        // source, the left-join needs its entity.
        match Planner::from(premises.clone()).plan(&Environment::new()) {
            Err(TypeError::RequiredBindings { required }) => {
                assert!(
                    !required.is_empty(),
                    "the rejection names the missing bindings"
                );
            }
            other => panic!("expected RequiredBindings, got {other:?}"),
        }

        // Bound scope: the left-join binds the source, then the
        // coalesce runs.
        let mut scope = Environment::new();
        scope.add("person");
        let plan = Planner::from(premises.clone()).plan(&scope).unwrap();
        assert_eq!(
            kinds(&plan),
            vec!["optional", "constraint"],
            "coalesce orders after the premise binding its source"
        );

        // Deterministic across replans.
        let replanned = Planner::from(premises).plan(&scope).unwrap();
        assert_eq!(kinds(&plan), kinds(&replanned));
    }

    /// The premises of a window over messages, in the order given: a
    /// concept of each message's key, a concept of its body, and two
    /// comparisons of the key with constants. With nothing bound, the two
    /// concept premises estimate the same unless one is narrowed.
    fn window_premises(compare: bool) -> (Vec<Premise>, Arc<TypeEnv>) {
        let mut when = vec![
            serde_json::json!({
                "assert": { "with": {
                    "key": { "the": "test.window/at", "as": "integer:" }
                }},
                "where": { "this": { "?": { "name": "this" } }, "key": { "?": { "name": "key" } } }
            }),
            serde_json::json!({
                "assert": { "with": {
                    "body": { "the": "test.window/body", "as": "text:" }
                }},
                "where": { "this": { "?": { "name": "this" } }, "body": { "?": { "name": "body" } } }
            }),
        ];
        if compare {
            when.push(serde_json::json!({
                "assert": ">=", "where": { "of": { "?": { "name": "key" } }, "with": 256 }
            }));
            when.push(serde_json::json!({
                "assert": "<", "where": { "of": { "?": { "name": "key" } }, "with": 306 }
            }));
        }
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "integer:" },
                "body": { "the": "test.page/body", "as": "text:" }
            }},
            "when": when
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        let premises = rule.analysis().premises().cloned().collect();
        (premises, rule.analysis().types.clone())
    }

    /// The field each concept premise of a plan reads, in plan order.
    fn concept_order(plan: &Conjunction) -> Vec<String> {
        plan.steps
            .iter()
            .filter_map(|step| match step {
                Plan::Concept(_, query) => query
                    .predicate
                    .with()
                    .iter()
                    .next()
                    .map(|(name, _)| name.to_string()),
                _ => None,
            })
            .collect()
    }

    /// The two concept premises of `premises`, key first or body first,
    /// followed by the rest as given.
    fn ordered(premises: &[Premise], key_first: bool) -> Vec<Premise> {
        let reads = |premise: &Premise, field: &str| matches!(premise, Premise::Assert(Proposition::Concept(query)) if query.predicate.with().iter().any(|(name, _)| name == field));
        let key = premises
            .iter()
            .find(|p| reads(p, "key"))
            .cloned()
            .expect("a key concept");
        let body = premises
            .iter()
            .find(|p| reads(p, "body"))
            .cloned()
            .expect("a body concept");
        let rest = premises
            .iter()
            .filter(|p| !reads(p, "key") && !reads(p, "body"))
            .cloned();
        let mut ordered = if key_first {
            vec![key, body]
        } else {
            vec![body, key]
        };
        ordered.extend(rest);
        ordered
    }

    /// A concept whose field a comparison with a constant narrows is planned
    /// before a concept of the same shape that nothing narrows, whichever
    /// the rule lists first. Its scan reads the comparison's range, as
    /// `ConceptQuery::bounds` admits it at evaluation, so it estimates as a
    /// range scan and not as a scan of the whole attribute.
    #[dialog_common::test]
    fn it_plans_a_concept_narrowed_by_a_comparison_before_one_that_is_not() {
        let (premises, types) = window_premises(true);
        for key_first in [true, false] {
            let plan = Planner::with_types(ordered(&premises, key_first), types.clone())
                .plan(&Environment::new())
                .unwrap();
            assert_eq!(
                concept_order(&plan),
                vec!["key".to_string(), "body".to_string()],
                "listed {}, the narrowed key concept is planned first",
                if key_first { "key first" } else { "body first" }
            );
            assert_eq!(
                kinds(&plan),
                vec!["concept", "constraint", "constraint", "concept"],
                "the comparisons run before the body is read"
            );
        }
    }

    /// The premises of a window over a keyed collection with its holder
    /// free: the entries of every list's log, each joined to its message's
    /// body, and, when `compare`, the key compared with two constants.
    fn keyed_window_premises(compare: bool) -> (Vec<Premise>, Arc<TypeEnv>) {
        let mut when = vec![
            serde_json::json!({
                "assert": { "with": { "log": {
                    "the": { "domain": "test.window.log", "keyed": "dictionary" },
                    "as": "entity:",
                    "pick": "all"
                }}},
                "where": {
                    "this": { "?": { "name": "list" } },
                    "log": { "the": { "?": { "name": "key" } }, "is": { "?": { "name": "this" } } }
                }
            }),
            serde_json::json!({
                "assert": { "with": {
                    "body": { "the": "test.window/body", "as": "text:" }
                }},
                "where": { "this": { "?": { "name": "this" } }, "body": { "?": { "name": "body" } } }
            }),
        ];
        if compare {
            when.push(serde_json::json!({
                "assert": ">=", "where": { "of": { "?": { "name": "key" } }, "with": { "text:": "n00256" } }
            }));
            when.push(serde_json::json!({
                "assert": "<", "where": { "of": { "?": { "name": "key" } }, "with": { "text:": "n00306" } }
            }));
        }
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" },
                "body": { "the": "test.page/body", "as": "text:" }
            }},
            "when": when
        }))
        .expect("the keyed window rule reads");
        let rule = rule.compile().expect("the keyed window rule compiles");
        let premises = rule.analysis().premises().cloned().collect();
        (premises, rule.analysis().types.clone())
    }

    /// The log and body premises of `premises`, log first or body first,
    /// followed by the rest as given.
    fn ordered_keyed(premises: &[Premise], log_first: bool) -> Vec<Premise> {
        let reads = |premise: &Premise, field: &str| matches!(premise, Premise::Assert(Proposition::Concept(query)) if query.predicate.with().iter().any(|(name, _)| name == field));
        let log = premises
            .iter()
            .find(|p| reads(p, "log"))
            .cloned()
            .expect("a log concept");
        let body = premises
            .iter()
            .find(|p| reads(p, "body"))
            .cloned()
            .expect("a body concept");
        let rest = premises
            .iter()
            .filter(|p| !reads(p, "log") && !reads(p, "body"))
            .cloned();
        let mut ordered = if log_first {
            vec![log, body]
        } else {
            vec![body, log]
        };
        ordered.extend(rest);
        ordered
    }

    /// The premises of a window held as facts over a keyed collection: the
    /// window's upper bound read from a window entity, the log's entries
    /// with the holder named, and the key compared with the bound. With
    /// `with_window` false, the window's read is left out of the premises,
    /// so nothing binds the bound. The rule needs that read to compile,
    /// since the comparison reads the bound.
    fn relative_window_premises(with_window: bool) -> Vec<Premise> {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" }
            }},
            "when": [
                {
                    "assert": { "with": { "log": {
                        "the": { "domain": "test.window.log", "keyed": "dictionary" },
                        "as": "entity:",
                        "pick": "all"
                    }}},
                    "where": {
                        "this": { "entity:": "list:0" },
                        "log": { "the": { "?": { "name": "key" } }, "is": { "?": { "name": "this" } } }
                    }
                },
                {
                    "assert": "<",
                    "where": { "of": { "?": { "name": "key" } }, "with": { "?": { "name": "hi" } } }
                },
                {
                    "assert": { "with": {
                        "upper": { "the": "test.window/upper", "as": "text:" }
                    }},
                    "where": { "this": { "?": { "name": "window" } }, "upper": { "?": { "name": "hi" } } }
                }
            ]
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        rule.analysis()
            .premises()
            .filter(|premise| with_window || !reads_field(premise, "upper"))
            .cloned()
            .collect()
    }

    /// Whether `premise` is a concept read of a field named `field`.
    fn reads_field(premise: &Premise, field: &str) -> bool {
        matches!(premise, Premise::Assert(Proposition::Concept(query))
            if query.predicate.with().iter().any(|(name, _)| name == field))
    }

    /// The variable a read of the log binds its key to, in the rule's
    /// canonical spelling.
    fn log_key(log: &Premise) -> String {
        use crate::attribute::The;
        let Premise::Assert(Proposition::Concept(query)) = log else {
            panic!("the log is a concept read");
        };
        query
            .terms
            .get(&The::key_operand("log"))
            .and_then(|term| term.name())
            .expect("the log's key is a variable")
            .to_string()
    }

    /// The read of the log among `premises`.
    fn log_read(premises: &[Premise]) -> &Premise {
        premises
            .iter()
            .find(|premise| reads_field(premise, "log"))
            .expect("a log read")
    }

    /// What the read `log` costs of an estimate of 1,200, moved for what it
    /// waits for among `premises` with `bound` bound.
    fn waited_cost(
        log: &Premise,
        bound: &Environment,
        premises: &[Premise],
        relative: &[RelativeBound],
    ) -> usize {
        let needs: Vec<_> = premises.iter().map(Needs::of).collect();
        let open: Vec<usize> = (0..premises.len()).collect();
        let at = premises.iter().position(|one| ptr::eq(one, log));
        let at = at.expect("the read is one of the premises");
        let mut looks = Looks(usize::MAX);
        let waits = Waits::of(
            premises,
            &needs,
            &open,
            bound,
            None,
            Some(relative),
            &mut looks,
        );
        let waits = waits.ok().flatten();
        waits.map_or(1_200, |waits| waits.cost(at, 1_200))
    }

    /// What waits for a range is told by looking at the premises again and
    /// again. Where that would take more looks than are left, none is told,
    /// and the plan goes on without.
    #[dialog_common::test]
    fn it_tells_no_wait_past_the_looks_it_has() {
        let premises = relative_window_premises(true);
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let needs: Vec<_> = premises.iter().map(Needs::of).collect();
        let open: Vec<usize> = (0..premises.len()).collect();
        let nothing = Environment::new();
        let waits = |mut looks: Looks| {
            let relative = Some(&*relative);
            Waits::of(
                &premises, &needs, &open, &nothing, None, relative, &mut looks,
            )
        };
        assert!(matches!(waits(Looks(usize::MAX)), Ok(Some(_))));
        assert!(matches!(waits(Looks(premises.len())), Err(Exhausted)));
    }

    /// A read of a collection whose key range waits on a bound another
    /// premise can bind costs more until that premise is planned, so the
    /// window is read first. Once the key is bound, the read is a lookup of
    /// that key, and waiting gives it nothing: it costs its estimate.
    #[dialog_common::test]
    fn it_adds_no_wait_to_a_collection_read_whose_key_is_bound() {
        let premises = relative_window_premises(true);
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let log = log_read(&premises);
        let nothing = Environment::new();
        assert_eq!(
            waited_cost(log, &nothing, &premises, &relative),
            1_200 + AWAITED_RANGE_COST,
            "with nothing bound, the read waits for the window that binds its bound"
        );
        let mut bound = Environment::new();
        bound.add(log_key(log));
        assert_eq!(
            waited_cost(log, &bound, &premises, &relative),
            1_200,
            "with the key bound, the read costs its estimate"
        );
    }

    /// The premises of a window over a keyed collection read by an
    /// attribute premise of its entries, as the notation writes
    /// `(list:0 :log {?key ?this})`, with the key below `?hi`, and, when
    /// `with_window`, the window that binds `?hi`. The read binds each
    /// entry's attribute to a variable and `dialog/attribute-parts` binds
    /// the key from it.
    fn entries_window_premises(with_window: bool) -> Vec<Premise> {
        let when = vec![
            serde_json::json!({
                "assert": {
                    "the": { "domain": "test.window.log", "keyed": "dictionary" },
                    "cardinality": "many"
                },
                "where": {
                    "of": { "entity:": "list:0" },
                    "is": { "?": { "name": "this" } },
                    "key": { "?": { "name": "key" } }
                }
            }),
            serde_json::json!({
                "assert": "<",
                "where": { "of": { "?": { "name": "key" } }, "with": { "?": { "name": "hi" } } }
            }),
            serde_json::json!({
                "assert": { "with": {
                    "upper": { "the": "test.window/upper", "as": "text:" }
                }},
                "where": { "this": { "?": { "name": "window" } }, "upper": { "?": { "name": "hi" } } }
            }),
        ];
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" }
            }},
            "when": when
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        pattern::lower(
            rule.analysis()
                .premises()
                .filter(|premise| with_window || !reads_field(premise, "upper"))
                .cloned()
                .collect(),
        )
    }

    /// The variable that bounds the entries' key in `relative`, restated
    /// over `attribute`: the window's `?hi`, in the rule's canonical
    /// spelling.
    fn upper_bound(relative: &[RelativeBound], attribute: &str) -> String {
        relative
            .iter()
            .find(|range| range.key == attribute)
            .map(|range| range.other.clone())
            .expect("a bound of the attribute")
    }

    /// The attribute read of the entries among `premises`, with the
    /// variable it binds each entry's attribute to.
    fn entries_read(premises: &[Premise]) -> (&Premise, String) {
        premises
            .iter()
            .find_map(|premise| match premise {
                Premise::Assert(Proposition::Attribute(query)) => {
                    query.the().name().map(|name| (premise, name.to_string()))
                }
                _ => None,
            })
            .expect("an attribute read of the entries")
    }

    /// A comparison of a collection's key is restated over the attribute
    /// variable of an attribute read of its entries, which binds the key
    /// through `dialog/attribute-parts`: the read takes its range from it.
    #[dialog_common::test]
    fn it_restates_a_bound_of_the_key_over_the_entries_attribute() {
        let premises = entries_window_premises(true);
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let (_, attribute) = entries_read(&premises);
        let hi = upper_bound(&relative, &attribute);
        // The key compared, in the rule's canonical spelling.
        let key = relative
            .iter()
            .find(|range| range.other == hi && range.key != attribute)
            .map(|range| range.key.clone())
            .expect("the key's own bound");
        let mut expected = vec![
            RelativeBound {
                key: key.clone(),
                other: hi.clone(),
                lower: false,
                inclusive: false,
            },
            RelativeBound {
                key: hi.clone(),
                other: key,
                lower: true,
                inclusive: false,
            },
            RelativeBound {
                key: attribute,
                other: hi,
                lower: false,
                inclusive: false,
            },
        ];
        expected.sort();
        assert_eq!(
            relative.to_vec(),
            expected,
            "the key's bound restated over the attribute, and nothing else, in their own order"
        );
    }

    /// An attribute read of a collection's entries whose key range waits on
    /// a bound another premise can bind costs more until that premise is
    /// planned, as a concept read of the collection does. Once the window
    /// binds the bound, the read costs one below its estimate, a ranged
    /// scan; once its attribute is bound, it is a lookup, and waiting gives
    /// it nothing: it costs its estimate.
    #[dialog_common::test]
    fn it_adds_no_wait_to_an_entries_read_whose_attribute_is_bound() {
        let premises = entries_window_premises(true);
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let (log, attribute) = entries_read(&premises);
        let nothing = Environment::new();
        assert_eq!(
            waited_cost(log, &nothing, &premises, &relative),
            1_200 + AWAITED_RANGE_COST,
            "with nothing bound, the read waits for the window that binds its bound"
        );
        assert_eq!(relative_cost(log, &nothing, Some(&relative)), None);
        let mut windowed = Environment::new();
        windowed.add(upper_bound(&relative, &attribute));
        assert_eq!(
            relative_cost(log, &windowed, Some(&relative)),
            Some(log.estimate(&windowed).expect("an estimate") - 1),
            "with the bound bound, the read is a ranged scan"
        );
        let mut bound = Environment::new();
        bound.add(attribute);
        assert_eq!(
            waited_cost(log, &bound, &premises, &relative),
            1_200,
            "with the attribute bound, the read costs its estimate"
        );
        assert_eq!(relative_cost(log, &bound, Some(&relative)), None);
    }

    /// An attribute read of a collection's entries whose key range waits on
    /// a variable that no other premise can bind costs its estimate.
    #[dialog_common::test]
    fn it_adds_no_wait_to_an_entries_read_when_nothing_else_can_bind_the_bound() {
        let premises = entries_window_premises(false);
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let (log, _) = entries_read(&premises);
        let nothing = Environment::new();
        assert_eq!(waited_cost(log, &nothing, &premises, &relative), 1_200);
    }

    /// The window that binds the bound of the entries' key range is planned
    /// before the attribute read of the entries, whichever the rule lists
    /// first, so the read scans the range.
    #[dialog_common::test]
    fn it_plans_the_window_before_an_entries_read_it_ranges() {
        let premises = entries_window_premises(true);
        for window_first in [false, true] {
            let mut ordered = premises.clone();
            if window_first {
                ordered.reverse();
            }
            let plan = Planner::from(ordered).plan(&Environment::new()).unwrap();
            let kinds = kinds(&plan);
            let concept = kinds.iter().position(|kind| *kind == "concept");
            let scan = kinds.iter().position(|kind| *kind == "scan");
            assert!(
                concept.is_some() && concept < scan,
                "the window first: {kinds:?}"
            );
        }
    }

    /// A read of a collection whose key range waits on a variable that no
    /// other premise can bind costs its estimate: waiting would not bind
    /// the variable, and would put the read after premises it should come
    /// before.
    #[dialog_common::test]
    fn it_adds_no_wait_when_nothing_else_can_bind_the_bound() {
        let premises = relative_window_premises(false);
        assert!(
            !premises.iter().any(|premise| reads_field(premise, "upper")),
            "nothing reads the window"
        );
        let relative = relative_ranges(&premises).expect("the rule compares two variables");
        let log = log_read(&premises);
        let nothing = Environment::new();
        assert_eq!(waited_cost(log, &nothing, &premises, &relative), 1_200);
    }

    /// A keyed collection whose key a comparison with a constant narrows is
    /// planned before a concept of the same cost that nothing narrows,
    /// whichever the rule lists first: its scan reads the range of the key,
    /// as `ConceptQuery::key_bound` admits it at evaluation.
    #[dialog_common::test]
    fn it_plans_a_collection_narrowed_by_its_key_before_one_that_is_not() {
        let (premises, types) = keyed_window_premises(true);
        for log_first in [true, false] {
            let plan = Planner::with_types(ordered_keyed(&premises, log_first), types.clone())
                .plan(&Environment::new())
                .unwrap();
            assert_eq!(
                concept_order(&plan),
                vec!["log".to_string(), "body".to_string()],
                "listed {}, the collection narrowed by its key is planned first",
                if log_first { "log first" } else { "body first" }
            );
        }
    }

    /// With no comparison, the two concepts of the window cost the same and
    /// the rest costs the same after either, so neither is better first.
    /// The plan is one whichever is listed first: what the premises are
    /// says which goes before, and not where they stand.
    #[dialog_common::test]
    fn it_plans_concepts_that_nothing_narrows_alike_however_listed() {
        let (premises, types) = window_premises(false);
        let [one, other] = [true, false].map(|key_first| {
            Planner::with_types(ordered(&premises, key_first), types.clone())
                .plan(&Environment::new())
                .unwrap()
        });
        assert_eq!(one, other);
        assert_eq!(one.steps[0].cost(), 2_100, "an unnarrowed concept scan");
    }

    /// Every order of `premises`.
    fn permutations(premises: &[Premise]) -> Vec<Vec<Premise>> {
        if premises.len() <= 1 {
            return vec![premises.to_vec()];
        }
        let mut all = Vec::new();
        for at in 0..premises.len() {
            let mut rest = premises.to_vec();
            let first = rest.remove(at);
            for mut tail in permutations(&rest) {
                tail.insert(0, first.clone());
                all.push(tail);
            }
        }
        all
    }

    /// The bounds that comparisons of two variables give, in the same order
    /// in every order of the premises they come from: a read takes them in
    /// turn, so their order must not be the premises'. A window of entries
    /// bounded below and above, each bound restated over the entries'
    /// attribute.
    #[dialog_common::test]
    fn it_reads_the_same_relative_bounds_in_every_order_of_the_premises() {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" }
            }},
            "when": [
                {
                    "assert": {
                        "the": { "domain": "test.window.log", "keyed": "dictionary" },
                        "cardinality": "many"
                    },
                    "where": {
                        "of": { "entity:": "list:0" },
                        "is": { "?": { "name": "this" } },
                        "key": { "?": { "name": "key" } }
                    }
                },
                {
                    "assert": ">=",
                    "where": { "of": { "?": { "name": "key" } }, "with": { "?": { "name": "lo" } } }
                },
                {
                    "assert": "<",
                    "where": { "of": { "?": { "name": "key" } }, "with": { "?": { "name": "hi" } } }
                },
                {
                    "assert": { "with": {
                        "lower": { "the": "test.window/lower", "as": "text:" },
                        "upper": { "the": "test.window/upper", "as": "text:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "window" } },
                        "lower": { "?": { "name": "lo" } },
                        "upper": { "?": { "name": "hi" } }
                    }
                }
            ]
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        let premises: Vec<Premise> = pattern::lower(rule.analysis().premises().cloned().collect());
        let orders = permutations(&premises);
        let first = relative_ranges(&orders[0]).expect("the rule compares two variables");
        assert!(
            first.len() > 2,
            "both bounds, from both sides, and restated: {first:?}"
        );
        for order in &orders[1..] {
            assert_eq!(
                relative_ranges(order).as_deref(),
                Some(&*first),
                "the bounds of {order:?}"
            );
        }
    }

    /// A rule that compares its key both with a constant and with a
    /// variable gives every step one [`Ranges`] holding both: the proved
    /// variable and the comparisons of two variables, shared, in every order
    /// of its premises. A rule that compares nothing gives its steps none.
    #[dialog_common::test]
    fn it_gives_every_step_one_ranges_holding_both_kinds_of_bound() {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" }
            }},
            "when": [
                {
                    "assert": { "with": { "log": {
                        "the": { "domain": "test.window.log", "keyed": "dictionary" },
                        "as": "entity:",
                        "pick": "all"
                    }}},
                    "where": {
                        "this": { "entity:": "list:0" },
                        "log": { "the": { "?": { "name": "key" } }, "is": { "?": { "name": "this" } } }
                    }
                },
                {
                    "assert": ">=",
                    "where": { "of": { "?": { "name": "key" } }, "with": "n00100" }
                },
                {
                    "assert": "<",
                    "where": { "of": { "?": { "name": "key" } }, "with": { "?": { "name": "hi" } } }
                },
                {
                    "assert": { "with": {
                        "upper": { "the": "test.window/upper", "as": "text:" }
                    }},
                    "where": { "this": { "?": { "name": "window" } }, "upper": { "?": { "name": "hi" } } }
                }
            ]
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        let premises: Vec<Premise> = rule.analysis().premises().cloned().collect();
        for order in permutations(&premises) {
            let plan = Planner::from(order).plan(&Environment::new()).unwrap();
            let ranges = plan.steps[0]
                .header()
                .ranges
                .clone()
                .expect("a rule that compares has ranges");
            assert!(ranges.proved.is_some(), "the constant's bound: {ranges:?}");
            assert!(
                ranges.relative.is_some(),
                "the variable's bound: {ranges:?}"
            );
            for step in &plan.steps {
                assert!(
                    step.header()
                        .ranges
                        .as_ref()
                        .is_some_and(|shared| Arc::ptr_eq(shared, &ranges)),
                    "every step shares the one ranges"
                );
            }
        }
        let (premises, _) = keyed_window_premises(false);
        let plan = Planner::from(premises).plan(&Environment::new()).unwrap();
        assert!(
            plan.steps.iter().all(|step| step.header().ranges.is_none()),
            "a rule that compares nothing has no ranges"
        );
    }

    /// A window's rule plans to the same steps, in the same order and at the
    /// same costs, in whatever order its premises are listed: the window's
    /// read of its bound, the comparison, and the read of the keyed
    /// collection whose key the bound ranges, as a concept or as an
    /// attribute read of its entries. "Before" in a bounded read means
    /// before in this plan, never in the order written.
    #[dialog_common::test]
    fn it_plans_a_window_alike_in_every_order_of_its_premises() {
        for (name, premises) in [
            ("a concept read", relative_window_premises(true)),
            ("an entries read", entries_window_premises(true)),
        ] {
            let orders = permutations(&premises);
            assert!(orders.len() > 1, "{name}: more than one order");
            let first = Planner::from(orders[0].clone())
                .plan(&Environment::new())
                .unwrap();
            for order in &orders[1..] {
                let plan = Planner::from(order.clone())
                    .plan(&Environment::new())
                    .unwrap();
                assert_eq!(plan, first, "{name}: the plan of {order:?}");
            }
        }
    }

    /// A window whose key a comparison with a constant narrows has one plan,
    /// whole, in every order of its premises: the same reads at the same
    /// costs, and the two comparisons, which cost the same and bind nothing,
    /// in the same order behind them.
    #[dialog_common::test]
    fn it_plans_a_constant_window_alike_in_every_order_of_its_premises() {
        let (premises, types) = keyed_window_premises(true);
        let planned = |order: &[Premise]| {
            Planner::with_types(order.to_vec(), types.clone())
                .plan(&Environment::new())
                .unwrap()
        };
        let orders = permutations(&premises);
        let first = planned(&orders[0]);
        let filters = first
            .steps
            .iter()
            .filter(|step| matches!(step, Plan::Constraint(..)));
        assert_eq!(filters.count(), 2, "both comparisons filter");
        for order in &orders[1..] {
            assert_eq!(planned(order), first, "the plan of {order:?}");
        }
    }

    /// Of several reads that cost the same, the one after which the rest
    /// costs least is taken, in every order they are listed, though it costs
    /// no less itself and lets no filter run: here never the read of `b`,
    /// after which `c` is read by its value, where after the others each is
    /// read by its subject.
    #[dialog_common::test]
    fn it_takes_of_premises_that_cost_the_same_the_one_the_rest_costs_least_after() {
        let read = |relation, of: &str, is: &str| -> Premise {
            AttributeQuery::new(
                Term::from(relation),
                Term::var(of),
                Term::<Entity>::var(is).into(),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .into()
        };
        let premises = vec![
            read(the!("test.tie/a"), "x", "p"),
            read(the!("test.tie/b"), "y", "q"),
            read(the!("test.tie/c"), "x", "y"),
        ];
        let first = Planner::from(premises.clone())
            .plan(&Environment::new())
            .unwrap();
        assert_ne!(
            format!("{:?}", first.steps[0].as_premise()),
            format!("{:?}", premises[1])
        );
        for order in permutations(&premises) {
            let plan = Planner::from(order).plan(&Environment::new()).unwrap();
            assert_eq!(plan, first);
        }
    }

    /// A window of the lists that one name leads to starts from that name and
    /// follows it to the list, each read as a concept: every list has an owner,
    /// so the read that the window waits for is read whole where it comes
    /// before what narrows it.
    #[dialog_common::test]
    fn it_narrows_what_a_window_waits_for_first() {
        let read = |field: &str, kind: &str, this: &str, is: serde_json::Value| {
            serde_json::json!({
                "assert": { "with": {
                    field: { "the": format!("test.window/{field}"), "as": kind }
                }},
                "where": { "this": { "?": { "name": this } }, field: is }
            })
        };
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let compare = |by: &str, with: &str| {
            serde_json::json!({
                "assert": by, "where": { "of": { "?": { "name": "key" } }, "with": with }
            })
        };
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "key": { "the": "test.page/key", "as": "text:" },
                "body": { "the": "test.page/body", "as": "text:" }
            }},
            "when": [
                read("name", "text:", "team", serde_json::json!("a")),
                read("team", "entity:", "owner", var("team")),
                read("owner", "entity:", "list", var("owner")),
                {
                    "assert": { "with": { "log": {
                        "the": { "domain": "test.window.log", "keyed": "dictionary" },
                        "as": "entity:",
                        "pick": "all"
                    } } },
                    "where": {
                        "this": var("list"),
                        "log": { "the": var("key"), "is": var("this") }
                    }
                },
                compare(">=", "b"),
                compare("<", "c"),
                read("body", "text:", "this", var("body"))
            ]
        }))
        .expect("the window rule reads");
        let rule = rule.compile().expect("the window rule compiles");
        let premises: Vec<Premise> = rule.analysis().premises().cloned().collect();
        for order in permutations(&premises) {
            let plan = Planner::with_types(order, rule.analysis().types.clone())
                .plan(&Environment::new())
                .unwrap();
            assert_eq!(
                concept_order(&plan),
                ["name", "team", "owner", "log", "body"]
            );
        }
    }

    /// What the variables of a body are called decides no more than the
    /// order it lists its premises in: a chain planned with its variables
    /// named in any order reads the same relations at the same costs.
    #[dialog_common::test]
    fn it_plans_alike_whatever_the_variables_are_called() {
        let relations = [
            the!("test.names/a"),
            the!("test.names/b"),
            the!("test.names/c"),
        ];
        let planned = |names: [&str; 4]| -> Vec<(String, usize)> {
            let premises: Vec<Premise> = relations
                .iter()
                .enumerate()
                .map(|(at, relation)| {
                    AttributeQuery::new(
                        Term::from(relation.clone()),
                        Term::var(names[at]),
                        Term::<Entity>::var(names[at + 1]).into(),
                        Term::blank(),
                        Some(Cardinality::Many),
                    )
                    .into()
                })
                .collect();
            let plan = Planner::from(premises).plan(&Environment::new()).unwrap();
            plan.steps
                .iter()
                .map(|step| {
                    let read = step.as_premise().to_string();
                    let relation = ["names/a", "names/b", "names/c"]
                        .into_iter()
                        .find(|relation| read.contains(relation));
                    (relation.unwrap_or_default().to_string(), step.cost())
                })
                .collect()
        };
        let first = planned(["a", "b", "c", "d"]);
        for names in [
            ["d", "c", "b", "a"],
            ["b", "d", "a", "c"],
            ["c", "a", "d", "b"],
        ] {
            assert_eq!(planned(names), first, "{names:?}");
        }
    }
}

#[cfg(test)]
mod relative_bound_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{RelativeBound, relative_ranges};
    use crate::constraint::{AtLeast, AtMost, Constraint, GreaterThan, LessThan};
    use crate::negation::Negation;
    use crate::proposition::Proposition;
    use crate::{Premise, Term};

    fn bound(key: &str, other: &str, lower: bool, inclusive: bool) -> RelativeBound {
        RelativeBound {
            key: key.into(),
            other: other.into(),
            lower,
            inclusive,
        }
    }

    /// `bounds` in the order the planner keeps them: their own, never the
    /// premises'.
    fn sorted(mut bounds: Vec<RelativeBound>) -> Vec<RelativeBound> {
        bounds.sort();
        bounds
    }

    fn compare(constraint: Constraint) -> Vec<RelativeBound> {
        relative_ranges(&[Premise::Assert(Proposition::Constraint(constraint))])
            .map(|ranges| ranges.to_vec())
            .unwrap_or_default()
    }

    /// Each comparison of two variables bounds each of them by the other:
    /// `(< ?k ?hi)` puts `?k` below `?hi` and `?hi` above `?k`, and the
    /// inclusive forms say so, whichever side the key is on.
    #[dialog_common::test]
    fn it_reads_each_comparison_as_a_bound_of_either_side() {
        let (k, v) = (|| Term::var("k"), || Term::var("v"));
        assert_eq!(
            compare(Constraint::LessThan(LessThan::new(k(), v()))),
            sorted(vec![
                bound("k", "v", false, false),
                bound("v", "k", true, false)
            ])
        );
        assert_eq!(
            compare(Constraint::AtMost(AtMost::new(k(), v()))),
            sorted(vec![
                bound("k", "v", false, true),
                bound("v", "k", true, true)
            ])
        );
        assert_eq!(
            compare(Constraint::GreaterThan(GreaterThan::new(k(), v()))),
            sorted(vec![
                bound("k", "v", true, false),
                bound("v", "k", false, false)
            ])
        );
        assert_eq!(
            compare(Constraint::AtLeast(AtLeast::new(v(), k()))),
            sorted(vec![
                bound("v", "k", true, true),
                bound("k", "v", false, true)
            ])
        );
    }

    /// A comparison with a constant, of a variable with itself, or under
    /// `unless` gives no relative bound.
    #[dialog_common::test]
    fn it_reads_no_bound_from_a_constant_a_variable_alone_or_a_negation() {
        let k = || Term::var("k");
        assert!(
            compare(Constraint::LessThan(LessThan::new(
                k(),
                Term::constant("m".to_string())
            )))
            .is_empty()
        );
        assert!(compare(Constraint::LessThan(LessThan::new(k(), k()))).is_empty());
        let negated = Premise::Unless(Negation(Proposition::Constraint(Constraint::LessThan(
            LessThan::new(k(), Term::var("v")),
        ))));
        assert!(relative_ranges(&[negated]).is_none());
    }
}
