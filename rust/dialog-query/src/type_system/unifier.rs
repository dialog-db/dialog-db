//! Unifier-internal type representation and unification.
//!
//! This submodule owns everything that needs to talk about
//! per-rule type variables: [`VarId`] allocation, the
//! [`Type`] enum with its `Static`/`Variable` distinction, and
//! the [`Context`] that drives unification.
//!
//! Variables never escape into the user-facing
//! [`StaticType`]. Lifting between layers happens via [`lift`]
//! and [`Context::infer`].

use crate::corpus::Type as ValueType;
use crate::type_system::Primitive;
use crate::type_system::Type as StaticType;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::mem::{replace, take};

/// A unique identifier for a type variable within a unification
/// context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VarId(u32);

/// Unifier-internal type: either a static
/// [user-facing type](StaticType) or a fresh type variable.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Type {
    /// A static, user-facing type lifted into the unifier domain.
    Static(StaticType),
    /// A type variable allocated by a [`Context`].
    Variable(VarId),
}

impl Type {
    /// Build a static primitive type, wrapped for unification.
    pub fn primitive(vt: ValueType) -> Self {
        Type::Static(StaticType::from(vt))
    }

    /// Build a static optional primitive, wrapped for unification.
    pub fn optional(vt: ValueType) -> Self {
        Type::Static(StaticType::from(vt).optional())
    }
}

/// Lift a static [user-facing type](StaticType) into the unifier
/// domain. Always wraps in [`Type::Static`].
pub fn lift(ty: &StaticType) -> Type {
    Type::Static(ty.clone())
}

/// Errors raised by unification.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum UnifyError {
    /// Two types' primitive constraint sets have empty
    /// intersection: no shape can satisfy both.
    #[error("constraint conflict between {left} and {right}")]
    ConstraintConflict {
        /// The narrower side.
        left: Primitive,
        /// The other narrower side.
        right: Primitive,
    },
    /// Occurs check: unifying a variable with a type that
    /// transitively contains the variable would produce an
    /// infinite type. Reserved for future recursive types.
    #[error("occurs check failed for variable {var:?}")]
    OccursCheck {
        /// The offending variable.
        var: VarId,
    },
    /// A `Coalesce` source type was expected to be set-widened
    /// with `Nothing` but is not. Raised by
    /// [`Coalesce::validate`](crate::constraint::Coalesce::validate).
    #[error("Coalesce source is not Optional")]
    SourceNotOptional,
}

/// Per-rule unification context. Tracks the substitution map,
/// per-variable constraints, named variables in lexical scope,
/// and a fresh-id counter.
#[derive(Debug, Clone, Default)]
pub struct Context {
    /// Substitution: variable → resolved (or partially-resolved)
    /// type. Updated in-place by [`Self::unify`].
    substitution: HashMap<VarId, Type>,
    /// Per-variable primitive constraint.
    constraints: HashMap<VarId, Primitive>,
    /// Lexically-scoped name → `VarId` map; ensures that the same
    /// name within a scope refers to the same variable.
    names: HashMap<String, VarId>,
    /// What moved since it was last asked ([`Self::each_moved`]), kept from
    /// [`FEW`] names on. A context of fewer looks at each of them.
    moved: Option<Moved>,
    /// Counter for fresh `VarId` allocation within this context.
    next_id: u32,
    /// Whether the unification under way meets number types as sets of
    /// values ([`Self::unify_values`]) rather than as disjoint types.
    by_value: bool,
}

/// How many names are looked at one by one for what moved: more than all but
/// few rules have.
pub(crate) const FEW: usize = 32;

fn most() -> usize {
    #[cfg(test)]
    if let Some(set) = few::set() {
        return set;
    }
    FEW
}

/// The variables whose type may have moved.
#[derive(Debug, Clone)]
struct Moved {
    /// The name of each variable that has one.
    called: HashMap<VarId, String>,
    vars: Vec<VarId>,
    /// Whether any may have: before the first ask, and once a variable was
    /// linked to another, so that what moves one moves the other.
    all: bool,
    linked: bool,
}

impl Context {
    /// Create an empty context.
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocate a fresh `VarId` with the given constraint.
    pub fn fresh(&mut self, constraint: Primitive) -> VarId {
        let id = VarId(self.next_id);
        self.next_id += 1;
        self.constraints.insert(id, constraint);
        id
    }

    /// Allocate a fresh anonymous variable type with constraint
    /// [`Primitive::ALL`].
    pub fn fresh_var(&mut self) -> Type {
        Type::Variable(self.fresh(Primitive::ALL))
    }

    /// Look up or allocate the `VarId` associated with a name in
    /// this scope. The first call for a given name allocates with
    /// the maximally-permissive constraint [`Primitive::ANY`]:
    /// includes `Nothing`, so optionality can survive unification.
    /// Narrowing happens when slot kinds without `Nothing` unify
    /// against the variable.
    /// Later calls return the same id.
    pub fn var_for_name(&mut self, name: &str) -> VarId {
        if let Some(id) = self.names.get(name) {
            return *id;
        }
        let id = self.fresh(Primitive::ANY);
        self.names.insert(name.to_string(), id);
        if let Some(moved) = &mut self.moved {
            moved.called.insert(id, name.to_string());
            moved.vars.push(id);
        } else if self.names.len() > most() {
            let called = self.names.iter();
            self.moved = Some(Moved {
                called: called.map(|(name, var)| (*var, name.clone())).collect(),
                vars: Vec::new(),
                all: true,
                linked: self.links(),
            });
        }
        id
    }

    /// Give `each` the named variables whose type may have moved since this
    /// was last asked, in the order of their names. Asked after each premise
    /// of a rule, it is as long as what the premise says and not as the rule,
    /// where the rule has more than a [`FEW`]. Once a variable is linked to
    /// another it is every one of them.
    pub(crate) fn each_moved(&mut self, mut each: impl FnMut(&Self, &str, VarId)) {
        let vars = match &mut self.moved {
            Some(moved) => {
                let vars = take(&mut moved.vars);
                let all = replace(&mut moved.all, moved.linked);
                (!all).then_some(vars)
            }
            None => None,
        };
        let mut names: Vec<(&str, VarId)> = match (&self.moved, vars) {
            (Some(moved), Some(vars)) => vars
                .into_iter()
                .filter_map(|var| Some((moved.called.get(&var)?.as_str(), var)))
                .collect(),
            _ => {
                let names = self.names.iter();
                names.map(|(name, var)| (name.as_str(), *var)).collect()
            }
        };
        names.sort_by_key(|(name, _)| *name);
        names.dedup();
        for (name, var) in names {
            each(self, name, var);
        }
    }

    /// Whether a variable is linked to another.
    fn links(&self) -> bool {
        let mut resolved = self.substitution.values();
        resolved.any(|ty| matches!(ty, Type::Variable(_)))
    }

    /// Say what `var`, which stands for itself, resolves to.
    fn substitute(&mut self, var: VarId, ty: Type) -> Option<Type> {
        if let Some(moved) = &mut self.moved {
            match &ty {
                Type::Variable(_) => (moved.linked, moved.all) = (true, true),
                Type::Static(_) => moved.vars.push(var),
            }
        }
        self.substitution.insert(var, ty)
    }

    /// Say what `var`, which stands for itself, may be.
    fn constrain(&mut self, var: VarId, constraint: Primitive) {
        if let Some(moved) = &mut self.moved {
            moved.vars.push(var);
        }
        self.constraints.insert(var, constraint);
    }

    /// Iterate over `(name, VarId)` pairs for every named variable
    /// allocated in this context. The order is unspecified.
    pub fn named_vars(&self) -> impl Iterator<Item = (&String, &VarId)> {
        self.names.iter()
    }

    /// Look up the constraint for a variable. Returns
    /// [`Primitive::ALL`] if the variable is unknown to this
    /// context.
    pub fn constraint(&self, var: VarId) -> Primitive {
        self.constraints
            .get(&var)
            .copied()
            .unwrap_or(Primitive::ALL)
    }

    /// Resolve a [`Type`] to its current form under the
    /// substitution, recursively following any variables that have
    /// been bound until reaching a static type or an unbound
    /// variable.
    pub fn resolve(&self, ty: &Type) -> Type {
        match ty {
            Type::Static(s) => Type::Static(s.clone()),
            Type::Variable(id) => {
                if let Some(resolved) = self.substitution.get(id) {
                    self.resolve(resolved)
                } else {
                    Type::Variable(*id)
                }
            }
        }
    }

    /// Walk the substitution following variable-to-variable links
    /// (union-find style), returning the canonical [`VarId`] for
    /// the chain. Stops at the first non-variable substitution or
    /// at an unsubstituted variable.
    fn root(&self, mut id: VarId) -> VarId {
        while let Some(Type::Variable(next)) = self.substitution.get(&id) {
            if *next == id {
                break;
            }
            id = *next;
        }
        id
    }

    /// Robinson unification with constraint propagation. Updates
    /// `self` in-place and returns the *unified type* — the
    /// principal meet of the two sides — so the result of every
    /// unification flows to the caller instead of being discarded:
    ///
    /// - variable / variable: the canonical variable of the merged
    ///   chain (its constraint is the met constraint);
    /// - variable / static: the narrowed static the variable now
    ///   resolves to;
    /// - static / static: the meet of the two statics.
    ///
    /// Returns `Err` on constraint conflict (an empty meet).
    ///
    /// Static types intersect via [`StaticType::intersect`], which
    /// meets both memberships and refinements. Variables carry
    /// a [`Primitive`] constraint that's intersected with the
    /// primitive part of any concrete type they're unified with.
    pub fn unify(&mut self, a: &Type, b: &Type) -> Result<Type, UnifyError> {
        self.by_value = false;
        self.unify_inner(a, b)
    }

    /// [`Self::unify`] where the two sides are reads of one value: number
    /// types meet as the sets of numbers they hold
    /// ([`Primitive::meet_values`]), so a natural read and an integer read
    /// of one variable meet as a natural, where [`Self::unify`] refuses
    /// them. A formula scheme's bounds unify by [`Self::unify`].
    pub fn unify_values(&mut self, a: &Type, b: &Type) -> Result<Type, UnifyError> {
        self.by_value = true;
        let unified = self.unify_inner(a, b);
        self.by_value = false;
        unified
    }

    fn meet(&self, a: Primitive, b: Primitive) -> Option<Primitive> {
        if self.by_value {
            a.meet_values(b)
        } else {
            a.intersect(b)
        }
    }

    fn meet_static(&self, a: &StaticType, b: &StaticType) -> Option<StaticType> {
        if self.by_value {
            a.meet_values(b)
        } else {
            a.intersect(b)
        }
    }

    /// Makes `var` be of `ty`, a type that is within what it is of so far,
    /// and says whether that is another type than it was of.
    pub fn narrow(&mut self, var: VarId, ty: StaticType) -> bool {
        let root = self.root(var);
        self.constrain(root, ty.primitive_part());
        let ty = Type::Static(ty);
        self.substitute(root, ty.clone()) != Some(ty)
    }

    fn unify_inner(&mut self, a: &Type, b: &Type) -> Result<Type, UnifyError> {
        match (a, b) {
            (Type::Variable(x), Type::Variable(y)) => {
                let x = self.root(*x);
                let y = self.root(*y);
                if x == y {
                    return Ok(Type::Variable(x));
                }
                // If either side has already been resolved to a
                // static, narrow the other variable to that static,
                // then link the two: they stay one variable, so a
                // static a later premise contributes to either one
                // reaches the other. A scheme variable a polymorphic
                // literal resolves to the whole numeric set would
                // otherwise split its cells into separate variables,
                // and a field typing one of them would never type the
                // rest.
                let xs = self.substitution.get(&x).cloned();
                let ys = self.substitution.get(&y).cloned();
                let resolved = match (xs, ys) {
                    (Some(Type::Static(sx)), _) => {
                        Some(self.unify_inner(&Type::Static(sx), &Type::Variable(y))?)
                    }
                    (_, Some(Type::Static(sy))) => {
                        Some(self.unify_inner(&Type::Variable(x), &Type::Static(sy))?)
                    }
                    _ => None,
                };
                if let Some(resolved) = resolved {
                    let merged = self.meet(self.constraint(x), self.constraint(y)).ok_or(
                        UnifyError::ConstraintConflict {
                            left: self.constraint(x),
                            right: self.constraint(y),
                        },
                    )?;
                    self.constrain(x, merged);
                    self.constrain(y, merged);
                    self.substitute(x, resolved.clone());
                    self.substitute(y, Type::Variable(x));
                    return Ok(resolved);
                }
                let cx = self.constraint(x);
                let cy = self.constraint(y);
                let merged = self.meet(cx, cy).ok_or(UnifyError::ConstraintConflict {
                    left: cx,
                    right: cy,
                })?;
                self.constrain(x, merged);
                self.constrain(y, merged);
                self.substitute(y, Type::Variable(x));
                Ok(Type::Variable(x))
            }
            (Type::Variable(x), Type::Static(s)) | (Type::Static(s), Type::Variable(x)) => {
                let x = self.root(*x);
                // If `x` is already resolved to a static, intersect
                // the previous resolution with the new static: the
                // variable's resolved type is the narrowest static
                // satisfying every unify call that touched it.
                let prev = match self.substitution.get(&x) {
                    Some(Type::Static(prev)) => Some(prev.clone()),
                    _ => None,
                };
                let narrowed_static = match prev {
                    Some(prev) => self.meet_static(&prev, s).ok_or_else(|| {
                        UnifyError::ConstraintConflict {
                            left: prev.primitive_part(),
                            right: s.primitive_part(),
                        }
                    })?,
                    None => s.clone(),
                };
                let cx = self.constraint(x);
                let p = narrowed_static.primitive_part();
                let merged = self
                    .meet(cx, p)
                    .ok_or(UnifyError::ConstraintConflict { left: cx, right: p })?;
                self.constrain(x, merged);
                // Rebuild around the merged membership without
                // shedding the static's refinement structure.
                let resolved = narrowed_static.with_primitive_part(merged);
                self.substitute(x, Type::Static(resolved.clone()));
                Ok(Type::Static(resolved))
            }
            (Type::Static(a), Type::Static(b)) => self
                .meet_static(a, b)
                .map(Type::Static)
                .ok_or_else(|| UnifyError::ConstraintConflict {
                    left: a.primitive_part(),
                    right: b.primitive_part(),
                }),
        }
    }
}

/// Contexts with another limit than [`FEW`], in this thread.
#[cfg(test)]
pub(crate) mod few {
    use std::cell::Cell;

    thread_local! {
        static SET: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(super) fn set() -> Option<usize> {
        SET.with(Cell::get)
    }

    /// What `work` gives where contexts of up to `names` look at each.
    pub(crate) fn typing<Done>(names: usize, work: impl FnOnce() -> Done) -> Done {
        SET.with(|set| set.set(Some(names)));
        let done = work();
        SET.with(|set| set.set(None));
        done
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(vt: ValueType) -> Type {
        Type::primitive(vt)
    }

    #[dialog_common::test]
    fn fresh_variables_are_distinct() {
        let mut ctx = Context::new();
        let a = ctx.fresh(Primitive::ALL);
        let b = ctx.fresh(Primitive::ALL);
        assert_ne!(a, b);
    }

    #[dialog_common::test]
    fn fresh_records_constraint() {
        let mut ctx = Context::new();
        let a = ctx.fresh(Primitive::NUMERIC);
        assert_eq!(ctx.constraint(a), Primitive::NUMERIC);
    }

    /// Past a few names only the variables a premise says something of are
    /// given, each once, in the order of their names; once two are linked, all
    /// are, as what moves one then moves the other. Of a few, all are.
    #[dialog_common::test]
    fn it_gives_the_variables_that_moved() {
        let names = |ctx: &mut Context| -> Vec<String> {
            let mut names = Vec::new();
            ctx.each_moved(|_, name, _| names.push(name.to_string()));
            names
        };
        let steps = || {
            let mut ctx = Context::new();
            let [b, a, c] = ["b", "a", "c"].map(|name| ctx.var_for_name(name));
            let mut given = vec![names(&mut ctx), names(&mut ctx)];
            ctx.unify(&Type::Variable(b), &p(ValueType::String))
                .unwrap();
            given.push(names(&mut ctx));
            ctx.var_for_name("d");
            given.push(names(&mut ctx));
            ctx.unify(&Type::Variable(a), &Type::Variable(c)).unwrap();
            given.push(names(&mut ctx));
            given.push(names(&mut ctx));
            given.into_iter().map(|names| names.concat()).collect()
        };
        let noted: Vec<String> = few::typing(0, steps);
        assert_eq!(noted, ["abc", "", "b", "d", "abcd", "abcd"]);
        let looked: Vec<String> = steps();
        assert_eq!(looked, ["abc", "abc", "abc", "abcd", "abcd", "abcd"]);
    }

    /// A context that comes to have more than a few names as it goes gives,
    /// at the first ask after, all of them, and then what moved.
    #[dialog_common::test]
    fn it_notes_what_moves_from_the_name_past_a_few() {
        let mut ctx = Context::new();
        let mut given = Vec::new();
        for at in 0..=FEW + 1 {
            ctx.var_for_name(&format!("v{at}"));
            let mut count = 0;
            ctx.each_moved(|_, _, _| count += 1);
            given.push(count);
        }
        let mut expected: Vec<usize> = (1..=FEW + 1).collect();
        expected.push(1);
        assert_eq!(given, expected);
    }

    /// Static-static unification returns the meet, not merely a
    /// compatibility verdict: the result of every unification flows
    /// to the caller. Foundation for scheme instantiation.
    #[dialog_common::test]
    fn unify_static_static_returns_the_meet() {
        let mut ctx = Context::new();
        let unified = ctx
            .unify(
                &Type::Static(StaticType::from(Primitive::NUMERIC)),
                &Type::Static(StaticType::from(Primitive::COMPARABLE)),
            )
            .unwrap();
        match unified {
            Type::Static(s) => assert_eq!(
                s.primitive_part(),
                Primitive::NUMERIC.intersect(Primitive::COMPARABLE).unwrap(),
                "the meet of the two statics is returned"
            ),
            other => panic!("expected static, got {other:?}"),
        }
    }

    /// Variable-static unification returns the narrowed static the
    /// variable now resolves to.
    #[dialog_common::test]
    fn unify_var_static_returns_the_narrowed_static() {
        let mut ctx = Context::new();
        let v = ctx.fresh(Primitive::NUMERIC);
        let unified = ctx
            .unify(
                &Type::Variable(v),
                &Type::Static(StaticType::from(Primitive::COMPARABLE)),
            )
            .unwrap();
        match unified {
            Type::Static(s) => assert_eq!(
                s.primitive_part(),
                Primitive::NUMERIC.intersect(Primitive::COMPARABLE).unwrap(),
                "the variable's constraint participates in the returned meet"
            ),
            other => panic!("expected static, got {other:?}"),
        }
    }

    /// Two variables unified after one of them resolved to a static
    /// stay one variable: a static a later unification brings to
    /// either reaches the other. A scheme variable a polymorphic
    /// literal resolves to the whole numeric set must not split its
    /// cells into variables a field's type then reaches one at a time.
    #[dialog_common::test]
    fn unify_links_variables_past_a_static_resolution() {
        let mut ctx = Context::new();
        let scheme = ctx.fresh(Primitive::NUMERIC);
        let operand = ctx.fresh(Primitive::ANY);
        let result = ctx.fresh(Primitive::ANY);
        ctx.unify(
            &Type::Variable(scheme),
            &Type::Static(StaticType::from(Primitive::NUMERIC)),
        )
        .expect("the literal resolves the scheme to the numbers");
        ctx.unify(&Type::Variable(scheme), &Type::Variable(operand))
            .expect("the operand joins the scheme");
        ctx.unify(&Type::Variable(scheme), &Type::Variable(result))
            .expect("the result joins the scheme");
        ctx.unify(
            &Type::Static(StaticType::from(ValueType::SignedInt)),
            &Type::Variable(operand),
        )
        .expect("a field types the operand");
        match ctx.resolve(&Type::Variable(result)) {
            Type::Static(s) => assert_eq!(
                s.primitive_part(),
                Primitive::singleton(ValueType::SignedInt),
                "the result is typed with the operand it shares a scheme with"
            ),
            other => panic!("expected the result resolved, got {other:?}"),
        }
    }

    /// Variable-variable unification returns the canonical variable
    /// of the merged chain.
    #[dialog_common::test]
    fn unify_var_var_returns_the_canonical_variable() {
        let mut ctx = Context::new();
        let a = ctx.fresh(Primitive::NUMERIC);
        let b = ctx.fresh(Primitive::COMPARABLE);
        let unified = ctx.unify(&Type::Variable(a), &Type::Variable(b)).unwrap();
        match unified {
            Type::Variable(root) => assert_eq!(
                ctx.constraint(root),
                Primitive::NUMERIC.intersect(Primitive::COMPARABLE).unwrap(),
                "the canonical variable carries the met constraint"
            ),
            other => panic!("expected variable, got {other:?}"),
        }
    }

    #[dialog_common::test]
    fn unify_two_concrete_primitives_same_succeeds() {
        let mut ctx = Context::new();
        ctx.unify(&p(ValueType::String), &p(ValueType::String))
            .unwrap();
    }

    #[dialog_common::test]
    fn unify_two_concrete_primitives_different_fails() {
        let mut ctx = Context::new();
        let result = ctx.unify(&p(ValueType::String), &p(ValueType::Entity));
        assert!(matches!(result, Err(UnifyError::ConstraintConflict { .. })));
    }

    #[dialog_common::test]
    fn unify_variable_with_concrete_substitutes() {
        let mut ctx = Context::new();
        let v = ctx.fresh(Primitive::NUMERIC);
        ctx.unify(&Type::Variable(v), &p(ValueType::UnsignedInt))
            .unwrap();
        let resolved = ctx.resolve(&Type::Variable(v));
        match resolved {
            Type::Static(s) => {
                assert_eq!(s.as_value_type(), Some(ValueType::UnsignedInt));
            }
            other => panic!("expected static, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn unify_variable_with_concrete_outside_constraint_fails() {
        let mut ctx = Context::new();
        let v = ctx.fresh(Primitive::NUMERIC);
        let result = ctx.unify(&Type::Variable(v), &p(ValueType::String));
        assert!(matches!(result, Err(UnifyError::ConstraintConflict { .. })));
    }

    #[dialog_common::test]
    fn unify_variable_constraint_propagates() {
        let mut ctx = Context::new();
        let v = ctx.fresh(Primitive::NUMERIC);
        let v_ty = Type::Variable(v);
        let comparable = Type::Static(StaticType::from(Primitive::COMPARABLE));
        ctx.unify(&v_ty, &comparable).unwrap();
        let resolved = ctx.resolve(&v_ty);
        match resolved {
            Type::Static(s) => assert_eq!(s.primitive_part(), Primitive::NUMERIC),
            other => panic!("expected static, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn unify_two_variables_intersects_constraints() {
        let mut ctx = Context::new();
        let a = ctx.fresh(Primitive::NUMERIC);
        let b = ctx.fresh(Primitive::COMPARABLE);
        ctx.unify(&Type::Variable(a), &Type::Variable(b)).unwrap();
        assert_eq!(ctx.constraint(a), Primitive::NUMERIC);
        assert_eq!(ctx.constraint(b), Primitive::NUMERIC);
    }

    #[dialog_common::test]
    fn unify_two_variables_disjoint_fails() {
        let mut ctx = Context::new();
        let a = ctx.fresh(Primitive::NUMERIC);
        let b = ctx.fresh(Primitive::singleton(ValueType::String));
        let result = ctx.unify(&Type::Variable(a), &Type::Variable(b));
        assert!(matches!(result, Err(UnifyError::ConstraintConflict { .. })));
    }

    #[dialog_common::test]
    fn chained_unification_propagates() {
        let mut ctx = Context::new();
        let t = ctx.fresh(Primitive::NUMERIC);
        let u = ctx.fresh(Primitive::NUMERIC);
        ctx.unify(&Type::Variable(t), &Type::Variable(u)).unwrap();
        ctx.unify(&Type::Variable(t), &p(ValueType::UnsignedInt))
            .unwrap();
        let t_resolved = ctx.resolve(&Type::Variable(t));
        let u_resolved = ctx.resolve(&Type::Variable(u));
        match (t_resolved, u_resolved) {
            (Type::Static(t), Type::Static(u)) => {
                assert_eq!(t.as_value_type(), Some(ValueType::UnsignedInt));
                assert_eq!(u.as_value_type(), Some(ValueType::UnsignedInt));
            }
            other => panic!("unexpected: {:?}", other),
        }
    }

    #[dialog_common::test]
    fn unify_optional_with_definite_same_shape_succeeds() {
        let mut ctx = Context::new();
        ctx.unify(&p(ValueType::String), &Type::optional(ValueType::String))
            .unwrap();
    }

    #[dialog_common::test]
    fn unify_optional_with_definite_disjoint_fails() {
        let mut ctx = Context::new();
        let result = ctx.unify(&p(ValueType::String), &Type::optional(ValueType::Entity));
        assert!(matches!(result, Err(UnifyError::ConstraintConflict { .. })));
    }

    /// A variable resolved against a refined static keeps the
    /// refinement: resolution narrows membership without shedding
    /// the rest of the type's structure.
    #[dialog_common::test]
    fn unify_variable_with_refined_static_keeps_the_refinement() {
        let mut ctx = Context::new();
        let v = ctx.fresh(Primitive::ANY);
        let refined = StaticType::from(Primitive::TEXTUAL)
            .with_prefix("did:")
            .expect("textual members");
        ctx.unify(&Type::Variable(v), &Type::Static(refined))
            .unwrap();
        // A later premise narrows membership further; the prefix
        // must survive that narrowing too.
        ctx.unify(&Type::Variable(v), &Type::primitive(ValueType::Entity))
            .unwrap();
        let resolved = ctx.resolve(&Type::Variable(v));
        match resolved {
            Type::Static(s) => {
                assert_eq!(s.primitive_part().as_singleton(), Some(ValueType::Entity));
                assert_eq!(
                    s.refinement()
                        .expect("refinement preserved")
                        .prefix
                        .as_deref(),
                    Some("did:")
                );
            }
            other => panic!("expected static, got {other:?}"),
        }
    }
}
