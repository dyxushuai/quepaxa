//! Interval summary register: the recorder's per-slot state (paper Alg. 3).

use crate::proposal::Proposal;
use crate::types::Step;

/// Recorder state for one slot. `None` is the paper's nil.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(quepaxa_model, derive(Hash))]
pub(crate) struct Register {
    /// Current step `S`.
    pub step: Step,
    /// First value recorded in the current step (`Fc`).
    pub first: Option<Proposal>,
    /// Maximum value recorded in the current step (`Ac`).
    pub agg: Option<Proposal>,
    /// Maximum value recorded in the previous step (`Ap`).
    pub prev_agg: Option<Proposal>,
}

/// What a recorder reports back: `(S, Fc, Ap)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Summary {
    pub step: Step,
    pub first: Option<Proposal>,
    pub prev_agg: Option<Proposal>,
}

impl Register {
    /// Applies `record(s, v)`; returns whether the register changed (and so must be persisted).
    pub fn record(&mut self, s: Step, v: Proposal) -> bool {
        if s == self.step {
            if self.agg.as_ref().is_some_and(|a| *a >= v) {
                return false;
            }
            self.agg = Some(v);
            true
        } else if s > self.step {
            self.prev_agg = if self.step.checked_add(1) == Some(s) { self.agg.take() } else { None };
            self.step = s;
            self.first = Some(v.clone());
            self.agg = Some(v);
            true
        } else {
            false
        }
    }

    /// Whether `record(s, v)` would change the register (and return true), without changing
    /// it: rule R holds back exactly these requests until their content is present (#172).
    pub fn would_change(&self, s: Step, v: &Proposal) -> bool {
        s > self.step || (s == self.step && self.agg.as_ref().is_none_or(|a| a < v))
    }

    pub fn summary(&self) -> Summary {
        Summary { step: self.step, first: self.first.clone(), prev_agg: self.prev_agg.clone() }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;
    use crate::proposal::ValueKey;
    use crate::types::NodeId;
    use bytes::Bytes;

    fn any_proposal() -> Proposal {
        Proposal {
            priority: kani::any(),
            key: ValueKey { origin: NodeId(kani::any()), incarnation: kani::any(), seq: kani::any() },
            value: Bytes::from_static(b""),
        }
    }

    fn key_of(p: &Option<Proposal>) -> Option<(u64, ValueKey)> {
        p.as_ref().map(|x| (x.priority, x.key))
    }

    /// Inductive proof of paper invariants R1–R6 and Rule R (`would_change == record`) over
    /// ANY valid pre-state and ANY symbolic transition `(s, v)` (proves all unbounded traces).
    #[kani::proof]
    fn prove_register_r1_to_r6_and_would_change() {
        let pre_step: Step = kani::any();
        let has_cur: bool = kani::any();
        let first = if has_cur { Some(any_proposal()) } else { None };
        let agg = if has_cur { Some(any_proposal()) } else { None };
        if let (Some(f), Some(a)) = (&first, &agg) {
            kani::assume(a >= f);
        }
        let prev_agg = if kani::any() { Some(any_proposal()) } else { None };
        let mut r = Register { step: pre_step, first, agg, prev_agg };

        let b_first = key_of(&r.first);
        let b_agg = key_of(&r.agg);
        let b_prev = key_of(&r.prev_agg);

        let s: Step = kani::any();
        let v = any_proposal();
        let v_key = (v.priority, v.key);
        let predicted = r.would_change(s, &v);
        let changed = r.record(s, v);

        assert_eq!(predicted, changed, "Rule R: would_change must match record");
        assert!(r.step >= pre_step, "R1: step monotonic");
        let mutated = r.step != pre_step
            || key_of(&r.first) != b_first
            || key_of(&r.agg) != b_agg
            || key_of(&r.prev_agg) != b_prev;
        assert_eq!(changed, mutated, "changed iff register state mutated");

        if s < pre_step {
            assert_eq!(r.step, pre_step, "R5: stale step ignored");
            assert_eq!(key_of(&r.first), b_first);
            assert_eq!(key_of(&r.agg), b_agg);
            assert_eq!(key_of(&r.prev_agg), b_prev);
        } else if s == pre_step {
            assert_eq!(key_of(&r.first), b_first, "R2: first write-once in same step");
            let expected_agg = match b_agg {
                Some(a) if a >= v_key => Some(a),
                _ => Some(v_key),
            };
            assert_eq!(key_of(&r.agg), expected_agg, "R3: agg is max in step");
        } else {
            let expected_prev = if pre_step.checked_add(1) == Some(s) { b_agg } else { None };
            assert_eq!(key_of(&r.prev_agg), expected_prev, "R4: prev_agg carries adjacent prior agg");
            assert_eq!(key_of(&r.first), Some(v_key), "R2: first set on step advance");
            assert_eq!(key_of(&r.agg), Some(v_key), "R3: agg initialized to first on advance");
        }
        let sum = r.summary();
        assert_eq!(sum.step, r.step, "R6: summary.step");
        assert_eq!(key_of(&sum.first), key_of(&r.first), "R6: summary.first");
        assert_eq!(key_of(&sum.prev_agg), key_of(&r.prev_agg), "R6: summary.prev_agg");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proposal::tests::prop;
    use proptest::prelude::*;

    fn summary(step: Step, first: Option<Proposal>, prev_agg: Option<Proposal>) -> Summary {
        Summary { step, first, prev_agg }
    }

    #[test]
    fn first_record_sets_step_and_first_value_with_nil_prior() {
        let mut r = Register::default();
        assert!(r.record(4, prop(3, 1, 0)));
        assert_eq!(r.summary(), summary(4, Some(prop(3, 1, 0)), None));
    }

    #[test]
    fn same_step_higher_value_raises_aggregate_but_keeps_first() {
        let mut r = Register::default();
        r.record(4, prop(3, 1, 0));
        assert!(r.record(4, prop(7, 2, 0)));
        assert_eq!(r.agg, Some(prop(7, 2, 0)));
        assert_eq!(r.first, Some(prop(3, 1, 0)));
    }

    #[test]
    fn same_step_lower_or_equal_value_changes_nothing() {
        let mut r = Register::default();
        r.record(4, prop(7, 2, 0));
        let before = r.clone();
        assert!(!r.record(4, prop(3, 1, 0)));
        assert!(!r.record(4, prop(7, 2, 0)));
        assert_eq!(r, before);
    }

    #[test]
    fn next_step_moves_aggregate_to_prior() {
        let mut r = Register::default();
        r.record(4, prop(3, 1, 0));
        r.record(4, prop(7, 2, 0));
        r.record(5, prop(1, 3, 0));
        assert_eq!(r.summary(), summary(5, Some(prop(1, 3, 0)), Some(prop(7, 2, 0))));
    }

    #[test]
    fn skipping_a_step_clears_prior_aggregate() {
        let mut r = Register::default();
        r.record(4, prop(7, 2, 0));
        r.record(6, prop(1, 3, 0));
        assert_eq!(r.summary(), summary(6, Some(prop(1, 3, 0)), None));
    }

    #[test]
    fn stale_step_is_discarded_and_reports_current_state() {
        let mut r = Register::default();
        r.record(4, prop(7, 2, 0));
        r.record(5, prop(1, 3, 0));
        let before = r.clone();
        assert!(!r.record(4, prop(9, 9, 0)));
        assert_eq!(r, before);
        assert_eq!(r.summary(), summary(5, Some(prop(1, 3, 0)), Some(prop(7, 2, 0))));
    }

    fn arb_input() -> impl Strategy<Value = (Step, Proposal)> {
        (4u32..12, 0u64..6, 0u32..3).prop_map(|(s, p, o)| (s, prop(p, o, 0)))
    }

    proptest! {
        // Paper invariants R1–R6 (map ticket "QuePaxa protocol, precisely", §10).
        #[test]
        fn register_upholds_recorder_invariants(inputs in proptest::collection::vec(arb_input(), 1..40)) {
            let mut r = Register::default();
            for (s, v) in inputs {
                let before = r.clone();
                let changed = r.record(s, v.clone());
                prop_assert!(r.step >= before.step, "R1 step monotonic");
                prop_assert_eq!(changed, r != before);
                if s < before.step {
                    prop_assert_eq!(&r, &before, "R5 stale discard");
                } else if s == before.step {
                    prop_assert_eq!(&r.first, &before.first, "R2 first write-once");
                    prop_assert_eq!(&r.agg, &core::cmp::max(before.agg, Some(v)), "R3");
                } else {
                    let expect = if s == before.step + 1 { before.agg } else { None };
                    prop_assert_eq!(&r.prev_agg, &expect, "R4 prior aggregate");
                    prop_assert_eq!(&r.first, &Some(v), "first value of new step");
                }
                prop_assert_eq!(r.summary(), Summary { step: r.step, first: r.first.clone(), prev_agg: r.prev_agg.clone() }, "R6");
            }
        }

        // Rule R's guard (#172): `would_change` predicts `record` exactly.
        #[test]
        fn would_change_predicts_record(inputs in proptest::collection::vec(arb_input(), 1..40)) {
            let mut r = Register::default();
            for (s, v) in inputs {
                let predicted = r.would_change(s, &v);
                prop_assert_eq!(predicted, r.record(s, v));
            }
        }

        // Paper invariants R1-R6 and `would_change` from arbitrary reachable or boundary register states.
        #[test]
        fn arbitrary_register_step_upholds_invariants_and_would_change(
            step in proptest::prop_oneof![0u32..8, Just(u32::MAX - 1), Just(u32::MAX)],
            first_opt in proptest::option::of((0u64..4, 0u32..3, 0u64..4)),
            agg_opt in proptest::option::of((0u64..4, 0u32..3, 0u64..4)),
            prev_opt in proptest::option::of((0u64..4, 0u32..3, 0u64..4)),
            s in proptest::prop_oneof![0u32..8, Just(u32::MAX - 1), Just(u32::MAX)],
            (p, o, seq) in (0u64..4, 0u32..3, 0u64..4),
        ) {
            let to_prop = |(p, o, seq)| Proposal {
                priority: p,
                key: crate::proposal::ValueKey { origin: crate::types::NodeId(o), incarnation: 0, seq },
                value: bytes::Bytes::from_static(match seq % 3 {
                    0 => b"",
                    1 => b"a",
                    _ => b"b",
                }),
            };
            let same = |a: &Option<Proposal>, b: &Option<Proposal>| match (a, b) {
                (Some(a), Some(b)) => {
                    a == b && a.value.as_ptr() == b.value.as_ptr() && a.value.len() == b.value.len()
                }
                (None, None) => true,
                _ => false,
            };
            let mut r = Register {
                step,
                first: first_opt.map(to_prop),
                agg: agg_opt.map(to_prop),
                prev_agg: prev_opt.map(to_prop),
            };
            let v = to_prop((p, o, seq));
            let predicted = r.would_change(s, &v);
            let before = r.clone();
            let changed = r.record(s, v.clone());
            prop_assert_eq!(predicted, changed, "would_change == record");
            let new = Some(v.clone());
            prop_assert!(r.step >= before.step, "R1 step monotonic");
            prop_assert_eq!(
                changed,
                !(r.step == before.step
                    && same(&r.first, &before.first)
                    && same(&r.agg, &before.agg)
                    && same(&r.prev_agg, &before.prev_agg))
            );
            if s < before.step {
                prop_assert!(
                    same(&r.first, &before.first)
                        && same(&r.agg, &before.agg)
                        && same(&r.prev_agg, &before.prev_agg),
                    "R5 stale discard"
                );
            } else if s == before.step {
                prop_assert!(same(&r.first, &before.first), "R2 first write-once");
                let raised = before.agg.as_ref().is_none_or(|a| v > *a);
                prop_assert!(same(&r.agg, if raised { &new } else { &before.agg }), "R3 agg max");
                prop_assert!(same(&r.prev_agg, &before.prev_agg));
            } else {
                let expect = if before.step.checked_add(1) == Some(s) { before.agg.clone() } else { None };
                prop_assert!(same(&r.prev_agg, &expect), "R4 prior aggregate");
                prop_assert!(r.step == s && same(&r.first, &new) && same(&r.agg, &new));
            }
            let sum = r.summary();
            prop_assert!(sum.step == r.step && same(&sum.first, &r.first) && same(&sum.prev_agg, &r.prev_agg));
        }
    }
}
