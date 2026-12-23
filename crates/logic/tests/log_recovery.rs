// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! When a gather of a node log's tail may fold it, and when it must declare
//! the bounded loss.

use celld_logic::log_tier::{fold_verdict, FoldVerdict};

#[test]
fn a_loss_needs_final_answers_and_a_silent_leader() {
    for (undecided, shipping) in [(false, false), (false, true), (true, false), (true, true)] {
        // Nothing can be missing: no fleet acknowledgement, or a witness.
        for (fleet_acks, witness) in [(false, false), (false, true), (true, true)] {
            assert_eq!(
                fold_verdict(fleet_acks, witness, undecided, shipping),
                FoldVerdict::Fold
            );
        }
        let expected = if undecided || shipping {
            FoldVerdict::Refuse
        } else {
            FoldVerdict::DeclareLoss
        };
        assert_eq!(fold_verdict(true, false, undecided, shipping), expected);
    }
}
