//! iMessage send-effect lookup table.
//!
//! Apple stores the raw effect identifier in `message.expressive_send_style_id`
//! (e.g. `com.apple.messages.effect.CKConfettiEffect`). Bridge forwards both
//! the raw ID and a friendly, stable label (e.g. `confetti`). Unknown IDs get
//! `None` so the caller can still propagate the raw value with `label: null`.
//!
//! The reverse map (label → ID) is used by outbound send-with-effects in
//! Task H.

/// Every (raw Apple ID, friendly label) pair Bridge knows about.
///
/// Ordered bubble effects first, then screen effects, matching the order in
/// Apple's public docs.
const EFFECT_TABLE: &[(&str, &str)] = &[
    // Bubble effects (expressivesend.*)
    ("com.apple.MobileSMS.expressivesend.impact", "slam"),
    ("com.apple.MobileSMS.expressivesend.loud", "loud"),
    ("com.apple.MobileSMS.expressivesend.gentle", "gentle"),
    ("com.apple.MobileSMS.expressivesend.invisibleink", "invisible_ink"),
    // Screen effects (CK*Effect)
    ("com.apple.messages.effect.CKConfettiEffect", "confetti"),
    ("com.apple.messages.effect.CKLaserEffect", "lasers"),
    ("com.apple.messages.effect.CKFireworksEffect", "fireworks"),
    ("com.apple.messages.effect.CKHappyBirthdayEffect", "happy_birthday"),
    ("com.apple.messages.effect.CKShootingStarEffect", "shooting_star"),
    ("com.apple.messages.effect.CKSparklesEffect", "sparkles"),
    ("com.apple.messages.effect.CKEchoEffect", "echo"),
    ("com.apple.messages.effect.CKSpotlightEffect", "spotlight"),
];

/// Look up a friendly label for a raw `expressive_send_style_id`.
/// Returns `None` when the ID isn't in the table — caller should still emit
/// the raw `id` so unknown effects propagate.
pub fn label_for_effect_id(id: &str) -> Option<&'static str> {
    EFFECT_TABLE
        .iter()
        .find(|(raw, _)| *raw == id)
        .map(|(_, label)| *label)
}

/// Reverse lookup: friendly label → raw Apple ID. Used by outbound send in
/// Task H.
#[allow(dead_code)]
pub fn effect_id_for_label(label: &str) -> Option<&'static str> {
    EFFECT_TABLE
        .iter()
        .find(|(_, l)| *l == label)
        .map(|(id, _)| *id)
}

/// All friendly labels Bridge knows. Used by Task H's `/send` endpoint to
/// populate the error payload when a caller passes an unknown effect name.
#[allow(dead_code)]
pub fn known_labels() -> Vec<&'static str> {
    EFFECT_TABLE.iter().map(|(_, l)| *l).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every effect ID listed in the Task D spec must resolve to a friendly
    /// label. If someone extends `EFFECT_TABLE` and forgets to add the label
    /// here, this test catches it.
    #[test]
    fn covers_all_spec_listed_ids() {
        let spec_ids = [
            "com.apple.MobileSMS.expressivesend.impact",
            "com.apple.MobileSMS.expressivesend.invisibleink",
            "com.apple.messages.effect.CKConfettiEffect",
            "com.apple.messages.effect.CKLaserEffect",
            "com.apple.messages.effect.CKFireworksEffect",
            "com.apple.messages.effect.CKHappyBirthdayEffect",
            "com.apple.messages.effect.CKShootingStarEffect",
            "com.apple.messages.effect.CKSparklesEffect",
            "com.apple.messages.effect.CKEchoEffect",
            "com.apple.messages.effect.CKSpotlightEffect",
        ];
        for id in spec_ids {
            assert!(
                label_for_effect_id(id).is_some(),
                "missing label for {}",
                id
            );
        }
    }

    #[test]
    fn known_labels_sample() {
        assert_eq!(
            label_for_effect_id("com.apple.MobileSMS.expressivesend.impact"),
            Some("slam")
        );
        assert_eq!(
            label_for_effect_id("com.apple.messages.effect.CKConfettiEffect"),
            Some("confetti")
        );
        assert_eq!(
            label_for_effect_id("com.apple.messages.effect.CKHappyBirthdayEffect"),
            Some("happy_birthday")
        );
    }

    #[test]
    fn unknown_id_returns_none() {
        assert_eq!(
            label_for_effect_id("com.apple.messages.effect.CKBogusEffect"),
            None
        );
    }

    #[test]
    fn reverse_lookup_roundtrips() {
        for (raw, label) in EFFECT_TABLE {
            assert_eq!(effect_id_for_label(label), Some(*raw));
            assert_eq!(label_for_effect_id(raw), Some(*label));
        }
    }

    #[test]
    fn known_labels_has_expected_count() {
        // Catches accidental removals.
        assert_eq!(known_labels().len(), EFFECT_TABLE.len());
        assert!(known_labels().contains(&"confetti"));
        assert!(known_labels().contains(&"invisible_ink"));
    }
}
