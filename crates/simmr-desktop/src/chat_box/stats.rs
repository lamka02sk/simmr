//! The numbers the chat box shows, from the chat topic's stats.
//!
//! Kept apart from the rendering so the formatting is tested on its own.

use simmr_proto::{ContextUse, UsdMicros};

/// How full the context window is, in whole percent, 0 to 100.
pub fn context_percent(context: ContextUse) -> u32 {
    if context.window == 0 {
        return 0;
    }
    let percent = u128::from(context.used) * 100 / u128::from(context.window);
    u32::try_from(percent.min(100)).unwrap_or(100)
}

/// A token count as the design write it: `948`, `76k`, `1.5M`.
pub fn format_tokens(tokens: u64) -> String {
    if tokens < 1_000 {
        return tokens.to_string();
    }
    // Rounded to one decimal, so 999_950 is 1M and never 1000k.
    let scaled = |unit: u64| (u128::from(tokens) * 10 + u128::from(unit) / 2) / u128::from(unit);
    let (tenths, suffix) = if scaled(1_000) >= 10_000 {
        (scaled(1_000_000), "M")
    } else if tokens < 1_000_000 {
        (scaled(1_000), "k")
    } else {
        (scaled(1_000_000), "M")
    };
    let whole = tenths / 10;
    let fraction = tenths % 10;
    if fraction == 0 {
        format!("{whole}{suffix}")
    } else {
        format!("{whole}.{fraction}{suffix}")
    }
}

/// A cost as dollars and cents: `$0.84`.
pub fn format_cost(cost: UsdMicros) -> String {
    let micros = cost.get().max(0);
    let cents = micros / 10_000;
    format!("${}.{:02}", cents / 100, cents % 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_context_meter_is_a_whole_percent() {
        assert_eq!(
            context_percent(ContextUse {
                used: 76_000,
                window: 200_000
            }),
            38
        );
        assert_eq!(
            context_percent(ContextUse {
                used: 0,
                window: 200_000
            }),
            0
        );
        assert_eq!(
            context_percent(ContextUse {
                used: 300_000,
                window: 200_000
            }),
            100,
            "clamped"
        );
        assert_eq!(
            context_percent(ContextUse {
                used: 10,
                window: 0
            }),
            0,
            "no window, no percent"
        );
    }

    #[test]
    fn tokens_are_shortened() {
        assert_eq!(format_tokens(0), "0");
        assert_eq!(format_tokens(948), "948");
        assert_eq!(format_tokens(1_500), "1.5k");
        assert_eq!(format_tokens(76_000), "76k");
        assert_eq!(format_tokens(999_500), "999.5k");
        assert_eq!(format_tokens(999_950), "1M");
        assert_eq!(format_tokens(2_400_000), "2.4M");
    }

    #[test]
    fn cost_is_dollars_and_cents() {
        assert_eq!(format_cost(UsdMicros::new(0)), "$0.00");
        assert_eq!(format_cost(UsdMicros::new(840_000)), "$0.84");
        assert_eq!(format_cost(UsdMicros::new(1_000_000)), "$1.00");
        assert_eq!(format_cost(UsdMicros::new(-5)), "$0.00");
    }
}
