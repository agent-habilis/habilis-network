//! Whether a slice value holds only integers that a JS number holds exactly.

use habilis_network_util::js_number::MAX_SAFE_INTEGER;
use serde_json::{Number, Value};

/// Whether `number` is not an integer token outside the range of a JS number: a float of any magnitude passes, since both sides read the same `f64`.
fn number_is_js_safe(number: &Number) -> bool {
    let above = number.as_u64().is_some_and(|wide| wide > MAX_SAFE_INTEGER);
    let below = number
        .as_i64()
        .is_some_and(|wide| wide.unsigned_abs() > MAX_SAFE_INTEGER);
    !(above || below)
}

/// Whether no integer token of `value`, at any depth, is outside `-(2^53 - 1)..=2^53 - 1`.
///
/// A JS reader rounds an integer token beyond that range, so two peers would read two values from one frame. A float is not an integer token and
/// passes at any magnitude.
pub(crate) fn value_is_js_safe(value: &Value) -> bool {
    let mut pending = vec![value];
    while let Some(next) = pending.pop() {
        match next {
            Value::Number(number) => {
                if !number_is_js_safe(number) {
                    return false;
                }
            }
            Value::Array(items) => pending.extend(items),
            Value::Object(entries) => pending.extend(entries.values()),
            Value::Null | Value::Bool(_) | Value::String(_) => {}
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super as js_safe;

    fn parsed(text: &str) -> Value {
        serde_json::from_str(text).expect("a JSON text")
    }

    #[test]
    fn integers_at_the_bound_pass() {
        let value = parsed(r#"{"a":9007199254740991,"b":-9007199254740991,"c":0}"#);
        assert!(
            js_safe::value_is_js_safe(&value),
            "the bound on both sides passes"
        );
    }

    #[test]
    fn integers_past_the_bound_are_refused() {
        for text in [
            "9007199254740992",
            "-9007199254740992",
            "18446744073709551615",
            "-9223372036854775808",
        ] {
            assert!(
                !js_safe::value_is_js_safe(&parsed(text)),
                "{text} is refused"
            );
        }
    }

    #[test]
    fn a_float_passes_at_any_magnitude() {
        for text in ["1e300", "9007199254740992.0", "-1e300", "1.5"] {
            assert!(js_safe::value_is_js_safe(&parsed(text)), "{text} passes");
        }
    }

    #[test]
    fn a_wide_integer_is_found_at_any_depth() {
        let value = json!({"a": [1, {"b": [2, {"c": 9_007_199_254_740_992_u64}]}]});
        assert!(
            !js_safe::value_is_js_safe(&value),
            "nested in arrays and objects"
        );
        assert!(
            js_safe::value_is_js_safe(
                &json!({"a": [1, {"b": [2, "9007199254740992", null, true]}]})
            ),
            "a string and the other scalars pass"
        );
    }
}
