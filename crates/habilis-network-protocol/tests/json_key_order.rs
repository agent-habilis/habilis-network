//! The wire form of a message holds JSON values (the `ext` of a message, the value of a slice), and its bytes are what a
//! signature covers. A JSON object has no order of its own: `serde_json` writes the keys sorted, unless some crate in the
//! build turns on its `preserve_order` feature, which writes them as they were inserted, and then the same value would
//! have two encodings. This test fails the build that does so.

use serde_json::json;

#[test]
fn an_object_is_written_with_its_keys_sorted() {
    let _guard = ::habilis_network_test_tracing::init();

    let text = serde_json::to_string(&json!({"b": 1, "a": 2})).expect("a value serializes");

    assert_eq!(
        text, r#"{"a":2,"b":1}"#,
        "keys must come out sorted: a crate in the build enabled serde_json/preserve_order"
    );
}
