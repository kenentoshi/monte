//! `near_book` in a feed's settings: absent by default, both of its keys and
//! no other when it is there, and never a bare number.

use monte_config::{FeedSettings, NearBookSettings};

fn parse(text: &str) -> Result<FeedSettings, String> {
    serde_json::from_str(text).map_err(|error| error.to_string())
}

#[test]
fn settings_that_do_not_name_it_leave_every_level_in_order() {
    for text in [
        "{}",
        r#"{"max_book_depth_bps": 500}"#,
        r#"{"near_book": null}"#,
    ] {
        assert_eq!(parse(text).unwrap().near_book, None, "{text}");
    }
    assert_eq!(FeedSettings::default().near_book, None);
}

#[test]
fn its_two_keys_are_read() {
    let text = r#"{"max_book_depth_bps": 500, "near_book": {"levels": 256, "price_decimals": 1}}"#;
    let expected = FeedSettings {
        max_book_depth_bps: Some(500.0),
        near_book: Some(NearBookSettings {
            levels: 256,
            price_decimals: 1,
        }),
        ..FeedSettings::default()
    };
    assert_eq!(parse(text).unwrap(), expected);
}

#[test]
fn a_key_too_many_or_too_few_and_a_bare_number_are_refused() {
    for (near, why) in [
        (
            r#"{"levels": 256, "price_decimals": 1, "ring": 4096}"#,
            "unknown field `ring`",
        ),
        (r#"{"levels": 256}"#, "missing field `price_decimals`"),
        (r#"{"price_decimals": 1}"#, "missing field `levels`"),
        ("{}", "missing field `levels`"),
        ("256", "expected struct NearBookSettings"),
        (r#"{"levels": -1, "price_decimals": 1}"#, "-1"),
    ] {
        let error = parse(&format!(r#"{{"near_book": {near}}}"#)).unwrap_err();
        assert!(error.contains(why), "{near}: {error}");
    }
    assert!(
        parse(r#"{"near_books": null}"#)
            .unwrap_err()
            .contains("unknown field")
    );
}
