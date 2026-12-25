//! A frontmatter that cannot be read (`docs/specs/file-recording.md`, Unreadable frontmatter).

use ratatoskr_notes_index::{NoteIndex, parse, parse_frontmatter};
use serde_json::json;

/// Whether the index says that the frontmatter is unreadable.
fn is_invalid(index: &NoteIndex) -> bool {
    index.frontmatter_invalid
}

/// The note `yaml` with a body, whose frontmatter must be refused and whose body must be indexed.
fn assert_refused(what: &str, yaml: &str) {
    let index = parse(&format!("---\n{yaml}\n---\n# Heading\n"));
    assert!(is_invalid(&index), "{what} is unreadable");
    assert_eq!(index.frontmatter, None, "{what}");
    assert_eq!(index.tags, Vec::<String>::new(), "{what}");
    assert_eq!(index.headings.len(), 1, "{what}: the body is indexed");
}

#[test]
fn deep_nesting_is_refused_and_does_not_stop_the_process() {
    assert_refused("a block list", &format!("a:\n  {}x", "- ".repeat(20_000)));
    assert_refused("a flow list", &format!("a: {}", "[".repeat(200_000)));
    assert_refused("a flow mapping", &format!("a: {}", "{a: ".repeat(20_000)));
    assert_refused("a mapping as a key", &"? ".repeat(20_000));
}

#[test]
fn nesting_up_to_the_limit_is_read() {
    let nested = |depth: usize| {
        parse(&format!(
            "---\na: {}{}\n---\n",
            "[".repeat(depth),
            "]".repeat(depth)
        ))
    };
    // The mapping of the properties is the first of the 64 levels.
    let index = nested(63);
    assert!(index.frontmatter.is_some() && !is_invalid(&index));
    assert!(is_invalid(&nested(64)));
}

#[test]
fn aliases_cannot_add_depth_or_size_without_a_limit() {
    let deep: Vec<String> = (1..20_000)
        .map(|number| format!("a{number}: &a{number} [*a{}]", number - 1))
        .collect();
    let deep = format!("a0: &a0 [x]\n{}", deep.join("\n"));
    let large: Vec<String> = (1..20)
        .map(|number| {
            let copies = vec![format!("*a{}", number - 1); 10].join(", ");
            format!("a{number}: &a{number} [{copies}]")
        })
        .collect();
    let large = format!("a0: &a0 [xxxxxxxxxx, xxxxxxxxxx]\n{}", large.join("\n"));
    assert_refused("a chain of aliases", &deep);
    assert_refused("aliases of aliases", &large);

    let index = parse("---\na: &one [x, y]\nb: *one\n---\n");
    assert_eq!(
        index.frontmatter.map(serde_json::Value::Object),
        Some(json!({ "a": ["x", "y"], "b": ["x", "y"] })),
        "an ordinary alias is read"
    );
}

#[test]
fn a_block_that_is_no_mapping_is_unreadable() {
    assert_refused("an error", "title: [\npublish: false");
    assert_refused("a repeated key", "a: 1\na: 2\npublish: false");
    assert_refused("a text", "publish:false");
    assert_refused("a second document", "a: 1\n...\npublish: false");
}

#[test]
fn a_block_that_only_a_lenient_reader_sees_is_unreadable() {
    for note in [
        "\u{feff}---\npublish: false\n---\nText\n",
        "--- \npublish: false\n---\nText\n",
        "---\npublish: false\n--- \nText\n",
        "---\npublish: false\n...\nText\n",
    ] {
        assert!(is_invalid(&parse(note)), "{note:?}");
    }
}

#[test]
fn a_block_that_does_not_end_in_the_part_that_is_read_is_unreadable() {
    assert!(is_invalid(&parse_frontmatter("---\npublish: false\n")));
    assert!(!is_invalid(&parse_frontmatter("# Heading\n")));
}

#[test]
fn a_note_without_properties_is_not_unreadable() {
    for note in [
        "",
        "# Heading\n",
        "---\n---\n",
        "---\n\n---\nText\n",
        "---\n# only a comment\n---\n",
        "---\nText after a line, without an end\n",
        "---\npublish: false\n---\n",
    ] {
        assert!(!is_invalid(&parse(note)), "{note:?}");
    }
}
