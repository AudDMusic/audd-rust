//! A doctest needs lines around a snippet that a reader doesn't, such as `# Ok(()) }`. rustdoc hides
//! them, but GitHub and crates.io don't. So the doctests compile `tests/readme_snippets.md`, and
//! this test makes sure that the README shows the same code, without those lines.

fn rust_blocks(markdown: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut open: Option<String> = None;
    for line in markdown.lines() {
        if let Some(block) = &mut open {
            if line == "```" {
                blocks.extend(open.take());
            } else {
                block.push_str(line);
                block.push('\n');
            }
        } else if line.starts_with("```rust") {
            open = Some(String::new());
        }
    }
    blocks
}

fn hidden_by_rustdoc(line: &str) -> bool {
    line == "#" || line.starts_with("# ")
}

#[test]
fn readme_shows_the_code_of_the_doctests() {
    let readme = rust_blocks(include_str!("../README.md"));
    let snippets = rust_blocks(include_str!("readme_snippets.md"));
    assert!(!readme.is_empty());
    assert_eq!(readme.len(), snippets.len(), "number of Rust blocks");
    for (shown, compiled) in readme.iter().zip(&snippets) {
        let visible: String = compiled
            .lines()
            .filter(|line| !hidden_by_rustdoc(line))
            .flat_map(|line| [line, "\n"])
            .collect();
        assert_eq!(shown, &visible);
    }
}
