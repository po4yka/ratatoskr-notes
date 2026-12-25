//! The index of a Markdown note in an Obsidian vault, and the resolution of its links with the
//! rules of the Obsidian engine (workspace design D8).
//!
//! The crate does no input or output. [`parse`] reads the text of one note and returns its
//! [`NoteIndex`]: the frontmatter, the tags, the headings, the block ids, the aliases, and every
//! link and embed as the note writes it. [`Vault`] holds the paths of every file of one vault, and
//! [`LinkGraph`] resolves the links of every note against them and gives the backlinks of each
//! file.
//!
//! [`paths`] holds the rules for the paths of a vault: NFC, path keys, collisions and exclusions.
//!
//! [`rewrite_links`] gives the notes whose links a rename or a move changes, as Obsidian changes
//! them (workspace change `add-notes-write-back`).
//!
//! The oracle is the golden output of the real Obsidian engine under
//! `tests/fixtures/obsidian-<version>/`. A new Obsidian version adds a new directory there.

mod frontmatter;
mod index;
mod markdown;
pub mod paths;
mod resolve;
mod rewrite;
mod text;
mod yaml;

pub use crate::index::{
    FrontmatterLink, Heading, Link, LinkForm, NoteIndex, parse, parse_frontmatter,
};
pub use crate::resolve::{LinkCounts, LinkGraph, Vault};
pub use crate::rewrite::{NewLinkFormat, rewrite_links};
