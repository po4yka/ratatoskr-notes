//! Reads the YAML of a frontmatter within limits.
//!
//! `YamlLoader` calls itself once for each level of nesting, and so does the drop of its result: a
//! deep document overflows the stack, and that ends the process. So the events of the document are
//! counted first, which needs no recursion.

use std::collections::HashMap;

use yaml_rust2::parser::{Event, Parser};
use yaml_rust2::{Yaml, YamlLoader};

/// The most lists and mappings inside each other. It is far below the stack of a thread, and below
/// the 128 levels that `serde_json` reads: the index is stored and sent as JSON.
const MAX_DEPTH: usize = 64;

/// The most text that anchors and aliases may copy, in bytes plus one for each value. The loader
/// copies the whole value for each alias, so a few lines could need all the memory.
const MAX_COPIED: usize = 64 * 1024;

/// The YAML is not one document, or it is over a limit.
#[derive(Debug)]
pub(crate) struct Unreadable;

/// The one document of `yaml`, or `None` when it holds nothing.
pub(crate) fn load(yaml: &str) -> Result<Option<Yaml>, Unreadable> {
    check(yaml)?;
    let documents = YamlLoader::load_from_str(yaml).map_err(|_| Unreadable)?;
    Ok(documents
        .into_iter()
        .next()
        .filter(|document| !matches!(document, Yaml::Null | Yaml::BadValue)))
}

/// The size of one value with everything in it.
#[derive(Debug, Clone, Copy, Default)]
struct Size {
    /// The levels of lists and mappings: 0 for a scalar.
    depth: usize,
    /// The bytes of the scalars, plus one for each value.
    weight: usize,
}

/// The lists and mappings that are open, and the sizes of the anchored values.
#[derive(Debug, Default)]
struct Sizes {
    open: Vec<(usize, Size)>,
    anchored: HashMap<usize, Size>,
    copied: usize,
}

impl Sizes {
    /// A value ended. The anchor 0 is none.
    fn add(&mut self, anchor: usize, size: Size) -> Result<(), Unreadable> {
        if self.open.len() + size.depth > MAX_DEPTH {
            return Err(Unreadable);
        }
        if anchor > 0 {
            self.copy(size)?;
            self.anchored.insert(anchor, size);
        }
        if let Some((_, parent)) = self.open.last_mut() {
            parent.depth = parent.depth.max(size.depth);
            parent.weight += size.weight;
        }
        Ok(())
    }

    fn copy(&mut self, size: Size) -> Result<(), Unreadable> {
        self.copied += size.weight;
        if self.copied > MAX_COPIED {
            return Err(Unreadable);
        }
        Ok(())
    }
}

/// Whether `yaml` is at most one document within the limits.
fn check(yaml: &str) -> Result<(), Unreadable> {
    let mut parser = Parser::new(yaml.chars());
    let mut sizes = Sizes::default();
    let mut documents = 0;
    loop {
        let (event, _) = parser.next_token().map_err(|_| Unreadable)?;
        match event {
            Event::StreamEnd => return Ok(()),
            Event::DocumentStart => {
                documents += 1;
                if documents > 1 {
                    return Err(Unreadable);
                }
            }
            Event::SequenceStart(anchor, _) | Event::MappingStart(anchor, _) => {
                sizes.open.push((anchor, Size::default()));
                if sizes.open.len() > MAX_DEPTH {
                    return Err(Unreadable);
                }
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (anchor, inner) = sizes.open.pop().ok_or(Unreadable)?;
                let size = Size {
                    depth: inner.depth + 1,
                    weight: inner.weight + 1,
                };
                sizes.add(anchor, size)?;
            }
            Event::Scalar(text, _, anchor, _) => {
                let size = Size {
                    depth: 0,
                    weight: text.len() + 1,
                };
                sizes.add(anchor, size)?;
            }
            Event::Alias(anchor) => {
                let size = sizes.anchored.get(&anchor).copied().unwrap_or_default();
                sizes.copy(size)?;
                sizes.add(0, size)?;
            }
            Event::Nothing | Event::StreamStart | Event::DocumentEnd => {}
        }
    }
}
