// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The elements of a large JSON list, one at a time while its bytes arrive.

/// Takes a JSON array, or JSON values one after the other as in NDJSON. Each element is
/// a string or an object. Whoever reads the element checks its inner syntax.
pub struct Items {
    /// How large one element may be.
    most: usize,
    buffer: Vec<u8>,
    /// The next byte to look at.
    at: usize,
    /// Where the element begins that is being read.
    start: Option<usize>,
    depth: usize,
    quoted: bool,
    escaped: bool,
    list: List,
    last: Last,
}

/// What came last in a list with brackets.
#[derive(Clone, Copy, PartialEq)]
enum Last {
    Bracket,
    Element,
    Comma,
}

#[derive(Clone, Copy, PartialEq)]
enum List {
    NotBegun,
    /// Values without brackets around them.
    Bare,
    Open,
    Closed,
}

#[derive(Debug, PartialEq)]
pub enum Error {
    TooLarge,
    Malformed(&'static str),
}

impl Items {
    pub fn new(most: usize) -> Self {
        Self {
            most,
            buffer: Vec::new(),
            at: 0,
            start: None,
            depth: 0,
            quoted: false,
            escaped: false,
            list: List::NotBegun,
            last: Last::Bracket,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.forget();
        self.buffer.extend_from_slice(bytes);
    }

    /// Give back the memory of the elements that were read.
    pub fn forget(&mut self) {
        let done = self.start.unwrap_or(self.at);
        self.buffer.drain(..done);
        self.at -= done;
        self.start = self.start.map(|_| 0);
        if self.buffer.capacity() > 4 * self.buffer.len() + (1 << 20) {
            self.buffer.shrink_to_fit();
        }
    }

    /// How many bytes wait for the rest of their element.
    pub fn held(&self) -> usize {
        self.buffer.len() - self.start.unwrap_or(self.at)
    }

    /// The next element that is there as a whole.
    pub fn next_item(&mut self) -> Result<Option<&[u8]>, Error> {
        while let Some(&byte) = self.buffer.get(self.at) {
            self.at += 1;
            let Some(start) = self.start else {
                self.begin(byte)?;
                continue;
            };
            if self.at - start > self.most {
                return Err(Error::TooLarge);
            }
            if self.quoted {
                match byte {
                    _ if self.escaped => self.escaped = false,
                    b'\\' => self.escaped = true,
                    b'"' => self.quoted = false,
                    _ => {}
                }
            } else {
                match byte {
                    b'"' => self.quoted = true,
                    b'{' | b'[' => self.depth += 1,
                    b'}' | b']' => self.depth -= 1,
                    _ => {}
                }
            }
            if self.depth == 0 && !self.quoted {
                self.start = None;
                return Ok(Some(&self.buffer[start..self.at]));
            }
        }
        Ok(None)
    }

    /// One byte between two elements.
    fn begin(&mut self, byte: u8) -> Result<(), Error> {
        match (byte, self.list) {
            (b' ' | b'\t' | b'\r' | b'\n', _) => return Ok(()),
            (_, List::Closed) => return Err(Error::Malformed("something follows the list")),
            (b'[', List::NotBegun) => self.list = List::Open,
            (b']', List::Open) if self.last != Last::Comma => self.list = List::Closed,
            (b',', List::Open) if self.last == Last::Element => self.last = Last::Comma,
            (b',' | b']', List::Open) => {
                return Err(Error::Malformed("a comma stands without an element"))
            }
            (_, List::Open) if self.last == Last::Element => {
                return Err(Error::Malformed("no comma between two elements"))
            }
            (b'{' | b'"', _) => {
                self.start = Some(self.at - 1);
                self.quoted = byte == b'"';
                self.depth = usize::from(byte == b'{');
                self.last = Last::Element;
                if self.list == List::NotBegun {
                    self.list = List::Bare;
                }
            }
            _ => {
                return Err(Error::Malformed(
                    "an element is neither a string nor an object",
                ))
            }
        }
        Ok(())
    }

    /// Whether the bytes ended where the list did.
    pub fn finish(&self) -> Result<(), Error> {
        match (self.start, self.list) {
            (None, List::Bare | List::Closed) => Ok(()),
            _ => Err(Error::Malformed("the list has no end")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The elements of `text` when it comes in pieces of `size` bytes.
    fn split(text: &str, size: usize) -> Result<Vec<String>, Error> {
        let mut items = Items::new(30);
        let mut found = Vec::new();
        for piece in text.as_bytes().chunks(size) {
            items.push(piece);
            while let Some(item) = items.next_item()? {
                found.push(String::from_utf8(item.to_vec()).unwrap());
            }
        }
        items.finish()?;
        assert_eq!(items.held(), 0);
        Ok(found)
    }

    #[test]
    fn the_size_of_the_pieces_does_not_matter() {
        for size in 1..40 {
            let list = r#" [ {"a":"]}\"","b":[1,{}]} , "x,\\" ,"ä"] "#;
            let found = split(list, size).unwrap();
            assert_eq!(found, [r#"{"a":"]}\"","b":[1,{}]}"#, r#""x,\\""#, "\"ä\""]);
            let lines = "{\"a\":1}\n{\"b\":[]}\n";
            assert_eq!(split(lines, size).unwrap(), ["{\"a\":1}", "{\"b\":[]}"]);
            assert!(split("[]", size).unwrap().is_empty());
        }
    }

    #[test]
    fn a_list_that_is_cut_or_too_large_is_an_error() {
        for text in [
            "",
            "[",
            "[\"a\",",
            "[\"a\"",
            "[\"a",
            "{\"a\":1",
            "[1]",
            "[\"a\"]]",
            "[\"a\",]",
            "[,]",
            "[,\"a\"]",
            "[\"a\",,\"b\"]",
            "[\"a\" \"b\"]",
            "{},{}",
        ] {
            let found = split(text, 3);
            assert!(
                matches!(found, Err(Error::Malformed(_))),
                "{text}: {found:?}"
            );
        }
        let long = format!("[\"{}\"]", "x".repeat(29));
        assert_eq!(split(&long, 7), Err(Error::TooLarge));
        assert!(split(&format!("[\"{}\"]", "x".repeat(28)), 7).is_ok());
    }
}
