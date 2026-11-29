//! The CBOR subset of keys, values and batches: integers within i64,
//! UTF-8 texts, booleans, null and definite arrays. Writers produce the
//! shortest heads, as barrel_design compares keys by their bytes.

/// Reads items from a buffer, front to back.
pub struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    /// Whether every item has been read.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn head(&mut self) -> Option<(u8, u64)> {
        let (&first, rest) = self.buf.split_first()?;
        let info = first & 31;
        let width = match info {
            0..=23 => {
                self.buf = rest;
                return Some((first >> 5, info as u64));
            }
            24 => 1,
            25 => 2,
            26 => 4,
            27 => 8,
            _ => return None,
        };
        if rest.len() < width {
            return None;
        }
        let mut arg = 0u64;
        for &b in &rest[..width] {
            arg = (arg << 8) | b as u64;
        }
        self.buf = &rest[width..];
        Some((first >> 5, arg))
    }

    /// An integer item.
    pub fn int(&mut self) -> Option<i64> {
        match self.head()? {
            (0, n) if n <= i64::MAX as u64 => Some(n as i64),
            (1, n) if n <= i64::MAX as u64 => Some(-1 - n as i64),
            _ => None,
        }
    }

    /// A text item.
    pub fn text(&mut self) -> Option<&'a str> {
        match self.head()? {
            (3, n) if n as usize <= self.buf.len() => {
                let (text, rest) = self.buf.split_at(n as usize);
                self.buf = rest;
                core::str::from_utf8(text).ok()
            }
            _ => None,
        }
    }

    /// An array head: the number of items that follow.
    pub fn array(&mut self) -> Option<u64> {
        match self.head()? {
            (4, n) => Some(n),
            _ => None,
        }
    }
}

/// Writes items into a buffer; `None` when it is full.
pub struct Writer<'a> {
    buf: &'a mut [u8],
    len: usize,
}

impl<'a> Writer<'a> {
    pub fn new(buf: &'a mut [u8]) -> Self {
        Writer { buf, len: 0 }
    }

    /// The bytes written so far.
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    fn put(&mut self, bytes: &[u8]) -> Option<()> {
        let end = self.len.checked_add(bytes.len())?;
        self.buf.get_mut(self.len..end)?.copy_from_slice(bytes);
        self.len = end;
        Some(())
    }

    fn head(&mut self, major: u8, arg: u64) -> Option<()> {
        let m = major << 5;
        if arg < 24 {
            self.put(&[m | arg as u8])
        } else if arg <= u8::MAX as u64 {
            self.put(&[m | 24, arg as u8])
        } else if arg <= u16::MAX as u64 {
            self.put(&[m | 25])?;
            self.put(&(arg as u16).to_be_bytes())
        } else if arg <= u32::MAX as u64 {
            self.put(&[m | 26])?;
            self.put(&(arg as u32).to_be_bytes())
        } else {
            self.put(&[m | 27])?;
            self.put(&arg.to_be_bytes())
        }
    }

    pub fn int(&mut self, v: i64) -> Option<()> {
        if v < 0 {
            self.head(1, (-1 - v) as u64)
        } else {
            self.head(0, v as u64)
        }
    }

    pub fn text(&mut self, s: &str) -> Option<()> {
        self.head(3, s.len() as u64)?;
        self.put(s.as_bytes())
    }

    /// The head of an array of `n` items, written next.
    pub fn array(&mut self, n: u64) -> Option<()> {
        self.head(4, n)
    }

    pub fn bool(&mut self, b: bool) -> Option<()> {
        self.put(&[if b { 0xF5 } else { 0xF4 }])
    }

    pub fn null(&mut self) -> Option<()> {
        self.put(&[0xF6])
    }

    /// An item already encoded, such as a field's value.
    pub fn raw(&mut self, item: &[u8]) -> Option<()> {
        self.put(item)
    }
}
