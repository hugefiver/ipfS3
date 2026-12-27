use bytes::{BufMut, Bytes, BytesMut};

const MAX32: u64 = u32::MAX as u64;

fn entry_fields(out: &mut BytesMut, zip64: bool) {
    out.put_u16_le(if zip64 { 45 } else { 20 });
    out.put_u16_le(0x0808); // UTF-8 names and a trailing data descriptor.
    out.put_u16_le(8); // Deflate
    out.put_u16_le(0);
    out.put_u16_le(0x0021); // DOS date 1980-01-01.
}

// Reserve room for worst-case Deflate expansion before committing the local header.
fn wide_sizes(size: u64) -> bool {
    size >= i32::MAX as u64
}

pub(super) fn local(name: &str, size: u64, offset: u64) -> Bytes {
    let wide = wide_sizes(size);
    let mut out = BytesMut::with_capacity(50 + name.len());
    out.put_u32_le(0x04034b50);
    entry_fields(&mut out, wide || offset >= MAX32);
    out.put_u32_le(0);
    out.put_u32_le(if wide { u32::MAX } else { 0 });
    out.put_u32_le(if wide { u32::MAX } else { 0 });
    out.put_u16_le(name.len() as u16);
    out.put_u16_le(if wide { 20 } else { 0 });
    out.extend_from_slice(name.as_bytes());
    if wide {
        out.put_u16_le(1);
        out.put_u16_le(16);
        out.put_u64_le(size);
        out.put_u64_le(0);
    }
    out.freeze()
}

pub(super) struct Entry {
    pub offset: u64,
    pub size: u64,
    pub compressed: u64,
    pub crc: u32,
}

impl Entry {
    pub fn descriptor(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(24);
        out.put_u32_le(0x08074b50);
        out.put_u32_le(self.crc);
        if wide_sizes(self.size) {
            out.put_u64_le(self.compressed);
            out.put_u64_le(self.size);
        } else {
            out.put_u32_le(self.compressed as u32);
            out.put_u32_le(self.size as u32);
        }
        out.freeze()
    }

    pub fn central(&self, name: &str) -> Bytes {
        let wide = wide_sizes(self.size);
        let far = self.offset >= MAX32;
        let extra = if wide { 16 } else { 0 } + if far { 8 } else { 0 };
        let mut out = BytesMut::with_capacity(74 + name.len());
        out.put_u32_le(0x02014b50);
        out.put_u16_le(45);
        entry_fields(&mut out, wide || far);
        out.put_u32_le(self.crc);
        out.put_u32_le(if wide {
            u32::MAX
        } else {
            self.compressed as u32
        });
        out.put_u32_le(if wide { u32::MAX } else { self.size as u32 });
        out.put_u16_le(name.len() as u16);
        out.put_u16_le(if extra != 0 { 4 + extra } else { 0 });
        out.put_u16_le(0); // comment length
        out.put_u16_le(0); // disk number
        out.put_u16_le(0); // internal attributes
        out.put_u32_le(0); // external attributes
        out.put_u32_le(self.offset.min(MAX32) as u32);
        out.extend_from_slice(name.as_bytes());
        if extra != 0 {
            out.put_u16_le(1);
            out.put_u16_le(extra);
            if wide {
                out.put_u64_le(self.size);
                out.put_u64_le(self.compressed);
            }
            if far {
                out.put_u64_le(self.offset);
            }
        }
        out.freeze()
    }
}

pub(super) fn end(count: u64, start: u64, len: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(98);
    if count >= u16::MAX as u64 || start >= MAX32 || len >= MAX32 {
        out.put_u32_le(0x06064b50);
        out.put_u64_le(44);
        out.put_u16_le(45);
        out.put_u16_le(45);
        out.put_u32_le(0);
        out.put_u32_le(0);
        out.put_u64_le(count);
        out.put_u64_le(count);
        out.put_u64_le(len);
        out.put_u64_le(start);
        out.put_u32_le(0x07064b50);
        out.put_u32_le(0);
        out.put_u64_le(start + len);
        out.put_u32_le(1);
    }
    out.put_u32_le(0x06054b50);
    out.put_u32_le(0);
    let count = count.min(u16::MAX as u64) as u16;
    out.put_u16_le(count);
    out.put_u16_le(count);
    out.put_u32_le(len.min(MAX32) as u32);
    out.put_u32_le(start.min(MAX32) as u32);
    out.put_u16_le(0);
    out.freeze()
}
