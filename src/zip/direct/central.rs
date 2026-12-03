use std::collections::BTreeMap;

use s3s::S3Result;
use tokio::io::{AsyncRead, AsyncReadExt};

use super::{LocalFile, invalid};

fn short(bytes: &[u8], i: usize) -> u16 {
    u16::from_le_bytes(bytes[i..i + 2].try_into().unwrap())
}
fn long(bytes: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap())
}
fn wide(bytes: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap())
}

pub(super) struct ExtraFields<'a> {
    zip64: Option<&'a [u8]>,
    pub(super) unicode_path: Option<&'a [u8]>,
}

pub(super) fn extra_fields(mut fields: &[u8]) -> S3Result<ExtraFields<'_>> {
    let (mut zip64, mut unicode_path) = (None, None);
    while !fields.is_empty() {
        if fields.len() < 4 {
            return Err(invalid());
        }
        let len = usize::from(short(fields, 2));
        let data = fields.get(4..4 + len).ok_or_else(invalid)?;
        match short(fields, 0) {
            1 if zip64.replace(data).is_some() => return Err(invalid()),
            0x7075 if unicode_path.replace(data).is_some() => return Err(invalid()),
            _ => (),
        }
        fields = &fields[4 + len..];
    }
    Ok(ExtraFields {
        zip64,
        unicode_path,
    })
}

pub(super) async fn check<R: AsyncRead + Unpin>(
    r: &mut R,
    start: u64,
    mut files: BTreeMap<u64, LocalFile>,
) -> S3Result<()> {
    let count = files.len() as u64;
    let mut length = 0;
    let mut signature = 0x02014b50;
    let mut variable = Vec::new();
    while signature == 0x02014b50 {
        let mut h = [0; 42];
        r.read_exact(&mut h).await.map_err(|_| invalid())?;
        let name_len = usize::from(short(&h, 24));
        let extra_len = usize::from(short(&h, 26));
        let comment_len = usize::from(short(&h, 28));
        if short(&h, 30) != 0 || files.is_empty() {
            return Err(invalid());
        }
        variable.resize(name_len + extra_len + comment_len, 0);
        r.read_exact(&mut variable).await.map_err(|_| invalid())?;
        let extra = extra_fields(&variable[name_len..name_len + extra_len])?;
        let mut zip64 = extra.zip64.unwrap_or_default();
        let mut expand = |value: u32| -> S3Result<u64> {
            if value != u32::MAX {
                return Ok(value.into());
            }
            if zip64.len() < 8 {
                return Err(invalid());
            }
            let value = wide(zip64, 0);
            zip64 = &zip64[8..];
            Ok(value)
        };
        let size = expand(long(&h, 20))?;
        let compressed = expand(long(&h, 16))?;
        let offset = expand(long(&h, 38))?;
        let local = files.remove(&offset).ok_or_else(invalid)?;
        let names_match = match (&local.alias, extra.unicode_path) {
            (Some((legacy, crc)), Some(field)) => {
                legacy == &variable[..name_len]
                    && field.first() == Some(&1)
                    && field.get(1..5) == Some(crc)
                    && field.get(5..) == Some(local.name.as_bytes())
            }
            (None, None) => local.name.as_bytes() == &variable[..name_len],
            _ => false,
        };
        if !names_match
            || local.flags != short(&h, 4)
            || local.method != short(&h, 6)
            || local.crc != long(&h, 12)
            || local.size != size
            || local.compressed != compressed
        {
            return Err(invalid());
        }
        length += 46 + variable.len() as u64;
        signature = r.read_u32_le().await.map_err(|_| invalid())?;
    }
    if !files.is_empty() {
        return Err(invalid());
    }
    end(r, signature, count, length, start).await
}

pub(super) async fn end<R: AsyncRead + Unpin>(
    r: &mut R,
    mut signature: u32,
    count: u64,
    length: u64,
    start: u64,
) -> S3Result<()> {
    let zip64 = signature == 0x06064b50;
    if zip64 {
        let mut end64 = [0; 52];
        r.read_exact(&mut end64).await.map_err(|_| invalid())?;
        if wide(&end64, 0) != 44
            || long(&end64, 12) != 0
            || long(&end64, 16) != 0
            || wide(&end64, 20) != count
            || wide(&end64, 28) != count
            || wide(&end64, 36) != length
            || wide(&end64, 44) != start
        {
            return Err(invalid());
        }
        let mut locator = [0; 20];
        r.read_exact(&mut locator).await.map_err(|_| invalid())?;
        if long(&locator, 0) != 0x07064b50
            || long(&locator, 4) != 0
            || wide(&locator, 8) != start + length
            || long(&locator, 16) != 1
        {
            return Err(invalid());
        }
        signature = r.read_u32_le().await.map_err(|_| invalid())?;
    }
    if signature != 0x06054b50 {
        return Err(invalid());
    }
    let mut h = [0; 18];
    r.read_exact(&mut h).await.map_err(|_| invalid())?;
    let matches = |actual: u64, expected: u64, sentinel: u64| {
        actual == expected || (zip64 && actual == sentinel)
    };
    if long(&h, 0) != 0
        || !matches(short(&h, 4).into(), count, 65535)
        || !matches(short(&h, 6).into(), count, 65535)
        || !matches(long(&h, 8).into(), length, u32::MAX.into())
        || !matches(long(&h, 12).into(), start, u32::MAX.into())
    {
        return Err(invalid());
    }
    let mut comment = vec![0; usize::from(short(&h, 16))];
    r.read_exact(&mut comment).await.map_err(|_| invalid())?;
    if r.read(&mut [0; 1]).await.map_err(|_| invalid())? != 0 {
        return Err(invalid());
    }
    Ok(())
}
