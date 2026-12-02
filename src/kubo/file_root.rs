use super::{BuildResult, DirectoryBuildError, Link, file_size, parse_cid, put_node};
use crate::kubo::KuboClient;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[path = "file_root_tests.rs"]
mod tests;

const FANOUT: usize = 174;

fn varint(mut value: u64, bytes: &mut Vec<u8>) {
    while value >= 128 {
        bytes.push((value as u8) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

struct Child {
    cid: cid::Cid,
    logical: u64,
    cumulative: u64,
}

pub(crate) async fn build_file_root(
    kubo: &KuboClient,
    parts: &[(String, i64)],
) -> BuildResult<String> {
    use futures_util::future::try_join_all;
    use std::collections::{BTreeMap, BTreeSet};

    if let [(cid, _)] = parts {
        return Ok(cid.clone());
    }
    let cancel = &CancellationToken::new();
    let unique = parts
        .iter()
        .map(|(cid, _)| cid.clone())
        .collect::<BTreeSet<_>>();
    let mut stats = BTreeMap::new();
    let mut unique = unique.into_iter();
    while unique.len() > 0 {
        let mut queries = Vec::new();
        for text in unique.by_ref().take(8) {
            let cid = parse_cid(&text)?;
            queries.push(async move {
                let size = file_size(kubo, &cid, cancel).await?;
                Ok::<_, DirectoryBuildError>((text, (cid, size)))
            });
        }
        stats.extend(try_join_all(queries).await?);
    }
    let mut level = Vec::with_capacity(parts.len());
    for (text, size) in parts {
        let (cid, cumulative) = stats[text.as_str()];
        level.push(Child {
            cid,
            cumulative,
            logical: (*size)
                .try_into()
                .map_err(|_| DirectoryBuildError::InvalidManifest)?,
        });
    }
    while level.len() > 1 {
        let mut parents = Vec::with_capacity(level.len().div_ceil(FANOUT));
        for children in level.chunks(FANOUT) {
            let logical = children.iter().map(|c| c.logical).sum();
            let mut data = vec![0x08, 0x02, 0x18]; // UnixFS File, filesize, repeated blocksizes.
            varint(logical, &mut data);
            let mut links = Vec::with_capacity(children.len());
            for child in children {
                data.push(0x20);
                varint(child.logical, &mut data);
                links.push(Link {
                    name: String::new(),
                    cid: child.cid,
                    size: child.cumulative,
                });
            }
            let (cid, cumulative) = put_node(kubo, &links, &data, false, cancel).await?;
            parents.push(Child {
                cid,
                logical,
                cumulative,
            });
        }
        level = parents;
    }
    level
        .pop()
        .map(|root| root.cid.to_string())
        .ok_or(DirectoryBuildError::InvalidManifest)
}
