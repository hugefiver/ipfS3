use std::collections::HashSet;

use serde::Deserialize;

use super::directory::{MAX_DEPTH, MAX_FILES, MAX_MANIFEST_BYTES};
use super::verification::{bounded_control_json, limited_response_json};
use super::{KuboClient, add::parse_added_cid};
use crate::error::{AppError, AppResult};
use crate::store::manifest::File;

#[cfg(test)]
mod tests;

fn invalid() -> AppError {
    AppError::InvalidArgument("invalid UnixFS source or entry".into())
}

fn limit() -> AppError {
    AppError::InvalidArgument("UnixFS directory exceeds limits".into())
}

fn cid(value: &str) -> AppResult<cid::Cid> {
    let cid = parse_added_cid(value).map_err(|_| invalid())?;
    if !matches!(cid.codec(), 0x70 | 0x55) {
        return Err(invalid());
    }
    Ok(cid::Cid::new_v1(cid.codec(), *cid.hash()))
}

fn safe_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains(['/', '\\', '\0'])
}

fn check_path(path: &str) -> AppResult<()> {
    if !path.is_empty() && (path.split('/').count() > MAX_DEPTH || !path.split('/').all(safe_name))
    {
        return Err(invalid());
    }
    Ok(())
}

fn rpc(
    kubo: &KuboClient,
    operation: &str,
    arg: &str,
    option: (&str, &str),
) -> AppResult<reqwest::RequestBuilder> {
    let mut url = reqwest::Url::parse(&format!("{}/api/v0/{operation}", kubo.base_url()))
        .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
    url.query_pairs_mut()
        .append_pair("arg", arg)
        .append_pair(option.0, option.1);
    Ok(kubo.http().post(url))
}

fn split_source(source: &str) -> AppResult<(&str, &str)> {
    let source = source.strip_suffix('/').unwrap_or(source);
    let (name, path) = source.split_once('/').unwrap_or((source, ""));
    if !safe_name(name) || source.ends_with('/') {
        return Err(invalid());
    }
    check_path(path)?;
    Ok((name, path))
}

pub(crate) async fn resolve(kubo: &KuboClient, source: &str) -> AppResult<(String, String)> {
    #[derive(Deserialize)]
    struct Resolution {
        #[serde(rename = "Path")]
        path: String,
    }

    let ipns = source.strip_prefix("/ipns/");
    let ipfs = source.strip_prefix("/ipfs/");
    let (name, suffix) = split_source(ipns.or(ipfs).unwrap_or(source))?;
    if ipfs.is_some() || (ipns.is_none() && !name.contains('.')) {
        return Ok((cid(name)?.to_string(), suffix.into()));
    }
    if !name.split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    }) {
        return Err(invalid());
    }
    let (operation, arg) = if ipns.is_some() {
        ("name/resolve", format!("/ipns/{name}"))
    } else {
        ("dns", name.to_owned())
    };
    let resolved: Resolution = bounded_control_json(
        rpc(kubo, operation, &arg, ("recursive", "true"))?,
        operation,
    )
    .await?;
    let (root, path) = split_source(resolved.path.strip_prefix("/ipfs/").ok_or_else(invalid)?)?;
    let path = [path, suffix]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    check_path(&path)?;
    Ok((cid(root)?.to_string(), path))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Stat {
    hash: String,
    #[serde(rename = "Type")]
    kind: String,
    size: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listing {
    objects: [Directory; 1],
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Directory {
    hash: String,
    links: Vec<Link>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Link {
    name: String,
    hash: String,
    #[serde(rename = "Type")]
    kind: u8,
    size: u64,
}

fn file(path: String, cid: String, size: u64, remaining: &mut u64) -> AppResult<File> {
    *remaining = remaining.checked_sub(size).ok_or_else(limit)?;
    Ok(File {
        path,
        cid,
        size: size.try_into().map_err(|_| limit())?,
        ..File::default()
    })
}

/// A standalone file has no relative name; only a CAR with a target key can publish it.
pub(crate) async fn walk(
    kubo: &KuboClient,
    root: &str,
    subpath: &str,
    offline: bool,
    max_bytes: u64,
) -> AppResult<Vec<File>> {
    let root = cid(root)?;
    check_path(subpath)?;
    let mut arg = format!("/ipfs/{root}");
    if !subpath.is_empty() {
        arg.push('/');
        arg.push_str(subpath);
    }
    let policy = (
        "offline",
        if offline || kubo.local_reads_only() {
            "true"
        } else {
            "false"
        },
    );
    let stat: Stat =
        bounded_control_json(rpc(kubo, "files/stat", &arg, policy)?, "UnixFS stat").await?;
    let selected = cid(&stat.hash)?;
    if subpath.is_empty() && selected != root {
        return Err(AppError::kubo_rpc_detail("unexpected UnixFS root"));
    }
    let mut remaining = max_bytes;
    if stat.kind == "file" {
        return Ok(vec![file(
            String::new(),
            selected.to_string(),
            stat.size.ok_or_else(invalid)?,
            &mut remaining,
        )?]);
    }
    if stat.kind != "directory" || selected.codec() != 0x70 {
        return Err(invalid());
    }
    let mut pending = vec![(selected, String::new(), 1)];
    let mut directories = 1;
    let mut metadata = MAX_MANIFEST_BYTES;
    let mut files = Vec::new();
    while let Some((directory, prefix, depth)) = pending.pop() {
        let response = rpc(kubo, "ls", &directory.to_string(), policy)?
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(AppError::kubo_rpc_status(response.status()));
        }
        let Listing { objects: [object] } =
            limited_response_json(response, MAX_MANIFEST_BYTES).await?;
        if cid(&object.hash)? != directory {
            return Err(AppError::kubo_rpc_detail("unexpected UnixFS listing"));
        }
        let mut names = HashSet::new();
        for link in &object.links {
            if !safe_name(&link.name) || !names.insert(&link.name) {
                return Err(invalid());
            }
            let child = cid(&link.hash)?;
            let path = format!("{prefix}{}", link.name);
            metadata = metadata
                .checked_sub(path.len() + link.hash.len())
                .ok_or_else(limit)?;
            match link.kind {
                1 | 5 if child.codec() == 0x70 => {
                    directories += 1;
                    if directories > MAX_FILES || depth >= MAX_DEPTH {
                        return Err(limit());
                    }
                    pending.push((child, format!("{path}/"), depth + 1));
                }
                2 => {
                    if files.len() == MAX_FILES {
                        return Err(limit());
                    }
                    files.push(file(path, child.to_string(), link.size, &mut remaining)?);
                }
                _ => return Err(invalid()),
            }
        }
    }
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}
