use crate::error::{AppError, AppResult};
use serde_json::{Value, json};

// A colon cannot occur in an HTTP metadata header name.
const KEY: &str = "ipfs-s3:multipart-layout";

fn invalid() -> AppError {
    AppError::Internal("invalid multipart layout".into())
}

pub(crate) fn attach(
    metadata: &mut Option<Value>,
    parts: impl IntoIterator<Item = (i32, i64)>,
) -> AppResult<()> {
    let fields = metadata
        .get_or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(invalid)?;
    fields.insert(
        KEY.into(),
        parts
            .into_iter()
            .map(|(number, size)| json!([number, size]))
            .collect(),
    );
    Ok(())
}

pub(crate) fn bounds(
    metadata: Option<&Value>,
    total: u64,
    number: i32,
) -> AppResult<Option<(u64, u64, i32)>> {
    let mut selected = None;
    let count = visit(metadata, total, |current, start, end| {
        if current == number {
            selected = Some((start, end));
        }
    })?;
    Ok(selected
        .zip(count)
        .map(|((start, end), count)| (start, end, count)))
}

pub(crate) fn visit(
    metadata: Option<&Value>,
    total: u64,
    mut part_bounds: impl FnMut(i32, u64, u64),
) -> AppResult<Option<i32>> {
    let Some(layout) = metadata.and_then(|value| value.get(KEY)) else {
        return Ok(None);
    };
    let parts = layout.as_array().ok_or_else(invalid)?;
    if !(1..=10_000).contains(&parts.len()) {
        return Err(invalid());
    }
    let mut previous = 0;
    let mut start = 0_u64;
    for (index, part) in parts.iter().enumerate() {
        let (current, size) =
            <(i32, u64) as serde::Deserialize>::deserialize(part).map_err(|_| invalid())?;
        if current <= previous || current > 10_000 || (size == 0 && index + 1 < parts.len()) {
            return Err(invalid());
        }
        let end = start.checked_add(size).ok_or_else(invalid)?;
        part_bounds(current, start, end);
        previous = current;
        start = end;
    }
    if start != total {
        return Err(invalid());
    }
    Ok(Some(parts.len() as i32))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_layout_is_not_a_missing_part_or_a_valid_prefix() {
        for layout in [
            json!([]),
            json!([[1, 4], [1, 0]]),
            json!([[1, 4], [10001, 0]]),
            json!([[1, 4], [2, -1]]),
            json!([[1, 4], [2, 1]]),
            json!([[1, 4], [2, u64::MAX]]),
            json!([[1, 4, 0]]),
            json!("invalid"),
        ] {
            let metadata = json!({(KEY): layout});
            assert!(matches!(
                bounds(Some(&metadata), 4, 1),
                Err(AppError::Internal(_))
            ));
        }
    }
}
