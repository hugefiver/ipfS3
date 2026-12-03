use super::*;
use crate::crypto::chunker::CHUNK_SIZE;
use std::sync::atomic::{AtomicU64, Ordering};

fn ciphertext_fixture(size: usize) -> (Arc<crate::crypto::ObjectKey>, Vec<Bytes>) {
    let key = Arc::new(crate::crypto::ObjectKey { bytes: [0x42; 32] });
    let plaintext = vec![0x5a; CHUNK_SIZE];
    let chunks = (0..size)
        .step_by(plaintext.len())
        .enumerate()
        .map(|(index, offset)| {
            let mut nonce = [0; 12];
            nonce[..8].copy_from_slice(&(index as u64).to_le_bytes());
            crate::crypto::aes_gcm::encrypt_chunk(
                &key,
                &nonce,
                &plaintext[..plaintext.len().min(size - offset)],
            )
            .unwrap()
        })
        .collect();
    (key, chunks)
}

struct RangeWork {
    read_bytes: u64,
    first_byte_read_bytes: u64,
}

async fn measure_range(
    key: Arc<crate::crypto::ObjectKey>,
    chunks: &[Bytes],
    size: u64,
    range: (u64, u64),
) -> RangeWork {
    let read = Arc::new(AtomicU64::new(0));
    let observed = read.clone();
    let encrypted_range = EncryptedRange::new(size, range.0, range.1);
    let (offset, end) = encrypted_range.ciphertext_bounds();
    let stride = chunks[0].len() as u64;
    let selected = chunks[(offset / stride) as usize..end.div_ceil(stride) as usize].to_vec();
    let input = futures_util::stream::iter(selected).map(move |chunk| {
        observed.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        Ok::<_, std::io::Error>(chunk)
    });
    let mut body =
        encrypted_object_body(input, key, Some(encrypted_range), "authentication failed");
    let mut first_byte_read_bytes = None;
    let mut returned_bytes = 0;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.unwrap();
        if first_byte_read_bytes.is_none() {
            first_byte_read_bytes = Some(read.load(Ordering::Relaxed));
        }
        assert!(chunk.iter().all(|byte| *byte == 0x5a));
        returned_bytes += chunk.len() as u64;
    }
    let read_bytes = read.load(Ordering::Relaxed);
    assert_eq!(returned_bytes, range.1 - range.0);
    assert_eq!(read_bytes, end - offset);
    RangeWork {
        read_bytes,
        first_byte_read_bytes: first_byte_read_bytes.unwrap(),
    }
}

#[tokio::test]
async fn encrypted_range_reads_only_covering_frames() {
    let boundary = CHUNK_SIZE as u64;
    let full_frame = boundary + 28;
    let final_frame = 7 + 28;
    let size = boundary * 4 + 7;
    let (key, chunks) = ciphertext_fixture(size as usize);
    for (range, expected_read, expected_first_byte_read) in [
        ((0, 4), full_frame, full_frame),
        ((boundary - 2, boundary), full_frame, full_frame),
        ((boundary - 2, boundary + 2), 2 * full_frame, full_frame),
        ((size - 4, size), final_frame, final_frame),
    ] {
        let work = measure_range(key.clone(), &chunks, size, range).await;
        assert_eq!(work.read_bytes, expected_read);
        assert_eq!(work.first_byte_read_bytes, expected_first_byte_read);
    }
}
