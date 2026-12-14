use std::cell::RefCell;
use std::io;

use zstd::bulk::{Compressor, Decompressor};

/// Maximum scratch buffer capacity retained in thread-local storage after a large compression.
const MAX_RETAINED_SCRATCH_BYTES: usize = 1024 * 1024;

/// Maximum decompressed allocation size attempted via the bulk single-shot fast path.
/// Larger frames fall back to streaming `zstd::decode_all` to avoid huge upfront allocations on
/// untrusted or oversized headers.
const MAX_BULK_DECOMPRESS_BYTES: usize = 64 * 1024 * 1024;

/// Standard zstd frame magic (0xFD2FB528 LE) and skippable frame magic range (0x184D2A50..=5F LE).
fn looks_like_zstd(input: &[u8]) -> bool {
    let Some(magic) = input.get(..4) else {
        return false;
    };
    let word = u32::from_le_bytes([magic[0], magic[1], magic[2], magic[3]]);
    word == 0xFD2F_B528 || (0x184D_2A50..=0x184D_2A5F).contains(&word)
}

struct ThreadLocalCompressor {
    level: i32,
    compressor: Compressor<'static>,
    scratch: Vec<u8>,
}

thread_local! {
    // ponytail: per-thread zstd CCtx + scratch buffer; avoids ~256KB-1MB context alloc/free per call.
    static COMPRESSOR: RefCell<Option<ThreadLocalCompressor>> = const { RefCell::new(None) };
    static DECOMPRESSOR: RefCell<Option<Decompressor<'static>>> = const { RefCell::new(None) };
}

/// Compresses `input` at `level` using a thread-local `zstd::bulk::Compressor` and passes the
/// compressed slice to `f` without copying it into a separate `Vec`.
pub fn zstd_compress_with<R>(
    input: &[u8],
    level: i32,
    f: impl FnOnce(&[u8]) -> R,
) -> io::Result<R> {
    COMPRESSOR.with_borrow_mut(|slot| {
        let state = match slot {
            Some(state) => {
                if state.level != level {
                    state.compressor.set_compression_level(level)?;
                    state.level = level;
                }
                state
            }
            None => slot.insert(ThreadLocalCompressor {
                level,
                compressor: Compressor::new(level)?,
                scratch: Vec::new(),
            }),
        };

        state.scratch.clear();
        let bound = zstd::zstd_safe::compress_bound(input.len());
        state.scratch.reserve(bound);
        state
            .compressor
            .compress_to_buffer(input, &mut state.scratch)?;

        let result = f(&state.scratch);

        if state.scratch.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            state.scratch = Vec::new();
        }

        Ok(result)
    })
}

/// Compresses `input` at `level` using a thread-local `zstd::bulk::Compressor`, returning an
/// exact-sized `Vec<u8>`.
pub fn zstd_compress(input: &[u8], level: i32) -> io::Result<Vec<u8>> {
    zstd_compress_with(input, level, |compressed| compressed.to_vec())
}

/// Decompresses `input` using a thread-local `zstd::bulk::Decompressor` when an upper bound is
/// available, falling back to streaming decompression otherwise.
pub fn zstd_decompress(input: &[u8]) -> io::Result<Vec<u8>> {
    if !looks_like_zstd(input) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a zstd frame",
        ));
    }

    if let Some(bound) = Decompressor::upper_bound(input)
        && bound <= MAX_BULK_DECOMPRESS_BYTES
    {
        return DECOMPRESSOR.with_borrow_mut(|slot| {
            let decompressor = match slot {
                Some(d) => d,
                None => slot.insert(Decompressor::new()?),
            };

            let mut out = Vec::with_capacity(bound);
            decompressor.decompress_to_buffer(input, &mut out)?;
            Ok(out)
        });
    }

    zstd::decode_all(input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn roundtrip_and_level_switch() {
        let data = b"hello relay zstd ".repeat(200);
        for level in [1, 3, 1] {
            let compressed = zstd_compress(&data, level).unwrap();
            assert_eq!(zstd_decompress(&compressed).unwrap(), data);
            assert_eq!(zstd::decode_all(compressed.as_slice()).unwrap(), data);
        }
    }

    #[test]
    fn decompress_empty_and_streaming_and_concatenated() {
        let empty = zstd_compress(b"", 1).unwrap();
        assert_eq!(zstd_decompress(&empty).unwrap(), b"");

        // Streaming frame without pledged content size in header.
        let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
        enc.write_all(b"streaming payload without content size")
            .unwrap();
        let streaming = enc.finish().unwrap();
        assert_eq!(
            zstd_decompress(&streaming).unwrap(),
            b"streaming payload without content size"
        );

        // Concatenated frames.
        let mut concat = zstd_compress(b"part one ", 1).unwrap();
        concat.extend_from_slice(&zstd_compress(b"part two", 1).unwrap());
        assert_eq!(zstd_decompress(&concat).unwrap(), b"part one part two");
    }

    #[test]
    fn decompress_rejects_non_zstd() {
        assert!(zstd_decompress(br#"{"json":true}"#).is_err());
        assert!(zstd_decompress(b"").is_err());
    }
}
