//! Lossless Facebook Gorilla (VLDB 2015) time-series chunk compression.
//!
//! Combines:
//! - **Delta-of-Delta (DoD)** bit-packed timestamps (1 bit per sample for regular intervals)
//! - **XOR** IEEE-754 `f64` value compression (1 bit per sample for unchanged values)
//!
//! Achieves ~1.3–2.2 bytes/sample on typical monitoring workloads vs. 16 bytes/sample raw
//! (an 8×–12× memory and disk reduction) with zero external dependencies.

use super::Sample;

struct BitWriter {
    buf: Vec<u8>,
    cur: u8,
    bits_used: u8,
}

impl BitWriter {
    fn with_capacity(bytes: usize) -> Self {
        Self {
            buf: Vec::with_capacity(bytes),
            cur: 0,
            bits_used: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, bit: bool) {
        self.cur = (self.cur << 1) | u8::from(bit);
        self.bits_used += 1;
        if self.bits_used == 8 {
            self.buf.push(self.cur);
            self.cur = 0;
            self.bits_used = 0;
        }
    }

    #[inline]
    fn write_bits(&mut self, val: u64, nbits: u32) {
        debug_assert!(nbits <= 64);
        for shift in (0..nbits).rev() {
            self.write_bit(((val >> shift) & 1) != 0);
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.bits_used > 0 {
            self.cur <<= 8 - self.bits_used;
            self.buf.push(self.cur);
        }
        self.buf
    }
}

struct BitReader<'a> {
    buf: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, bit_pos: 0 }
    }

    #[inline]
    fn read_bit(&mut self) -> Option<bool> {
        let byte_idx = self.bit_pos >> 3;
        if byte_idx >= self.buf.len() {
            return None;
        }
        let bit_idx = 7 - (self.bit_pos & 7);
        self.bit_pos += 1;
        Some(((self.buf[byte_idx] >> bit_idx) & 1) != 0)
    }

    #[inline]
    fn read_bits(&mut self, nbits: u32) -> Option<u64> {
        debug_assert!(nbits <= 64);
        let mut out = 0u64;
        for _ in 0..nbits {
            out = (out << 1) | u64::from(self.read_bit()?);
        }
        Some(out)
    }
}

/// Encodes a non-empty slice of timestamp-sorted `Sample`s into a Gorilla compressed byte block.
pub fn encode_chunk(samples: &[Sample]) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }
    let mut w = BitWriter::with_capacity(samples.len() * 2 + 16);
    // Header: sample count (u32 big-endian).
    w.write_bits(samples.len() as u64, 32);

    // Sample 0: full 64-bit timestamp + full 64-bit f64 bits.
    let first = samples[0];
    w.write_bits(first.ts_ms, 64);
    let mut prev_val = first.value.to_bits();
    w.write_bits(prev_val, 64);

    if samples.len() == 1 {
        return w.finish();
    }

    // Sample 1: signed 64-bit delta for timestamp + XOR value.
    let mut prev_ts = first.ts_ms;
    let mut prev_delta: i128 = (samples[1].ts_ms as i128) - (prev_ts as i128);
    w.write_bits((prev_delta as i64) as u64, 64);
    prev_ts = samples[1].ts_ms;

    let mut prev_leading: u32 = u32::MAX;
    let mut prev_trailing: u32 = 0;

    encode_xor_value(
        &mut w,
        samples[1].value.to_bits(),
        &mut prev_val,
        &mut prev_leading,
        &mut prev_trailing,
    );

    // Samples 2..N: Delta-of-Delta timestamp + XOR value.
    for s in &samples[2..] {
        let delta: i128 = (s.ts_ms as i128) - (prev_ts as i128);
        let dod: i128 = delta - prev_delta;
        prev_ts = s.ts_ms;
        prev_delta = delta;

        if dod == 0 {
            w.write_bit(false);
        } else if (-63..=64).contains(&dod) {
            w.write_bits(0b10, 2);
            w.write_bits((dod + 63) as u64, 7);
        } else if (-255..=256).contains(&dod) {
            w.write_bits(0b110, 3);
            w.write_bits((dod + 255) as u64, 9);
        } else if (-2047..=2048).contains(&dod) {
            w.write_bits(0b1110, 4);
            w.write_bits((dod + 2047) as u64, 12);
        } else {
            w.write_bits(0b1111, 4);
            w.write_bits((dod as i64) as u64, 64);
        }

        encode_xor_value(
            &mut w,
            s.value.to_bits(),
            &mut prev_val,
            &mut prev_leading,
            &mut prev_trailing,
        );
    }

    w.finish()
}

#[inline]
fn encode_xor_value(
    w: &mut BitWriter,
    val_bits: u64,
    prev_val: &mut u64,
    prev_leading: &mut u32,
    prev_trailing: &mut u32,
) {
    let xor = val_bits ^ *prev_val;
    *prev_val = val_bits;
    if xor == 0 {
        w.write_bit(false);
        return;
    }
    w.write_bit(true);
    let leading = xor.leading_zeros().min(31);
    let trailing = xor.trailing_zeros();
    if *prev_leading != u32::MAX && leading >= *prev_leading && trailing >= *prev_trailing {
        // Control bit '0': reuse previous meaningful bit window.
        w.write_bit(false);
        let sig_bits = 64 - *prev_leading - *prev_trailing;
        w.write_bits(xor >> *prev_trailing, sig_bits);
    } else {
        // Control bit '1': emit new 5-bit leading + 6-bit (sig_bits - 1) + meaningful bits.
        w.write_bit(true);
        let sig_bits = 64 - leading - trailing;
        w.write_bits(leading as u64, 5);
        w.write_bits((sig_bits - 1) as u64, 6);
        w.write_bits(xor >> trailing, sig_bits);
        *prev_leading = leading;
        *prev_trailing = trailing;
    }
}

/// Decodes a Gorilla-compressed chunk back into exact `Sample`s.
pub fn decode_chunk(bytes: &[u8]) -> Option<Vec<Sample>> {
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    let mut r = BitReader::new(bytes);
    let count = r.read_bits(32)? as usize;
    if count == 0 {
        return Some(Vec::new());
    }
    let mut out = Vec::with_capacity(count.min(65_536));

    // Sample 0
    let mut prev_ts = r.read_bits(64)?;
    let mut prev_val = r.read_bits(64)?;
    out.push(Sample {
        ts_ms: prev_ts,
        value: f64::from_bits(prev_val),
    });
    if count == 1 {
        return Some(out);
    }

    // Sample 1
    let mut prev_delta = (r.read_bits(64)? as i64) as i128;
    prev_ts = ((prev_ts as i128) + prev_delta) as u64;
    let mut prev_leading = 0u32;
    let mut prev_trailing = 0u32;
    let val1 = decode_xor_value(&mut r, &mut prev_val, &mut prev_leading, &mut prev_trailing)?;
    out.push(Sample {
        ts_ms: prev_ts,
        value: f64::from_bits(val1),
    });

    // Samples 2..count
    for _ in 2..count {
        let dod: i128 = if !r.read_bit()? {
            0
        } else if !r.read_bit()? {
            (r.read_bits(7)? as i128) - 63
        } else if !r.read_bit()? {
            (r.read_bits(9)? as i128) - 255
        } else if !r.read_bit()? {
            (r.read_bits(12)? as i128) - 2047
        } else {
            (r.read_bits(64)? as i64) as i128
        };
        let delta = prev_delta + dod;
        prev_ts = ((prev_ts as i128) + delta) as u64;
        prev_delta = delta;

        let val_bits =
            decode_xor_value(&mut r, &mut prev_val, &mut prev_leading, &mut prev_trailing)?;
        out.push(Sample {
            ts_ms: prev_ts,
            value: f64::from_bits(val_bits),
        });
    }

    Some(out)
}

#[inline]
fn decode_xor_value(
    r: &mut BitReader<'_>,
    prev_val: &mut u64,
    prev_leading: &mut u32,
    prev_trailing: &mut u32,
) -> Option<u64> {
    if !r.read_bit()? {
        return Some(*prev_val);
    }
    let xor = if !r.read_bit()? {
        let sig_bits = 64 - *prev_leading - *prev_trailing;
        r.read_bits(sig_bits)? << *prev_trailing
    } else {
        let leading = r.read_bits(5)? as u32;
        let sig_bits = (r.read_bits(6)? as u32) + 1;
        let trailing = 64u32.checked_sub(leading + sig_bits)?;
        *prev_leading = leading;
        *prev_trailing = trailing;
        r.read_bits(sig_bits)? << trailing
    };
    *prev_val ^= xor;
    Some(*prev_val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_gorilla_roundtrip_and_compression_ratio() {
        // 1,000 regular 1s samples with gently drifting CPU gauge values
        let samples: Vec<Sample> = (0..1000u64)
            .map(|i| Sample {
                ts_ms: 1_700_000_000_000 + i * 1_000,
                value: 42.5 + ((i % 7) as f64) * 0.25,
            })
            .collect();
        let encoded = encode_chunk(&samples);
        let decoded = decode_chunk(&encoded).expect("decode failed");
        assert_eq!(decoded, samples);

        let raw_bytes = samples.len() * 16;
        let bytes_per_sample = encoded.len() as f64 / samples.len() as f64;
        assert!(
            encoded.len() * 6 < raw_bytes,
            "expected >= 6x Gorilla compression, got {:.2} B/sample ({} vs {} B)",
            bytes_per_sample,
            encoded.len(),
            raw_bytes
        );
    }

    #[test]
    fn test_gorilla_edge_values() {
        let samples = vec![
            Sample {
                ts_ms: 100,
                value: 0.0,
            },
            Sample {
                ts_ms: 105,
                value: -12345.6789,
            },
            Sample {
                ts_ms: 105 + 500_000,
                value: 1e-300,
            },
            Sample {
                ts_ms: 105 + 500_001,
                value: f64::MAX,
            },
            Sample {
                ts_ms: 105 + 500_002,
                value: -f64::MIN_POSITIVE,
            },
            Sample {
                ts_ms: 105 + 500_003,
                value: -f64::MIN_POSITIVE,
            },
        ];
        let encoded = encode_chunk(&samples);
        let decoded = decode_chunk(&encoded).unwrap();
        assert_eq!(decoded.len(), samples.len());
        for (a, b) in decoded.iter().zip(samples.iter()) {
            assert_eq!(a.ts_ms, b.ts_ms);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
    }
}
