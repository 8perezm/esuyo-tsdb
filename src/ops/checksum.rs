use super::*;

// ---------------------------------------------------------------------------
// CRC32C (streaming; same Castagnoli polynomial as the WAL)
// ---------------------------------------------------------------------------

/// Streaming CRC32C hasher. Delegates to the partition module's
/// hasher, which is hardware-accelerated (SSE4.2 `crc32` instruction)
/// where available and bit-identical to the software table loop this
/// type used before (round-5 HIGH B: the byte-at-a-time loop cost
/// ~92 MB/s, which dominated the backup checksum pass). The values
/// are unchanged — same Castagnoli polynomial, same init/final XOR —
/// so every on-disk CRC and manifest format stays compatible.
#[derive(Debug, Clone)]
pub struct Crc32c {
    inner: crate::partition::Crc32cStream,
}

impl Default for Crc32c {
    fn default() -> Self {
        Self {
            inner: crate::partition::Crc32cStream::new(),
        }
    }
}

impl Crc32c {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn finish(&self) -> u32 {
        self.inner.finish()
    }
}

/// One-shot CRC32C of `data` (matches `crate::repl::log::crc32c`).
pub fn crc32c(data: &[u8]) -> u32 {
    let mut h = Crc32c::new();
    h.update(data);
    h.finish()
}

// ---------------------------------------------------------------------------
// SHA-256 (MED-2): backup integrity against a writer to the backup
// store. CRC32C is linear and trivially collidable (a 4-byte patch
// restores any recorded CRC), so v3 manifests also record a SHA-256
// per file and plain verify/restore check it when present.
// Implemented here directly: `sha2` is an existing dependency but is
// gated behind the `server` feature, and `ops` is compiled in every
// feature combination — a small self-contained implementation keeps
// `--no-default-features` builds covered with no new dependency.
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Streaming SHA-256 hasher (see the MED-2 note above).
#[derive(Debug, Clone)]
pub struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_len: u64,
}

impl Default for Sha256 {
    fn default() -> Self {
        Sha256 {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_len: 0,
        }
    }
}

impl Sha256 {
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn compress(state: &mut [u32; 8], block: &[u8]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h) = (
            state[0], state[1], state[2], state[3], state[4], state[5], state[6], state[7],
        );
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.state, &block);
                self.buf_len = 0;
            }
        }
        while data.len() >= 64 {
            Self::compress(&mut self.state, &data[..64]);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    pub fn finish(&self) -> [u8; 32] {
        let mut h = self.clone();
        let bit_len = h.total_len.wrapping_mul(8);
        h.update(&[0x80]);
        while h.buf_len != 56 {
            h.update(&[0]);
        }
        h.update(&bit_len.to_be_bytes());
        let mut out = [0u8; 32];
        for (i, word) in h.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    /// Lowercase hex digest.
    pub fn finish_hex(&self) -> String {
        h_to_hex(&self.finish())
    }
}

fn h_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// One-shot SHA-256 hex digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    h.finish_hex()
}

/// Copy `src` to `dst` streaming, computing CRC32C + SHA-256. Returns
/// `(bytes_written, crc, sha256)`. The destination file is fsynced
/// and tightened to `0600`.
pub(super) fn copy_file_crc(src: &Path, dst: &Path) -> OpsResult<FileHash> {
    let (hash, _prefix) = copy_file_crc_impl(src, dst, None)?;
    Ok(hash)
}

/// Like [`copy_file_crc`] but also returns the CRC32C of the first
/// `prefix_len` bytes (`None` when the file ends before that many
/// bytes). Lets the offline backup verify a column file against its
/// `.checksums` entry *while copying it* — the same buffer feeds the
/// copy, the manifest CRC/SHA-256 and the sidecar prefix check, so
/// source verification adds no second read of the file (round-5
/// HIGH B).
pub(super) fn copy_file_crc_prefix(
    src: &Path,
    dst: &Path,
    prefix_len: u64,
) -> OpsResult<(FileHash, Option<u32>)> {
    copy_file_crc_impl(src, dst, Some(prefix_len))
}

fn copy_file_crc_impl(
    src: &Path,
    dst: &Path,
    prefix_len: Option<u64>,
) -> OpsResult<(FileHash, Option<u32>)> {
    use std::io::{Read, Write};
    let mut input = fs::File::open(src)?;
    let mut output = fs::File::create(dst)?;
    set_file_mode_0600(dst);
    let mut hasher = Crc32c::new();
    let mut prefix_hasher = Crc32c::new();
    // HIGH B: when the recorded prefix covers the whole file
    // (the overwhelmingly common case — sidecar recorded length ==
    // actual length), the prefix CRC *is* the full-file CRC: skip the
    // second CRC pass over every byte. Only a recorded prefix
    // strictly shorter than the file needs its own running hasher.
    // (Offline sources are lock-held and stable, so the metadata
    // length cannot race the copy.)
    let src_len = fs::metadata(src).map(|m| m.len()).unwrap_or(u64::MAX);
    let prefix_active = prefix_len.is_some_and(|len| len < src_len);
    let mut prefix_left = prefix_len.unwrap_or(0);
    let mut sha = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        output.write_all(chunk)?;
        hasher.update(chunk);
        sha.update(chunk);
        if prefix_active && prefix_left > 0 {
            let take = (prefix_left.min(n as u64)) as usize;
            prefix_hasher.update(&chunk[..take]);
            prefix_left -= take as u64;
        }
        total += n as u64;
    }
    backup_sync_check()?;
    output.sync_all()?;
    let full_crc = hasher.finish();
    let prefix_crc = match prefix_len {
        Some(len) if total == len => Some(full_crc),
        Some(len) if total > len && prefix_active => Some(prefix_hasher.finish()),
        _ => None,
    };
    Ok(((total, full_crc, sha.finish_hex()), prefix_crc))
}

/// `(size, crc32c, sha256hex)` of an existing file, streamed.
pub(super) fn file_crc(path: &Path) -> OpsResult<FileHash> {
    use std::io::Read;
    let mut input = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut sha = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        sha.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hasher.finish(), sha.finish_hex()))
}

/// CRC32C of the first `len` bytes of `path`; `None` when the file
/// ends before `len` bytes (short read).
pub(super) fn prefix_crc32c(path: &Path, len: u64) -> OpsResult<Option<u32>> {
    use std::io::Read;
    let mut input = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut remaining = len;
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            return Ok(None);
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(Some(hasher.finish()))
}
