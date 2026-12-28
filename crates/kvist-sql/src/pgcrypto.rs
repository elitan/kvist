//! `pgcrypto` password hashing: `gen_salt(type [, iter_count])` and `crypt(password, salt)`.
//!
//! Supports Blowfish bcrypt (`bf`: `$2a$`, `$2b$`, `$2y$`, `$2x$`) and MD5-crypt (`md5`: `$1$`),
//! matching PostgreSQL's `contrib/pgcrypto` output format and OpenBSD test vectors.

use md5::Digest;
use rand::TryRngCore;
use rand::rngs::OsRng;

use crate::error::{SqlError, SqlResult};
use crate::eval::count_volatile_call;
use crate::pgcrypto_tables::{INIT_P, INIT_S};

const BCRYPT_B64: &[u8; 64] = b"./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
const MD5_B64: &[u8; 64] = b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const BCRYPT_MAGIC: &[u8; 24] = b"OrpheanBeholderScryDoubt";
const BCRYPT_DEFAULT_COST: u32 = 6;
const BCRYPT_MIN_COST: u32 = 4;
const BCRYPT_MAX_COST: u32 = 31;

/// `gen_salt(kind [, iter_count])`.
pub(crate) fn gen_salt(kind: &str, iter_count: Option<i64>) -> SqlResult<String> {
    match kind {
        "bf" => {
            let cost = match iter_count {
                Some(n) => u32::try_from(n)
                    .ok()
                    .filter(|c| (BCRYPT_MIN_COST..=BCRYPT_MAX_COST).contains(c))
                    .ok_or_else(|| SqlError::Pg {
                        code: "22023",
                        message: "invalid iteration count".into(),
                    })?,
                None => BCRYPT_DEFAULT_COST,
            };
            count_volatile_call();
            let mut salt = [0u8; 16];
            OsRng
                .try_fill_bytes(&mut salt)
                .map_err(|_| SqlError::internal("could not generate random salt"))?;
            Ok(format!("$2a${cost:02}${}", bcrypt_b64_encode(&salt)))
        }
        "md5" => {
            if iter_count.is_some() {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: "Cannot use \"md5\": md5 does not accept iter_count".into(),
                });
            }
            count_volatile_call();
            let mut raw = [0u8; 6];
            OsRng
                .try_fill_bytes(&mut raw)
                .map_err(|_| SqlError::internal("could not generate random salt"))?;
            let mut encoded = String::with_capacity(8);
            let v0 = u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16);
            let v1 = u32::from(raw[3]) | (u32::from(raw[4]) << 8) | (u32::from(raw[5]) << 16);
            md5_to64(&mut encoded, v0, 4);
            md5_to64(&mut encoded, v1, 4);
            Ok(format!("$1${encoded}"))
        }
        _ => Err(SqlError::Pg {
            code: "22023",
            message: format!("Unknown salt algorithm: \"{kind}\""),
        }),
    }
}

/// `crypt(password, salt)`.
pub(crate) fn crypt(password: &str, salt: &str) -> SqlResult<String> {
    if let Some(rest) = salt.strip_prefix("$2") {
        return bcrypt_crypt(password.as_bytes(), rest);
    }
    if let Some(rest) = salt.strip_prefix("$1$") {
        return Ok(md5_crypt(password.as_bytes(), rest));
    }
    Err(invalid_salt())
}

fn invalid_salt() -> SqlError {
    SqlError::Pg {
        code: "22023",
        message: "invalid salt".into(),
    }
}

fn bcrypt_crypt(password: &[u8], after_prefix: &str) -> SqlResult<String> {
    let bytes = after_prefix.as_bytes();
    // Expect `{a|b|x|y}${d0}{d1}${22-char-salt}...` => at least 27 bytes after "$2"
    if bytes.len() < 27 || bytes[1] != b'$' || bytes[4] != b'$' {
        return Err(invalid_salt());
    }
    let version = match bytes[0] {
        b'a' | b'b' | b'x' | b'y' => bytes[0] as char,
        _ => return Err(invalid_salt()),
    };
    if !bytes[2].is_ascii_digit() || !bytes[3].is_ascii_digit() {
        return Err(invalid_salt());
    }
    let cost = u32::from(bytes[2] - b'0') * 10 + u32::from(bytes[3] - b'0');
    if !(BCRYPT_MIN_COST..=BCRYPT_MAX_COST).contains(&cost) {
        return Err(invalid_salt());
    }
    let salt_b64 = &bytes[5..27];
    let salt = bcrypt_b64_decode_16(salt_b64)?;

    // OpenBSD / pgcrypto bcrypt truncates passwords at 72 bytes; if shorter, appends NUL byte.
    let mut key_buf = [0u8; 72];
    let key_len = if password.len() >= 72 {
        key_buf.copy_from_slice(&password[..72]);
        72
    } else {
        key_buf[..password.len()].copy_from_slice(password);
        key_buf[password.len()] = 0;
        password.len() + 1
    };
    let key = &key_buf[..key_len];

    let mut state = BlowfishState {
        p: INIT_P,
        s: INIT_S,
    };
    state.eks_expand_state(&salt, key);
    let rounds = 1u64 << cost;
    for round in 0..rounds {
        if round & 0x3f == 0 {
            crate::interrupt::check_running()?;
        }
        state.expand_key(key);
        state.expand_key(&salt);
    }

    let mut ctext = [0u32; 6];
    for (i, chunk) in BCRYPT_MAGIC.as_chunks::<4>().0.iter().enumerate() {
        ctext[i] = u32::from_be_bytes(*chunk);
    }
    for _ in 0..64 {
        for pair in (0..6).step_by(2) {
            let (l, r) = state.encipher(ctext[pair], ctext[pair + 1]);
            ctext[pair] = l;
            ctext[pair + 1] = r;
        }
    }

    let mut out = [0u8; 24];
    for (i, w) in ctext.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&w.to_be_bytes());
    }
    Ok(format!(
        "$2{version}${cost:02}${}{}",
        bcrypt_b64_encode(&salt),
        bcrypt_b64_encode(&out[..23])
    ))
}

struct BlowfishState {
    p: [u32; 18],
    s: [[u32; 256]; 4],
}

impl BlowfishState {
    #[inline]
    fn f(&self, x: u32) -> u32 {
        let a = self.s[0][(x >> 24) as usize];
        let b = self.s[1][((x >> 16) & 0xff) as usize];
        let c = self.s[2][((x >> 8) & 0xff) as usize];
        let d = self.s[3][(x & 0xff) as usize];
        ((a.wrapping_add(b)) ^ c).wrapping_add(d)
    }

    #[inline]
    fn encipher(&self, mut l: u32, mut r: u32) -> (u32, u32) {
        for i in (0..16).step_by(2) {
            l ^= self.p[i];
            r ^= self.f(l);
            r ^= self.p[i + 1];
            l ^= self.f(r);
        }
        l ^= self.p[16];
        r ^= self.p[17];
        (r, l)
    }

    fn eks_expand_state(&mut self, salt: &[u8; 16], key: &[u8]) {
        let mut ko = 0;
        for p in &mut self.p {
            *p ^= next_be_u32(key, &mut ko);
        }
        let mut so = 0;
        let (mut l, mut r) = (0u32, 0u32);
        for i in (0..18).step_by(2) {
            l ^= next_be_u32(salt, &mut so);
            r ^= next_be_u32(salt, &mut so);
            (l, r) = self.encipher(l, r);
            self.p[i] = l;
            self.p[i + 1] = r;
        }
        for box_idx in 0..4 {
            for i in (0..256).step_by(2) {
                l ^= next_be_u32(salt, &mut so);
                r ^= next_be_u32(salt, &mut so);
                (l, r) = self.encipher(l, r);
                self.s[box_idx][i] = l;
                self.s[box_idx][i + 1] = r;
            }
        }
    }

    fn expand_key(&mut self, data: &[u8]) {
        let mut off = 0;
        for p in &mut self.p {
            *p ^= next_be_u32(data, &mut off);
        }
        let (mut l, mut r) = (0u32, 0u32);
        for i in (0..18).step_by(2) {
            (l, r) = self.encipher(l, r);
            self.p[i] = l;
            self.p[i + 1] = r;
        }
        for box_idx in 0..4 {
            for i in (0..256).step_by(2) {
                (l, r) = self.encipher(l, r);
                self.s[box_idx][i] = l;
                self.s[box_idx][i + 1] = r;
            }
        }
    }
}

#[inline]
fn next_be_u32(data: &[u8], off: &mut usize) -> u32 {
    let mut word = 0u32;
    let n = data.len();
    for _ in 0..4 {
        word = (word << 8) | u32::from(data[*off]);
        *off += 1;
        if *off == n {
            *off = 0;
        }
    }
    word
}

fn bcrypt_b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() * 4).div_ceil(3));
    let mut i = 0;
    while i < data.len() {
        let mut c1 = data[i];
        i += 1;
        out.push(BCRYPT_B64[(c1 >> 2) as usize] as char);
        c1 = (c1 & 0x03) << 4;
        if i >= data.len() {
            out.push(BCRYPT_B64[c1 as usize] as char);
            break;
        }
        let c2 = data[i];
        i += 1;
        c1 |= (c2 >> 4) & 0x0f;
        out.push(BCRYPT_B64[c1 as usize] as char);
        c1 = (c2 & 0x0f) << 2;
        if i >= data.len() {
            out.push(BCRYPT_B64[c1 as usize] as char);
            break;
        }
        let c3 = data[i];
        i += 1;
        c1 |= (c3 >> 6) & 0x03;
        out.push(BCRYPT_B64[c1 as usize] as char);
        out.push(BCRYPT_B64[(c3 & 0x3f) as usize] as char);
    }
    out
}

fn bcrypt_b64_val(b: u8) -> SqlResult<u8> {
    match b {
        b'.' => Ok(0),
        b'/' => Ok(1),
        b'A'..=b'Z' => Ok(b - b'A' + 2),
        b'a'..=b'z' => Ok(b - b'a' + 28),
        b'0'..=b'9' => Ok(b - b'0' + 54),
        _ => Err(invalid_salt()),
    }
}

fn bcrypt_b64_decode_16(encoded: &[u8]) -> SqlResult<[u8; 16]> {
    if encoded.len() != 22 {
        return Err(invalid_salt());
    }
    let mut out = [0u8; 16];
    let mut pos = 0;
    let mut i = 0;
    while pos < 16 {
        let c1 = bcrypt_b64_val(encoded[i])?;
        let c2 = bcrypt_b64_val(encoded[i + 1])?;
        out[pos] = (c1 << 2) | ((c2 & 0x30) >> 4);
        pos += 1;
        if pos >= 16 {
            break;
        }
        let c3 = bcrypt_b64_val(encoded[i + 2])?;
        out[pos] = ((c2 & 0x0f) << 4) | ((c3 & 0x3c) >> 2);
        pos += 1;
        if pos >= 16 {
            break;
        }
        let c4 = bcrypt_b64_val(encoded[i + 3])?;
        out[pos] = ((c3 & 0x03) << 6) | c4;
        pos += 1;
        i += 4;
    }
    Ok(out)
}

fn md5_to64(out: &mut String, mut v: u32, count: usize) {
    for _ in 0..count {
        out.push(MD5_B64[(v & 0x3f) as usize] as char);
        v >>= 6;
    }
}

fn md5_crypt(pw: &[u8], after_prefix: &str) -> String {
    let salt_str = after_prefix.split('$').next().unwrap_or("");
    let salt_str = &salt_str[..salt_str.floor_char_boundary(salt_str.len().min(8))];
    let salt = salt_str.as_bytes();

    let mut alt = md5::Md5::new();
    alt.update(pw);
    alt.update(salt);
    alt.update(pw);
    let alt_digest = alt.finalize();

    let mut ctx = md5::Md5::new();
    ctx.update(pw);
    ctx.update(b"$1$");
    ctx.update(salt);

    let mut pl = pw.len();
    while pl > 0 {
        let take = pl.min(16);
        ctx.update(&alt_digest[..take]);
        pl -= take;
    }

    let mut i = pw.len();
    while i > 0 {
        if i & 1 != 0 {
            ctx.update([0u8]);
        } else {
            ctx.update(&pw[..1]);
        }
        i >>= 1;
    }

    let mut final_digest: [u8; 16] = ctx.finalize().into();
    for round in 0..1000 {
        let mut c = md5::Md5::new();
        if round & 1 != 0 {
            c.update(pw);
        } else {
            c.update(final_digest);
        }
        if round % 3 != 0 {
            c.update(salt);
        }
        if round % 7 != 0 {
            c.update(pw);
        }
        if round & 1 != 0 {
            c.update(final_digest);
        } else {
            c.update(pw);
        }
        final_digest = c.finalize().into();
    }

    let mut encoded = String::with_capacity(22);
    let pack = |a: u8, b: u8, c: u8| (u32::from(a) << 16) | (u32::from(b) << 8) | u32::from(c);
    md5_to64(
        &mut encoded,
        pack(final_digest[0], final_digest[6], final_digest[12]),
        4,
    );
    md5_to64(
        &mut encoded,
        pack(final_digest[1], final_digest[7], final_digest[13]),
        4,
    );
    md5_to64(
        &mut encoded,
        pack(final_digest[2], final_digest[8], final_digest[14]),
        4,
    );
    md5_to64(
        &mut encoded,
        pack(final_digest[3], final_digest[9], final_digest[15]),
        4,
    );
    md5_to64(
        &mut encoded,
        pack(final_digest[4], final_digest[10], final_digest[5]),
        4,
    );
    md5_to64(&mut encoded, u32::from(final_digest[11]), 2);

    format!("$1${salt_str}${encoded}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bcrypt_matches_openbsd_and_pgcrypto_vectors() {
        let vectors = [
            (
                "",
                "$2a$06$DCq7YPn5Rq63x1Lad4cll.",
                "$2a$06$DCq7YPn5Rq63x1Lad4cll.TV4S6ytwfsfvkgY8jIucDrjc8deX1s.",
            ),
            (
                "a",
                "$2a$06$m0CrhHm10qJ3lXRY.5zDGO",
                "$2a$06$m0CrhHm10qJ3lXRY.5zDGO3rS2KdeeWLuGmsfGlMfOxih58VYVfxe",
            ),
            (
                "abc",
                "$2a$06$If6bvum7DFjUnE9p2uDeDu",
                "$2a$06$If6bvum7DFjUnE9p2uDeDu0YHzrHM6tf.iqN8.yx.jNN1ILEf7h0i",
            ),
            (
                "abcdefghijklmnopqrstuvwxyz",
                "$2a$06$.rCVZVOThsIa97pEDOxvGu",
                "$2a$06$.rCVZVOThsIa97pEDOxvGuRRgzG64bvtJ0938xuqzv18d3ZpQhstC",
            ),
            (
                "~!@#$%^&*()      ~!@#$%^&*()PNBFRD",
                "$2a$06$fPIsBO8qRqkjj273rfaOI.",
                "$2a$06$fPIsBO8qRqkjj273rfaOI.HtSV9jLDpTbZn782DC6/t7qT67P6FfO",
            ),
        ];
        for (pw, salt, expected) in vectors {
            assert_eq!(crypt(pw, salt).unwrap(), expected);
            assert_eq!(crypt(pw, expected).unwrap(), expected);
        }
    }

    #[test]
    fn md5_crypt_matches_openssl_vector() {
        let hash = crypt("password", "$1$12345678").unwrap();
        assert_eq!(hash, "$1$12345678$o2n/JiO/h5VviOInWJ4OQ/");
        assert_eq!(crypt("password", &hash).unwrap(), hash);
    }

    #[test]
    fn gen_salt_and_crypt_roundtrip() {
        let bf = gen_salt("bf", Some(4)).unwrap();
        assert!(bf.starts_with("$2a$04$"));
        assert_eq!(bf.len(), 29);
        let h = crypt("s3cr3t!", &bf).unwrap();
        assert_eq!(h.len(), 60);
        assert_eq!(crypt("s3cr3t!", &h).unwrap(), h);
        assert_ne!(crypt("wrong", &h).unwrap(), h);

        let md5 = gen_salt("md5", None).unwrap();
        assert!(md5.starts_with("$1$"));
        let h2 = crypt("s3cr3t!", &md5).unwrap();
        assert_eq!(crypt("s3cr3t!", &h2).unwrap(), h2);
    }
}
