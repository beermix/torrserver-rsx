//! Pure-Rust BitTorrent BEP 8 Message Stream Encryption (MSE/PE) initiator & responder.
//!
//! Uses the standard 768-bit Oakley Group 1 prime `P` and generator `G = 2` with
//! pure-Rust big-integer modular exponentiation (zero C dependencies, ~96B limbs).

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::{Result, bail};
use rand::Rng;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::link::InfoHash;

pub const CRYPTO_PLAINTEXT: u32 = 0x01;
pub const CRYPTO_RC4: u32 = 0x02;

/// Standard BEP 8 / MSE 768-bit safe prime `P` (96 bytes, big-endian).
pub const MSE_PRIME_P: [u8; 96] = [
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xC9, 0x0F, 0xDA, 0xA2, 0x21, 0x68, 0xC2, 0x34,
    0xC4, 0xC6, 0x62, 0x8B, 0x80, 0xDC, 0x1C, 0xD1, 0x29, 0x02, 0x4E, 0x08, 0x8A, 0x67, 0xCC, 0x74,
    0x02, 0x0B, 0xBE, 0xA6, 0x3B, 0x13, 0x9B, 0x22, 0x51, 0x4A, 0x08, 0x79, 0x8E, 0x34, 0x04, 0xDD,
    0xEF, 0x95, 0x19, 0xB3, 0xCD, 0x3A, 0x43, 0x1B, 0x30, 0x2B, 0x0A, 0x6D, 0xF2, 0x5F, 0x14, 0x37,
    0x4F, 0xE1, 0x35, 0x6D, 0x6D, 0x51, 0xC2, 0x45, 0xE4, 0x85, 0xB5, 0x76, 0x62, 0x5E, 0x7E, 0xC6,
    0xF4, 0x4C, 0x42, 0xE9, 0xA6, 0x3A, 0x36, 0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x05, 0x63,
];

const VC: [u8; 8] = [0u8; 8];
const MAX_PAD_LEN: usize = 512;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

// --- Tiny fixed-width 768-bit unsigned modular arithmetic (little-endian u64x12) ---

#[derive(Clone, Copy, PartialEq, Eq)]
struct U768([u64; 12]);

impl U768 {
    const ZERO: Self = Self([0; 12]);
    const ONE: Self = Self([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    const TWO: Self = Self([2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

    fn from_be_bytes(bytes: &[u8; 96]) -> Self {
        let mut limbs = [0u64; 12];
        for i in 0..12 {
            let off = (11 - i) * 8;
            limbs[i] = u64::from_be_bytes(bytes[off..off + 8].try_into().unwrap());
        }
        Self(limbs)
    }

    fn to_be_bytes(self) -> [u8; 96] {
        let mut out = [0u8; 96];
        for i in 0..12 {
            let off = (11 - i) * 8;
            out[off..off + 8].copy_from_slice(&self.0[i].to_be_bytes());
        }
        out
    }

    fn cmp_val(&self, other: &Self) -> std::cmp::Ordering {
        for i in (0..12).rev() {
            match self.0[i].cmp(&other.0[i]) {
                std::cmp::Ordering::Equal => continue,
                ord => return ord,
            }
        }
        std::cmp::Ordering::Equal
    }

    fn add_with_carry(self, other: Self) -> (Self, bool) {
        let mut out = [0u64; 12];
        let mut carry = 0u128;
        for i in 0..12 {
            let s = (self.0[i] as u128) + (other.0[i] as u128) + carry;
            out[i] = s as u64;
            carry = s >> 64;
        }
        (Self(out), carry != 0)
    }

    fn sub_with_borrow(self, other: Self) -> (Self, bool) {
        let mut out = [0u64; 12];
        let mut borrow = 0u128;
        for i in 0..12 {
            let a = self.0[i] as u128;
            let b = (other.0[i] as u128) + borrow;
            if a >= b {
                out[i] = (a - b) as u64;
                borrow = 0;
            } else {
                out[i] = (a + (1u128 << 64) - b) as u64;
                borrow = 1;
            }
        }
        (Self(out), borrow != 0)
    }

    fn add_mod(self, other: Self, m: Self) -> Self {
        let (sum, carry) = self.add_with_carry(other);
        if carry || sum.cmp_val(&m) != std::cmp::Ordering::Less {
            sum.sub_with_borrow(m).0
        } else {
            sum
        }
    }

    fn mul_mod(self, other: Self, m: Self) -> Self {
        // Compute full 1536-bit product, then reduce bit-by-bit mod m (simple, constant-clear, zero bugs).
        let mut prod = [0u64; 24];
        for i in 0..12 {
            let mut carry = 0u128;
            for j in 0..12 {
                let cur = (prod[i + j] as u128)
                    + (self.0[i] as u128) * (other.0[j] as u128)
                    + carry;
                prod[i + j] = cur as u64;
                carry = cur >> 64;
            }
            prod[i + 12] = carry as u64;
        }

        let mut rem = Self::ZERO;
        for word_idx in (0..24).rev() {
            let w = prod[word_idx];
            for bit_idx in (0..64).rev() {
                rem = rem.add_mod(rem, m);
                if (w >> bit_idx) & 1 == 1 {
                    rem = rem.add_mod(Self::ONE, m);
                }
            }
        }
        rem
    }

    fn mod_pow(mut base: Self, exp_be: &[u8], m: Self) -> Self {
        let mut acc = Self::ONE;
        // Reduce base < m
        if base.cmp_val(&m) != std::cmp::Ordering::Less {
            base = base.sub_with_borrow(m).0;
        }
        for &byte in exp_be {
            for bit in (0..8).rev() {
                acc = acc.mul_mod(acc, m);
                if (byte >> bit) & 1 == 1 {
                    acc = acc.mul_mod(base, m);
                }
            }
        }
        acc
    }
}

fn dh_public_key(priv_key: &[u8; 20]) -> [u8; 96] {
    let p = U768::from_be_bytes(&MSE_PRIME_P);
    U768::mod_pow(U768::TWO, priv_key, p).to_be_bytes()
}

fn dh_shared_secret(peer_pub: &[u8; 96], priv_key: &[u8; 20]) -> [u8; 96] {
    let p = U768::from_be_bytes(&MSE_PRIME_P);
    let yb = U768::from_be_bytes(peer_pub);
    U768::mod_pow(yb, priv_key, p).to_be_bytes()
}

// --- Pure-Rust RC4 stream cipher (BEP 8 requires discarding first 1024 bytes) ---

pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    pub fn new(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (idx, v) in s.iter_mut().enumerate() {
            *v = idx as u8;
        }
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut rc4 = Self { s, i: 0, j: 0 };
        let mut drop_buf = [0u8; 1024];
        rc4.apply(&mut drop_buf);
        rc4
    }

    pub fn apply(&mut self, data: &mut [u8]) {
        for b in data.iter_mut() {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            let k = self.s[self.s[self.i as usize].wrapping_add(self.s[self.j as usize]) as usize];
            *b ^= k;
        }
    }

    pub fn advance(&mut self, len: usize) {
        for _ in 0..len {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
        }
    }
}

fn sha1_concat(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    let out = h.finalize();
    let mut arr = [0u8; 20];
    arr.copy_from_slice(&out);
    arr
}

fn xor20(a: [u8; 20], b: [u8; 20]) -> [u8; 20] {
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = a[i] ^ b[i];
    }
    out
}

/// Async stream wrapper transparently applying RC4 encryption (when selected) or plaintext.
pub struct MseStream<S> {
    inner: S,
    enc: Option<Rc4>,
    dec: Option<Rc4>,
    /// Any plaintext/decrypted initial bytes already read during VC/IA synchronization.
    prebuf: Vec<u8>,
    prepos: usize,
    write_buf: Vec<u8>,
}

impl<S> MseStream<S> {
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for MseStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.prepos < this.prebuf.len() {
            let n = (this.prebuf.len() - this.prepos).min(buf.remaining());
            buf.put_slice(&this.prebuf[this.prepos..this.prepos + n]);
            this.prepos += n;
            if this.prepos == this.prebuf.len() {
                this.prebuf.clear();
                this.prepos = 0;
            }
            return Poll::Ready(Ok(()));
        }

        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if let Some(ref mut dec) = this.dec {
                    let filled = buf.filled_mut();
                    dec.apply(&mut filled[before..]);
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MseStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(ref mut enc) = this.enc {
            // Copy & encrypt into a scratch buffer without mutating `enc` state if Pending.
            // Because RC4 is stateful, only encrypt the exact prefix actually written if partial.
            let n = buf.len();
            this.write_buf.clear();
            this.write_buf.extend_from_slice(buf);
            let mut probe = Rc4 {
                s: enc.s,
                i: enc.i,
                j: enc.j,
            };
            probe.apply(&mut this.write_buf);
            match Pin::new(&mut this.inner).poll_write(cx, &this.write_buf[..n]) {
                Poll::Ready(Ok(written)) => {
                    if written == n {
                        *enc = probe;
                    } else {
                        enc.advance(written);
                    }
                    Poll::Ready(Ok(written))
                }
                other => other,
            }
        } else {
            Pin::new(&mut this.inner).poll_write(cx, buf)
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Initiates a BEP 8 MSE/PE handshake over `stream`.
///
/// `crypto_provide`:
/// - `CRYPTO_RC4` (`0x02`) when `ForceEncrypt` is enabled.
/// - `CRYPTO_PLAINTEXT | CRYPTO_RC4` (`0x03`) for opportunistic encrypted fallback.
pub async fn handshake_initiator<S>(
    mut stream: S,
    info_hash: InfoHash,
    crypto_provide: u32,
) -> Result<MseStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (priv_a, pad_a, pad_c_len) = {
        let mut rng = rand::rng();
        let mut priv_a = [0u8; 20];
        rng.fill_bytes(&mut priv_a);
        let pad_a_len = (rng.next_u32() as usize) % (MAX_PAD_LEN + 1);
        let mut pad_a = vec![0u8; pad_a_len];
        rng.fill_bytes(&mut pad_a);
        let pad_c_len = (rng.next_u32() as usize) % 64;
        (priv_a, pad_a, pad_c_len)
    };
    let pub_a = dh_public_key(&priv_a);

    // 1. Send Ya || PadA
    stream.write_all(&pub_a).await?;
    if !pad_a.is_empty() {
        stream.write_all(&pad_a).await?;
    }
    stream.flush().await?;

    // 2. Read Yb (96 bytes)
    let mut pub_b = [0u8; 96];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut pub_b))
        .await
        .map_err(|_| anyhow::anyhow!("MSE Yb read timeout"))??;

    // 3. Compute shared secret S and keys
    let secret = dh_shared_secret(&pub_b, &priv_a);
    let skey = &info_hash.0;
    let req1 = sha1_concat(&[b"req1", &secret]);
    let req2 = sha1_concat(&[b"req2", skey]);
    let req3 = sha1_concat(&[b"req3", &secret]);
    let req2_xor_3 = xor20(req2, req3);

    let key_a = sha1_concat(&[b"keyA", &secret, skey]);
    let key_b = sha1_concat(&[b"keyB", &secret, skey]);
    let mut enc = Rc4::new(&key_a);
    let mut dec = Rc4::new(&key_b);

    // 4. Send HASH('req1', S) || HASH('req2', SKEY)^HASH('req3', S) || ENCRYPT(VC || crypto_provide || len(PadC) || PadC || len(IA))
    let mut stage3 = Vec::with_capacity(40 + 8 + 4 + 2 + pad_c_len + 2);
    stage3.extend_from_slice(&req1);
    stage3.extend_from_slice(&req2_xor_3);

    let mut enc_part = Vec::with_capacity(8 + 4 + 2 + pad_c_len + 2);
    enc_part.extend_from_slice(&VC);
    enc_part.extend_from_slice(&crypto_provide.to_be_bytes());
    enc_part.extend_from_slice(&(pad_c_len as u16).to_be_bytes());
    enc_part.resize(enc_part.len() + pad_c_len, 0);
    enc_part.extend_from_slice(&0u16.to_be_bytes()); // len(IA) = 0
    enc.apply(&mut enc_part);
    stage3.extend_from_slice(&enc_part);
    stream.write_all(&stage3).await?;
    stream.flush().await?;

    // 5. Synchronize on ENCRYPT_B(VC) within 512+8 bytes (PadB + VC)
    let mut expected_vc = VC;
    let mut dec_vc_probe = Rc4::new(&key_b);
    dec_vc_probe.apply(&mut expected_vc);

    let mut search = Vec::with_capacity(MAX_PAD_LEN + 64);
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
    let vc_pos = loop {
        if let Some(pos) = search.windows(8).position(|w| w == expected_vc) {
            break pos;
        }
        if search.len() > MAX_PAD_LEN + 8 {
            bail!("MSE VC sync failed (exceeded max PadB)");
        }
        let mut tmp = [0u8; 64];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE VC read timeout"))??;
        if n == 0 {
            bail!("MSE early eof waiting for VC");
        }
        search.extend_from_slice(&tmp[..n]);
    };

    // Consume everything after VC in `search`
    let mut tail = search.split_off(vc_pos + 8);
    // Advance real `dec` past the 8-byte VC
    let mut vc_bytes = [0u8; 8];
    dec.apply(&mut vc_bytes);

    // Ensure we have at least 6 bytes: crypto_select (4) + len(PadD) (2)
    while tail.len() < 6 {
        let mut tmp = [0u8; 64];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE crypto_select read timeout"))??;
        if n == 0 {
            bail!("MSE early eof reading crypto_select");
        }
        tail.extend_from_slice(&tmp[..n]);
    }
    dec.apply(&mut tail[..6]);
    let crypto_select = u32::from_be_bytes(tail[0..4].try_into().unwrap());
    let pad_d_len = u16::from_be_bytes(tail[4..6].try_into().unwrap()) as usize;
    if pad_d_len > MAX_PAD_LEN {
        bail!("MSE PadD too large: {pad_d_len}");
    }
    tail.drain(..6);

    while tail.len() < pad_d_len {
        let mut tmp = [0u8; 128];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE PadD read timeout"))??;
        if n == 0 {
            bail!("MSE early eof reading PadD");
        }
        tail.extend_from_slice(&tmp[..n]);
    }
    dec.apply(&mut tail[..pad_d_len]);
    tail.drain(..pad_d_len);

    // Decrypt any remaining buffered bytes if RC4 was selected; otherwise keep plaintext.
    let (final_enc, final_dec) = match crypto_select {
        CRYPTO_PLAINTEXT => (None, None),
        CRYPTO_RC4 => {
            dec.apply(&mut tail);
            (Some(enc), Some(dec))
        }
        other => bail!("MSE unsupported crypto_select: {other:#x}"),
    };

    Ok(MseStream {
        inner: stream,
        enc: final_enc,
        dec: final_dec,
        prebuf: tail,
        prepos: 0,
        write_buf: Vec::new(),
    })
}

/// Responds to an incoming BEP 8 MSE/PE handshake when `initial_bytes` did not start with
/// the plaintext BitTorrent protocol header.
///
/// Matches `req2_xor_3` against `active_hashes`, preserves any `IA` (initial payload) bytes
/// in `MseStream.prebuf` (e.g. a 68-byte BT handshake sent immediately inside IA), and returns
/// `(matched_info_hash, mse_stream)`.
pub async fn handshake_responder<S>(
    mut stream: S,
    initial_bytes: &[u8],
    active_hashes: &[InfoHash],
    force_encrypt: bool,
) -> Result<(InfoHash, MseStream<S>)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if initial_bytes.len() > 96 {
        bail!("MSE initial_bytes exceeds 96 bytes");
    }
    if active_hashes.is_empty() {
        bail!("MSE responder has no active info hashes");
    }
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;

    // 1. Read remaining bytes of initiator's DH public key Ya (96 bytes total)
    let mut pub_a = [0u8; 96];
    let have = initial_bytes.len();
    pub_a[..have].copy_from_slice(initial_bytes);
    if have < 96 {
        tokio::time::timeout_at(deadline, stream.read_exact(&mut pub_a[have..]))
            .await
            .map_err(|_| anyhow::anyhow!("MSE Ya read timeout"))??;
    }

    // 2. Generate responder DH keypair + random PadB (0..=64 bytes) and send Yb || PadB
    let (priv_b, pad_b) = {
        let mut rng = rand::rng();
        let mut priv_b = [0u8; 20];
        rng.fill_bytes(&mut priv_b);
        let pad_b_len = (rng.next_u32() as usize) % 65;
        let mut pad_b = vec![0u8; pad_b_len];
        rng.fill_bytes(&mut pad_b);
        (priv_b, pad_b)
    };
    let pub_b = dh_public_key(&priv_b);
    stream.write_all(&pub_b).await?;
    if !pad_b.is_empty() {
        stream.write_all(&pad_b).await?;
    }
    stream.flush().await?;

    // 3. Compute shared secret S, req1, req3, and sync on HASH('req1', S) within MAX_PAD_LEN + 20 bytes
    let secret = dh_shared_secret(&pub_a, &priv_b);
    let req1 = sha1_concat(&[b"req1", &secret]);
    let req3 = sha1_concat(&[b"req3", &secret]);

    let mut search = Vec::with_capacity(MAX_PAD_LEN + 64);
    let req1_pos = loop {
        if let Some(pos) = search.windows(20).position(|w| w == req1) {
            break pos;
        }
        if search.len() > MAX_PAD_LEN + 20 {
            bail!("MSE req1 sync failed (exceeded max PadA)");
        }
        let mut tmp = [0u8; 128];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE req1 read timeout"))??;
        if n == 0 {
            bail!("MSE early eof waiting for req1");
        }
        search.extend_from_slice(&tmp[..n]);
    };

    let mut tail = search.split_off(req1_pos + 20);
    // Read req2_xor_3 (20) + encrypted VC (8) + crypto_provide (4) + len(PadC) (2)
    while tail.len() < 20 + 8 + 4 + 2 {
        let mut tmp = [0u8; 128];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE req2/VC read timeout"))??;
        if n == 0 {
            bail!("MSE early eof reading req2/VC");
        }
        tail.extend_from_slice(&tmp[..n]);
    }

    let mut req2_xor_3 = [0u8; 20];
    req2_xor_3.copy_from_slice(&tail[..20]);
    tail.drain(..20);

    let matched_ih = active_hashes
        .iter()
        .copied()
        .find(|ih| xor20(sha1_concat(&[b"req2", &ih.0]), req3) == req2_xor_3)
        .ok_or_else(|| anyhow::anyhow!("MSE req2 did not match any active info hash"))?;

    let skey = &matched_ih.0;
    let key_a = sha1_concat(&[b"keyA", &secret, skey]);
    let key_b = sha1_concat(&[b"keyB", &secret, skey]);
    let mut dec = Rc4::new(&key_a);
    let mut enc = Rc4::new(&key_b);

    dec.apply(&mut tail[..14]);
    if tail[..8] != VC {
        bail!("MSE responder VC verification failed");
    }
    let crypto_provide = u32::from_be_bytes(tail[8..12].try_into().unwrap());
    let pad_c_len = u16::from_be_bytes(tail[12..14].try_into().unwrap()) as usize;
    if pad_c_len > MAX_PAD_LEN {
        bail!("MSE PadC too large: {pad_c_len}");
    }
    tail.drain(..14);

    while tail.len() < pad_c_len + 2 {
        let mut tmp = [0u8; 128];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE PadC read timeout"))??;
        if n == 0 {
            bail!("MSE early eof reading PadC");
        }
        tail.extend_from_slice(&tmp[..n]);
    }
    dec.apply(&mut tail[..pad_c_len + 2]);
    let ia_len = u16::from_be_bytes(tail[pad_c_len..pad_c_len + 2].try_into().unwrap()) as usize;
    if ia_len > 16_384 {
        bail!("MSE IA payload too large: {ia_len}");
    }
    tail.drain(..pad_c_len + 2);

    while tail.len() < ia_len {
        let mut tmp = [0u8; 256];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut tmp))
            .await
            .map_err(|_| anyhow::anyhow!("MSE IA read timeout"))??;
        if n == 0 {
            bail!("MSE early eof reading IA");
        }
        tail.extend_from_slice(&tmp[..n]);
    }
    let mut ia_bytes = tail.drain(..ia_len).collect::<Vec<u8>>();
    if !ia_bytes.is_empty() {
        dec.apply(&mut ia_bytes);
    }

    let crypto_select = if force_encrypt {
        if (crypto_provide & CRYPTO_RC4) == 0 {
            bail!("MSE peer does not offer RC4 while force_encrypt=true");
        }
        CRYPTO_RC4
    } else if (crypto_provide & CRYPTO_RC4) != 0 {
        CRYPTO_RC4
    } else if (crypto_provide & CRYPTO_PLAINTEXT) != 0 {
        CRYPTO_PLAINTEXT
    } else {
        bail!("MSE unsupported crypto_provide: {crypto_provide:#x}");
    };

    let mut resp = Vec::with_capacity(14);
    resp.extend_from_slice(&VC);
    resp.extend_from_slice(&crypto_select.to_be_bytes());
    resp.extend_from_slice(&0u16.to_be_bytes()); // len(PadD) = 0
    enc.apply(&mut resp);
    stream.write_all(&resp).await?;
    stream.flush().await?;

    let (final_enc, final_dec) = match crypto_select {
        CRYPTO_PLAINTEXT => (None, None),
        CRYPTO_RC4 => {
            if !tail.is_empty() {
                dec.apply(&mut tail);
            }
            (Some(enc), Some(dec))
        }
        _ => unreachable!(),
    };
    ia_bytes.extend_from_slice(&tail);

    Ok((
        matched_ih,
        MseStream {
            inner: stream,
            enc: final_enc,
            dec: final_dec,
            prebuf: ia_bytes,
            prepos: 0,
            write_buf: Vec::new(),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn mock_mse_responder<S: AsyncRead + AsyncWrite + Unpin>(
        mut stream: S,
        info_hash: InfoHash,
        select: u32,
    ) -> Result<MseStream<S>> {
        let mut pub_a = [0u8; 96];
        stream.read_exact(&mut pub_a).await?;

        let mut priv_b = [0u8; 20];
        rand::rng().fill_bytes(&mut priv_b);
        let pub_b = dh_public_key(&priv_b);
        stream.write_all(&pub_b).await?;
        stream.flush().await?;

        let secret = dh_shared_secret(&pub_a, &priv_b);
        let skey = &info_hash.0;
        let req1 = sha1_concat(&[b"req1", &secret]);
        let req2_xor_3 = xor20(
            sha1_concat(&[b"req2", skey]),
            sha1_concat(&[b"req3", &secret]),
        );

        let mut buf = Vec::new();
        let pos = loop {
            if let Some(p) = buf.windows(20).position(|w| w == req1) {
                break p;
            }
            let mut tmp = [0u8; 64];
            let n = stream.read(&mut tmp).await?;
            if n == 0 {
                bail!("eof");
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let mut tail = buf.split_off(pos + 20);
        while tail.len() < 20 + 8 + 4 + 2 {
            let mut tmp = [0u8; 64];
            let n = stream.read(&mut tmp).await?;
            tail.extend_from_slice(&tmp[..n]);
        }
        assert_eq!(&tail[..20], &req2_xor_3);
        tail.drain(..20);

        let key_a = sha1_concat(&[b"keyA", &secret, skey]);
        let key_b = sha1_concat(&[b"keyB", &secret, skey]);
        let mut dec = Rc4::new(&key_a);
        let mut enc = Rc4::new(&key_b);

        dec.apply(&mut tail[..14]);
        assert_eq!(&tail[..8], &VC);
        let pad_c_len = u16::from_be_bytes(tail[12..14].try_into().unwrap()) as usize;
        tail.drain(..14);
        while tail.len() < pad_c_len + 2 {
            let mut tmp = [0u8; 64];
            let n = stream.read(&mut tmp).await?;
            tail.extend_from_slice(&tmp[..n]);
        }
        dec.apply(&mut tail[..pad_c_len + 2]);
        let ia_len = u16::from_be_bytes(tail[pad_c_len..pad_c_len + 2].try_into().unwrap()) as usize;
        tail.drain(..pad_c_len + 2 + ia_len);

        let mut resp = Vec::new();
        resp.extend_from_slice(&VC);
        resp.extend_from_slice(&select.to_be_bytes());
        resp.extend_from_slice(&0u16.to_be_bytes());
        enc.apply(&mut resp);
        stream.write_all(&resp).await?;
        stream.flush().await?;

        let (fe, fd) = match select {
            CRYPTO_PLAINTEXT => (None, None),
            CRYPTO_RC4 => {
                dec.apply(&mut tail);
                (Some(enc), Some(dec))
            }
            _ => bail!("bad select"),
        };
        Ok(MseStream {
            inner: stream,
            enc: fe,
            dec: fd,
            prebuf: tail,
            prepos: 0,
            write_buf: Vec::new(),
        })
    }

    #[test]
    fn dh_shared_secret_matches() {
        let a = [0x11u8; 20];
        let b = [0x73u8; 20];
        let ya = dh_public_key(&a);
        let yb = dh_public_key(&b);
        assert_eq!(dh_shared_secret(&yb, &a), dh_shared_secret(&ya, &b));
    }

    #[tokio::test]
    async fn mse_roundtrip_plaintext_and_rc4() {
        let ih = InfoHash([0xAB; 20]);
        for mode in [CRYPTO_PLAINTEXT, CRYPTO_RC4] {
            let (client_io, server_io) = tokio::io::duplex(4096);
            let server_task = tokio::spawn(mock_mse_responder(server_io, ih, mode));
            let mut client = handshake_initiator(client_io, ih, CRYPTO_PLAINTEXT | CRYPTO_RC4)
                .await
                .unwrap();
            let mut server = server_task.await.unwrap().unwrap();

            let msg = b"hello bit torrent encrypted world!";
            client.write_all(msg).await.unwrap();
            client.flush().await.unwrap();
            let mut got = vec![0u8; msg.len()];
            server.read_exact(&mut got).await.unwrap();
            assert_eq!(&got, msg);

            let reply = b"reply payload 1234567890";
            server.write_all(reply).await.unwrap();
            server.flush().await.unwrap();
            let mut got_r = vec![0u8; reply.len()];
            client.read_exact(&mut got_r).await.unwrap();
            assert_eq!(&got_r, reply);
        }
    }

    #[tokio::test]
    async fn mse_initiator_responder_with_ia_payload() {
        let ih_other = InfoHash([0x11; 20]);
        let ih_target = InfoHash([0xCD; 20]);
        let active = vec![ih_other, ih_target];
        let mut ia_payload = [0u8; 68];
        ia_payload[..20].copy_from_slice(b"\x13BitTorrent protocol");
        for (i, b) in ia_payload[20..].iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(3).wrapping_add(7);
        }

        for (provide, expected_select) in [
            (CRYPTO_RC4, CRYPTO_RC4),
            (CRYPTO_PLAINTEXT, CRYPTO_PLAINTEXT),
        ] {
            let (mut client_io, mut server_io) = tokio::io::duplex(4096);
            let active_cl = active.clone();
            let server_task = tokio::spawn(async move {
                let mut first20 = [0u8; 20];
                server_io.read_exact(&mut first20).await.unwrap();
                handshake_responder(server_io, &first20, &active_cl, false).await
            });

            // Manually drive initiator so we send a non-empty 68B IA payload.
            let mut priv_a = [0u8; 20];
            rand::rng().fill_bytes(&mut priv_a);
            let pub_a = dh_public_key(&priv_a);
            let pad_a = [0xAAu8; 17];
            client_io.write_all(&pub_a).await.unwrap();
            client_io.write_all(&pad_a).await.unwrap();
            client_io.flush().await.unwrap();

            let mut pub_b = [0u8; 96];
            client_io.read_exact(&mut pub_b).await.unwrap();

            let secret = dh_shared_secret(&pub_b, &priv_a);
            let skey = &ih_target.0;
            let req1 = sha1_concat(&[b"req1", &secret]);
            let req2_xor_3 = xor20(
                sha1_concat(&[b"req2", skey]),
                sha1_concat(&[b"req3", &secret]),
            );
            let key_a = sha1_concat(&[b"keyA", &secret, skey]);
            let key_b = sha1_concat(&[b"keyB", &secret, skey]);
            let mut enc = Rc4::new(&key_a);
            let mut dec = Rc4::new(&key_b);

            let mut stage3 = Vec::new();
            stage3.extend_from_slice(&req1);
            stage3.extend_from_slice(&req2_xor_3);
            let mut enc_part = Vec::new();
            enc_part.extend_from_slice(&VC);
            enc_part.extend_from_slice(&provide.to_be_bytes());
            enc_part.extend_from_slice(&5u16.to_be_bytes()); // PadC len
            enc_part.extend_from_slice(&[0u8; 5]);
            enc_part.extend_from_slice(&(ia_payload.len() as u16).to_be_bytes());
            enc_part.extend_from_slice(&ia_payload);
            enc.apply(&mut enc_part);
            stage3.extend_from_slice(&enc_part);
            client_io.write_all(&stage3).await.unwrap();
            client_io.flush().await.unwrap();

            let mut expected_vc = VC;
            let mut probe = Rc4::new(&key_b);
            probe.apply(&mut expected_vc);
            let mut search = Vec::new();
            let pos = loop {
                if let Some(p) = search.windows(8).position(|w| w == expected_vc) {
                    break p;
                }
                let mut tmp = [0u8; 64];
                let n = client_io.read(&mut tmp).await.unwrap();
                assert!(n > 0);
                search.extend_from_slice(&tmp[..n]);
            };
            let mut tail = search.split_off(pos + 8);
            let mut adv = [0u8; 8];
            dec.apply(&mut adv);
            while tail.len() < 6 {
                let mut tmp = [0u8; 32];
                let n = client_io.read(&mut tmp).await.unwrap();
                tail.extend_from_slice(&tmp[..n]);
            }
            dec.apply(&mut tail[..6]);
            assert_eq!(u32::from_be_bytes(tail[0..4].try_into().unwrap()), expected_select);

            let (matched_ih, mut server_mse) = server_task.await.unwrap().unwrap();
            assert_eq!(matched_ih, ih_target);

            let mut got_ia = [0u8; 68];
            server_mse.read_exact(&mut got_ia).await.unwrap();
            assert_eq!(got_ia, ia_payload);

            // Verify post-IA framing works in both crypto modes.
            let mut client_mse = MseStream {
                inner: client_io,
                enc: if expected_select == CRYPTO_RC4 { Some(enc) } else { None },
                dec: if expected_select == CRYPTO_RC4 { Some(dec) } else { None },
                prebuf: Vec::new(),
                prepos: 0,
                write_buf: Vec::new(),
            };
            client_mse.write_all(b"post-ia-msg").await.unwrap();
            client_mse.flush().await.unwrap();
            let mut got_post = [0u8; 11];
            server_mse.read_exact(&mut got_post).await.unwrap();
            assert_eq!(&got_post, b"post-ia-msg");
        }
    }

    #[test]
    fn rc4_advance_matches_apply_state() {
        let mut a = Rc4::new(b"test-key-123");
        let mut b = Rc4::new(b"test-key-123");
        let mut buf = vec![0x42u8; 137];
        a.apply(&mut buf);
        b.advance(137);
        let mut tail_a = *b"hello-world-payload";
        let mut tail_b = *b"hello-world-payload";
        a.apply(&mut tail_a);
        b.apply(&mut tail_b);
        assert_eq!(tail_a, tail_b);
    }
}
