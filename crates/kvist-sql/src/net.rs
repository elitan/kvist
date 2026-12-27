//! PostgreSQL `inet` and `cidr` network address types and built-in functions.

#![deny(clippy::unreachable)]

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

use crate::ast::BinaryOp;
use crate::error::{SqlError, SqlResult};
use crate::extensions::undefined_function;
use crate::types::{DataType, Value};

/// PostgreSQL wire address family tag for IPv4 (`PGSQL_AF_INET`).
pub const PGSQL_AF_INET: u8 = 2;
/// PostgreSQL wire address family tag for IPv6 (`PGSQL_AF_INET6`).
pub const PGSQL_AF_INET6: u8 = 3;

/// A PostgreSQL `inet` or `cidr` value (IPv4 or IPv6 address + prefix length).
///
/// Equality, hashing, and total order match PostgreSQL's `network_cmp_internal`:
/// `is_cidr` affects text formatting and `abbrev()`, but `'192.168.1.0/24'::inet`
/// equals `'192.168.1.0/24'::cidr`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct PgInet {
    pub addr: IpAddr,
    pub bits: u8,
    pub is_cidr: bool,
}

impl PgInet {
    /// Parse a PostgreSQL `inet` text literal (host bits allowed; default `/32` or `/128`).
    pub fn parse_inet(s: &str) -> SqlResult<Self> {
        parse_network(s, false)
    }

    /// Parse a PostgreSQL `cidr` text literal (non-zero host bits right of mask rejected with `22P02`).
    pub fn parse_cidr(s: &str) -> SqlResult<Self> {
        parse_network(s, true)
    }

    pub const fn family_byte(self) -> u8 {
        match self.addr {
            IpAddr::V4(_) => PGSQL_AF_INET,
            IpAddr::V6(_) => PGSQL_AF_INET6,
        }
    }

    pub const fn family(self) -> i32 {
        match self.addr {
            IpAddr::V4(_) => 4,
            IpAddr::V6(_) => 6,
        }
    }

    pub const fn max_bits(self) -> u8 {
        match self.addr {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        }
    }

    fn mask_v4(bits: u8) -> u32 {
        if bits == 0 {
            0
        } else {
            u32::MAX << (32 - bits)
        }
    }

    fn mask_v6(bits: u8) -> u128 {
        if bits == 0 {
            0
        } else {
            u128::MAX << (128 - bits)
        }
    }

    pub fn netmask_addr(self) -> IpAddr {
        match self.addr {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::from(Self::mask_v4(self.bits))),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::from(Self::mask_v6(self.bits))),
        }
    }

    pub fn hostmask_addr(self) -> IpAddr {
        match self.addr {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::from(!Self::mask_v4(self.bits))),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::from(!Self::mask_v6(self.bits))),
        }
    }

    pub fn network_addr(self) -> IpAddr {
        match self.addr {
            IpAddr::V4(a) => IpAddr::V4(Ipv4Addr::from(u32::from(a) & Self::mask_v4(self.bits))),
            IpAddr::V6(a) => IpAddr::V6(Ipv6Addr::from(u128::from(a) & Self::mask_v6(self.bits))),
        }
    }

    pub fn has_host_bits(self) -> bool {
        self.network_addr() != self.addr
    }

    /// Cast to `inet` (keeps address and prefix length).
    pub const fn as_inet(self) -> Self {
        Self {
            addr: self.addr,
            bits: self.bits,
            is_cidr: false,
        }
    }

    /// Cast to `cidr` (zeroes host bits to the right of `bits`, matching PostgreSQL `inet_to_cidr`).
    pub fn as_cidr(self) -> Self {
        Self {
            addr: self.network_addr(),
            bits: self.bits,
            is_cidr: true,
        }
    }

    pub fn netmask(self) -> Self {
        Self {
            addr: self.netmask_addr(),
            bits: self.max_bits(),
            is_cidr: false,
        }
    }

    pub fn hostmask(self) -> Self {
        Self {
            addr: self.hostmask_addr(),
            bits: self.max_bits(),
            is_cidr: false,
        }
    }

    pub fn host_text(self) -> String {
        self.addr.to_string()
    }

    pub fn abbrev_text(self) -> String {
        if !self.is_cidr {
            return self.to_pg_text();
        }
        match self.addr {
            IpAddr::V4(ip) => {
                let octets = ip.octets();
                let count = (usize::from(self.bits).div_ceil(8)).max(1);
                let mut out = String::with_capacity(18);
                for (i, octet) in octets[..count].iter().enumerate() {
                    if i > 0 {
                        out.push('.');
                    }
                    out.push_str(&octet.to_string());
                }
                out.push('/');
                out.push_str(&self.bits.to_string());
                out
            }
            IpAddr::V6(ip) => abbrev_v6(ip, self.bits),
        }
    }

    pub fn set_masklen(self, new_bits: i64) -> SqlResult<Self> {
        let max = i64::from(self.max_bits());
        let bits = if new_bits == -1 {
            self.max_bits()
        } else if (0..=max).contains(&new_bits) {
            new_bits as u8
        } else {
            return Err(SqlError::Pg {
                code: "22023",
                message: format!("invalid mask length: {new_bits}"),
            });
        };
        let next = Self {
            addr: self.addr,
            bits,
            is_cidr: self.is_cidr,
        };
        Ok(if self.is_cidr { next.as_cidr() } else { next })
    }

    /// Canonical PostgreSQL text format:
    /// - `inet` omits `/32` (IPv4) and `/128` (IPv6).
    /// - `cidr` always includes `/prefixlen`.
    pub fn to_pg_text(self) -> String {
        if !self.is_cidr && self.bits == self.max_bits() {
            self.addr.to_string()
        } else {
            format!("{}/{}", self.addr, self.bits)
        }
    }

    /// Explicit `::text` cast format (PostgreSQL `network_show`): always includes `/prefixlen`.
    pub fn to_text_cast(self) -> String {
        format!("{}/{}", self.addr, self.bits)
    }

    /// PostgreSQL `inet_send`/`cidr_send` wire binary format:
    /// `[family, bits, is_cidr, nb, addr_bytes...]`.
    pub fn to_pg_binary(self) -> Vec<u8> {
        match self.addr {
            IpAddr::V4(ip) => {
                let mut out = Vec::with_capacity(8);
                out.push(PGSQL_AF_INET);
                out.push(self.bits);
                out.push(u8::from(self.is_cidr));
                out.push(4);
                out.extend_from_slice(&ip.octets());
                out
            }
            IpAddr::V6(ip) => {
                let mut out = Vec::with_capacity(20);
                out.push(PGSQL_AF_INET6);
                out.push(self.bits);
                out.push(u8::from(self.is_cidr));
                out.push(16);
                out.extend_from_slice(&ip.octets());
                out
            }
        }
    }

    /// Decode PostgreSQL `inet_recv`/`cidr_recv` wire binary format.
    pub fn from_pg_binary(bytes: &[u8], expect_cidr: bool) -> SqlResult<Self> {
        let short = || SqlError::Pg {
            code: "08P01",
            message: "insufficient data left in message".into(),
        };
        let bad = |msg: &str| SqlError::Pg {
            code: "22P03",
            message: msg.into(),
        };
        if bytes.len() < 4 {
            return Err(short());
        }
        let (family, bits, _wire_is_cidr, nb) = (bytes[0], bytes[1], bytes[2], bytes[3]);
        let (expected_nb, max_bits) = match family {
            PGSQL_AF_INET => (4usize, 32u8),
            PGSQL_AF_INET6 => (16usize, 128u8),
            _ => return Err(bad("invalid address family in external \"inet\" value")),
        };
        if bits > max_bits {
            return Err(bad("invalid bits in external \"inet\" value"));
        }
        if usize::from(nb) != expected_nb {
            return Err(bad("invalid length in external \"inet\" value"));
        }
        if bytes.len() < 4 + expected_nb {
            return Err(short());
        }
        if bytes.len() > 4 + expected_nb {
            return Err(bad("incorrect binary data format in bind parameter"));
        }
        let addr = match family {
            PGSQL_AF_INET => {
                let octets: [u8; 4] = bytes[4..8].try_into().unwrap();
                IpAddr::V4(Ipv4Addr::from(octets))
            }
            _ => {
                let octets: [u8; 16] = bytes[4..20].try_into().unwrap();
                IpAddr::V6(Ipv6Addr::from(octets))
            }
        };
        let net = Self {
            addr,
            bits,
            is_cidr: expect_cidr,
        };
        if expect_cidr && net.has_host_bits() {
            return Err(bad("invalid cidr value: has bits set to right of mask")
                .with_detail("Value has bits set to right of mask."));
        }
        Ok(net)
    }

    /// Decode bytes written into row storage by [`Self::to_pg_binary`], preserving `is_cidr`.
    pub(crate) fn from_stored(bytes: &[u8]) -> SqlResult<Self> {
        if bytes.len() < 4 {
            return Err(SqlError::internal("corrupt inet value"));
        }
        let (family, bits, is_cidr, nb) = (bytes[0], bytes[1], bytes[2] != 0, bytes[3]);
        match (family, nb, bytes.len()) {
            (PGSQL_AF_INET, 4, 8) if bits <= 32 => {
                let octets: [u8; 4] = bytes[4..8].try_into().unwrap();
                Ok(Self {
                    addr: IpAddr::V4(Ipv4Addr::from(octets)),
                    bits,
                    is_cidr,
                })
            }
            (PGSQL_AF_INET6, 16, 20) if bits <= 128 => {
                let octets: [u8; 16] = bytes[4..20].try_into().unwrap();
                Ok(Self {
                    addr: IpAddr::V6(Ipv6Addr::from(octets)),
                    bits,
                    is_cidr,
                })
            }
            _ => Err(SqlError::internal("corrupt inet value")),
        }
    }

    /// Order-preserving sort key matching PostgreSQL `network_cmp_internal`:
    /// `(family, network_bytes, bits, addr_bytes)` (10 bytes for IPv4, 34 bytes for IPv6).
    /// Excludes `is_cidr` so equal `inet` and `cidr` values produce identical keys.
    pub(crate) fn encode_sort_key(self, out: &mut Vec<u8>) {
        out.push(self.family_byte());
        match self.addr {
            IpAddr::V4(addr) => {
                let net = Ipv4Addr::from(u32::from(addr) & Self::mask_v4(self.bits));
                out.extend_from_slice(&net.octets());
                out.push(self.bits);
                out.extend_from_slice(&addr.octets());
            }
            IpAddr::V6(addr) => {
                let net = Ipv6Addr::from(u128::from(addr) & Self::mask_v6(self.bits));
                out.extend_from_slice(&net.octets());
                out.push(self.bits);
                out.extend_from_slice(&addr.octets());
            }
        }
    }

    /// Hash key bytes (independent of `is_cidr`, matching `PartialEq`).
    pub(crate) fn hash_key_bytes(self) -> Vec<u8> {
        match self.addr {
            IpAddr::V4(ip) => {
                let mut out = Vec::with_capacity(6);
                out.push(PGSQL_AF_INET);
                out.push(self.bits);
                out.extend_from_slice(&ip.octets());
                out
            }
            IpAddr::V6(ip) => {
                let mut out = Vec::with_capacity(18);
                out.push(PGSQL_AF_INET6);
                out.push(self.bits);
                out.extend_from_slice(&ip.octets());
                out
            }
        }
    }
}

impl PartialEq for PgInet {
    fn eq(&self, other: &Self) -> bool {
        self.addr == other.addr && self.bits == other.bits
    }
}

impl Eq for PgInet {}

impl Hash for PgInet {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.addr.hash(state);
        self.bits.hash(state);
    }
}

impl PartialOrd for PgInet {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PgInet {
    fn cmp(&self, other: &Self) -> Ordering {
        self.family_byte()
            .cmp(&other.family_byte())
            .then_with(|| self.network_addr().cmp(&other.network_addr()))
            .then_with(|| self.bits.cmp(&other.bits))
            .then_with(|| self.addr.cmp(&other.addr))
    }
}

fn invalid_syntax(s: &str, is_cidr: bool) -> SqlError {
    let ty = if is_cidr { "cidr" } else { "inet" };
    SqlError::invalid_value(format!("invalid input syntax for type {ty}: \"{s}\""))
}

fn parse_prefixlen(part: &str, max_bits: u8) -> Option<u8> {
    if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if part.len() > 1 && part.starts_with('0') {
        return None;
    }
    let bits: u8 = part.parse().ok()?;
    (bits <= max_bits).then_some(bits)
}

/// `abbrev()` of an IPv6 network, which leaves out the words after the mask, like
/// `inet_cidr_ntop_ipv6` of PostgreSQL.
fn abbrev_v6(ip: Ipv6Addr, bits: u8) -> String {
    if bits == 0 {
        return "::/0".into();
    }
    let all = ip.segments();
    let words = &all[..usize::from(bits).div_ceil(16).max(2)];
    // The longest run of zeros.
    let (mut start, mut len) = (0, 0);
    let (mut run_start, mut run) = (0, 0);
    for (i, word) in words.iter().enumerate() {
        if *word == 0 {
            if run == 0 {
                run_start = i;
            }
            run += 1;
        } else if len < run {
            (start, len) = (run_start, run);
            run = 0;
        }
    }
    if len < run {
        (start, len) = (run_start, run);
    }
    let last = all[7].to_be_bytes();
    let is_v4 = len != words.len()
        && start == 0
        && (len == 6
            || (len == 5 && all[5] == 0xffff)
            || (len == 7 && last[0] != 0 && last[1] != 1));
    let mut out = String::new();
    for (i, word) in words.iter().enumerate() {
        if (start..start + len).contains(&i) {
            if i == start {
                out.push(':');
            }
            if i == words.len() - 1 {
                out.push(':');
            }
        } else if is_v4 && i > 5 {
            let [a, b] = word.to_be_bytes();
            out.push(if i == 6 { ':' } else { '.' });
            out.push_str(&a.to_string());
            if i != 7 || bits > 120 {
                out.push('.');
                out.push_str(&b.to_string());
            }
        } else {
            if !out.is_empty() {
                out.push(':');
            }
            out.push_str(&format!("{word:x}"));
        }
    }
    format!("{out}/{bits}")
}

fn parse_ipv4_octets(addr_part: &str, allow_abbrev: bool) -> Option<(Ipv4Addr, u8)> {
    let mut octets = [0u8; 4];
    let mut count = 0usize;
    for part in addr_part.split('.') {
        if count >= 4 || part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if part.len() > 1 && part.starts_with('0') {
            return None;
        }
        octets[count] = part.parse().ok()?;
        count += 1;
    }
    if count == 0 || (!allow_abbrev && count != 4) {
        return None;
    }
    // PostgreSQL classful default masklen for abbreviated IPv4 CIDR without `/prefixlen`.
    let class_bits: u8 = match octets[0] {
        0..=127 => 8,
        128..=191 => 16,
        192..=255 => 24,
    };
    let default_bits = ((count as u8) * 8).max(class_bits);
    Some((Ipv4Addr::from(octets), default_bits))
}

fn parse_network(s: &str, is_cidr: bool) -> SqlResult<PgInet> {
    let (addr_part, bits_part) = match s.split_once('/') {
        Some((a, b)) => (a, Some(b)),
        None => (s, None),
    };
    let net = if addr_part.contains(':') {
        let addr: Ipv6Addr = addr_part.parse().map_err(|_| invalid_syntax(s, is_cidr))?;
        let bits = match bits_part {
            Some(b) => parse_prefixlen(b, 128).ok_or_else(|| invalid_syntax(s, is_cidr))?,
            None => 128,
        };
        PgInet {
            addr: IpAddr::V6(addr),
            bits,
            is_cidr,
        }
    } else {
        let allow_abbrev = is_cidr || bits_part.is_some();
        let (addr, default_bits) =
            parse_ipv4_octets(addr_part, allow_abbrev).ok_or_else(|| invalid_syntax(s, is_cidr))?;
        let bits = match bits_part {
            Some(b) => parse_prefixlen(b, 32).ok_or_else(|| invalid_syntax(s, is_cidr))?,
            None => default_bits,
        };
        PgInet {
            addr: IpAddr::V4(addr),
            bits,
            is_cidr,
        }
    };
    if is_cidr && net.has_host_bits() {
        return Err(
            SqlError::invalid_value(format!("invalid cidr value: \"{s}\""))
                .with_detail("Value has bits set to right of mask."),
        );
    }
    Ok(net)
}

/// Whether `name` is a built-in network address function.
pub fn is_function(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "family"
            | "masklen"
            | "network"
            | "abbrev"
            | "set_masklen"
            | "hostmask"
            | "netmask"
    )
}

/// Expected parameter type for argument `index` of a network address function.
pub fn parameter_type(name: &str, index: usize) -> Option<DataType> {
    if index == 0 && is_function(name) {
        return Some(DataType::Inet);
    }
    if index == 1 && name == "set_masklen" {
        return Some(DataType::Int4);
    }
    None
}

/// Static return type of a network address function.
pub fn result_type(name: &str, args: &[Option<DataType>]) -> Option<DataType> {
    Some(match name {
        "host" | "abbrev" => DataType::Text,
        "family" | "masklen" => DataType::Int4,
        "network" => DataType::Cidr,
        "hostmask" | "netmask" => DataType::Inet,
        "set_masklen" => match args.first().and_then(Option::as_ref) {
            Some(DataType::Cidr) => DataType::Cidr,
            _ => DataType::Inet,
        },
        _ => return None,
    })
}

fn coerce_inet(v: &Value) -> SqlResult<Option<PgInet>> {
    match v {
        Value::Null => Ok(None),
        Value::Inet(net) => Ok(Some(*net)),
        Value::Text(s) => PgInet::parse_inet(s).map(Some),
        _ => Err(SqlError::invalid_value(format!(
            "cannot convert {} to inet",
            v.data_type().pg_display_name()
        ))),
    }
}

/// `<<`, `<<=`, `>>`, `>>=` and `&&` between networks.
#[inline(never)]
pub(crate) fn compare_networks(op: BinaryOp, l: &Value, r: &Value) -> SqlResult<Value> {
    let (Some(l), Some(r)) = (coerce_inet(l)?, coerce_inet(r)?) else {
        return Ok(Value::Null);
    };
    // Whether the network `outer` has all addresses of `inner`.
    let contains = |outer: PgInet, inner: PgInet| {
        outer.family() == inner.family()
            && outer.bits <= inner.bits
            && inner
                .set_masklen(outer.bits.into())
                .is_ok_and(|inner| inner.network_addr() == outer.network_addr())
    };
    Ok(Value::Bool(match op {
        BinaryOp::ShiftLeft => contains(r, l) && l.bits != r.bits,
        BinaryOp::NetWithinEq => contains(r, l),
        BinaryOp::ShiftRight => contains(l, r) && l.bits != r.bits,
        BinaryOp::NetContainsEq => contains(l, r),
        _ => contains(l, r) || contains(r, l),
    }))
}

/// Evaluate a built-in network address function.
/// Marked `#[inline(never)]` to keep `eval_scalar_function` stack frame small.
#[inline(never)]
pub(crate) fn call(name: &str, args: &[Value]) -> SqlResult<Value> {
    enum InetUnaryOp {
        Host,
        Family,
        Masklen,
        Network,
        Abbrev,
        Hostmask,
        Netmask,
    }

    let unary_op = match name {
        "host" => Some(InetUnaryOp::Host),
        "family" => Some(InetUnaryOp::Family),
        "masklen" => Some(InetUnaryOp::Masklen),
        "network" => Some(InetUnaryOp::Network),
        "abbrev" => Some(InetUnaryOp::Abbrev),
        "hostmask" => Some(InetUnaryOp::Hostmask),
        "netmask" => Some(InetUnaryOp::Netmask),
        _ => None,
    };
    if let (Some(op), [v]) = (unary_op, args) {
        if v.is_null() {
            return Ok(Value::Null);
        }
        let net = match v {
            Value::Inet(net) => *net,
            Value::Text(s) => PgInet::parse_inet(s)?,
            _ => return Err(undefined_function(name, args)),
        };
        return Ok(match op {
            InetUnaryOp::Host => Value::Text(net.host_text()),
            InetUnaryOp::Family => Value::Int64(i64::from(net.family())),
            InetUnaryOp::Masklen => Value::Int64(i64::from(net.bits)),
            InetUnaryOp::Network => Value::Inet(net.as_cidr()),
            InetUnaryOp::Abbrev => Value::Text(net.abbrev_text()),
            InetUnaryOp::Hostmask => Value::Inet(net.hostmask()),
            InetUnaryOp::Netmask => Value::Inet(net.netmask()),
        });
    }

    match (name, args) {
        ("set_masklen", [v, bits]) => {
            if v.is_null() || bits.is_null() {
                return Ok(Value::Null);
            }
            if !matches!(v, Value::Inet(_) | Value::Text(_)) {
                return Err(undefined_function(name, args));
            }
            let Some(net) = coerce_inet(v)? else {
                return Ok(Value::Null);
            };
            let bits = match bits {
                Value::Int64(n) => {
                    i32::try_from(*n).map_err(|_| SqlError::out_of_range("integer"))?
                }
                Value::Text(_) => match bits.cast_to(&DataType::Int4)? {
                    Value::Int64(n) => n as i32,
                    _ => return Err(undefined_function(name, args)),
                },
                _ => return Err(undefined_function(name, args)),
            };
            Ok(Value::Inet(net.set_masklen(i64::from(bits))?))
        }
        _ => Err(undefined_function(name, args)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sort_key_matches_pg_total_order() {
        let samples = [
            "0.0.0.0/0",
            "0.0.0.0/8",
            "10.0.0.0/8",
            "10.0.0.1/8",
            "10.0.0.0/16",
            "10.0.0.1/16",
            "10.1.0.0/16",
            "10.1.0.0/24",
            "192.168.1.0/24",
            "192.168.1.1/24",
            "192.168.1.1/32",
            "255.255.255.255/32",
            "::/0",
            "::/64",
            "::1/64",
            "::1/128",
            "2001:db8::/32",
            "2001:db8::/64",
            "2001:db8::1/64",
            "2001:db8:1::/48",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/128",
        ];
        let parsed: Vec<PgInet> = samples
            .iter()
            .map(|s| PgInet::parse_inet(s).unwrap())
            .collect();
        for a in &parsed {
            for b in &parsed {
                let mut ka = Vec::new();
                let mut kb = Vec::new();
                a.encode_sort_key(&mut ka);
                b.encode_sort_key(&mut kb);
                assert_eq!(
                    a.cmp(b),
                    ka.cmp(&kb),
                    "order mismatch for {} vs {}",
                    a.to_pg_text(),
                    b.to_pg_text()
                );
            }
        }
    }

    #[test]
    fn binary_round_trip() {
        for (s, is_cidr) in [
            ("192.168.1.1", false),
            ("192.168.1.5/24", false),
            ("192.168.1.0/24", true),
            ("::1", false),
            ("2001:db8::1/64", false),
            ("2001:db8::/64", true),
        ] {
            let net = if is_cidr {
                PgInet::parse_cidr(s).unwrap()
            } else {
                PgInet::parse_inet(s).unwrap()
            };
            let bin = net.to_pg_binary();
            let back = PgInet::from_pg_binary(&bin, is_cidr).unwrap();
            assert_eq!(net, back);
            assert_eq!(net.is_cidr, back.is_cidr);
            assert_eq!(net.to_pg_text(), back.to_pg_text());
        }
    }
}
