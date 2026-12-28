use crate::error::{Result, StoreError};
use crate::io::StorageIo;
use crate::page::{MAX_PAGE_ID, PAGE_SIZE, PageId, checksum64};

pub const SUPERBLOCK_MAGIC: [u8; 8] = *b"KVISTDB1";
pub const SUPERBLOCK_VERSION: u32 = 1;
pub const SUPERBLOCK_A_PAGE: PageId = 1;
pub const SUPERBLOCK_B_PAGE: PageId = 2;
pub const FIRST_DATA_PAGE: PageId = 3;

/// Optional PacificA HA trailer stored in bytes `[72..120]` of the 4KB superblock page.
/// Omitted (all zeros) when all HA fields are zero/default so v0.3.x superblocks remain
/// byte-for-byte identical and backward-compatible.
pub const HA_TRAILER_MAGIC: [u8; 4] = *b"KVHA";
pub const HA_TRAILER_VERSION: u16 = 1;
/// Core header flag bit stored in bytes `[12..16]` (covered by the core `[0..64]` checksum)
/// indicating that a valid `[72..120]` HA trailer MUST be present. Prevents a byte-72 torn write
/// over an older pre-HA slot from silently reverting to `Primary { term: 0 }`.
const SUPERBLOCK_FLAG_HAS_HA_TRAILER: u32 = 1 << 0;
const HA_TRAILER_START: usize = 72;
const HA_TRAILER_END: usize = 120;

/// Counters never get this high. Leaves room to count on without an overflow.
const MAX_COUNTER: u64 = 1 << 62;

/// PacificA replication role of a storage node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreRole {
    Primary { term: u64 },
    Standby { term: u64 },
    Fenced { fenced_term: u64 },
}

impl StoreRole {
    pub const fn is_primary(self) -> bool {
        matches!(self, Self::Primary { .. })
    }

    pub const fn is_standby(self) -> bool {
        matches!(self, Self::Standby { .. })
    }

    pub const fn is_fenced(self) -> bool {
        matches!(self, Self::Fenced { .. })
    }

    /// Returns `true` when the store is not accepting writes (`Standby` or `Fenced`).
    pub const fn is_in_recovery(self) -> bool {
        !self.is_primary()
    }

    pub const fn term(self) -> u64 {
        match self {
            Self::Primary { term } | Self::Standby { term } => term,
            Self::Fenced { fenced_term } => fenced_term,
        }
    }
}

/// Persisted role tag stored in the superblock HA trailer.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SuperblockRole {
    #[default]
    Primary = 0,
    Standby = 1,
    Fenced = 2,
}

impl SuperblockRole {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Primary),
            1 => Some(Self::Standby),
            2 => Some(Self::Fenced),
            _ => None,
        }
    }
}

/// Atomic dual-superblock stored at Page 1 and Page 2.
/// Checkpoints alternate between A and B so a crash mid-write never corrupts the last valid commit.
/// Once a checkpoint is durable, it overwrites the other one as well: see [`Self::write_copy_to`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Superblock {
    pub version: u32,
    pub generation: u64,
    pub next_page_id: PageId,
    pub commit_seq: u64,
    pub dag_meta_page: PageId,
    pub dag_meta_len: u64,
    pub wal_checkpoint_lsn: u64,
    pub cluster_id: u128,
    pub term: u64,
    pub fenced_term: u64,
    pub role: SuperblockRole,
}

impl Superblock {
    pub fn initial() -> Self {
        Self {
            version: SUPERBLOCK_VERSION,
            generation: 0,
            next_page_id: FIRST_DATA_PAGE,
            commit_seq: 0,
            dag_meta_page: 0,
            dag_meta_len: 0,
            wal_checkpoint_lsn: 0,
            cluster_id: 0,
            term: 0,
            fenced_term: 0,
            role: SuperblockRole::Primary,
        }
    }

    pub fn store_role(&self) -> StoreRole {
        match self.role {
            SuperblockRole::Primary => StoreRole::Primary { term: self.term },
            SuperblockRole::Standby => StoreRole::Standby { term: self.term },
            SuperblockRole::Fenced => StoreRole::Fenced {
                fenced_term: self.fenced_term,
            },
        }
    }

    pub fn encode(&self) -> [u8; PAGE_SIZE] {
        let mut buf = [0u8; PAGE_SIZE];
        let has_ha_trailer = self.cluster_id != 0
            || self.term != 0
            || self.fenced_term != 0
            || self.role != SuperblockRole::Primary;
        let flags = if has_ha_trailer {
            SUPERBLOCK_FLAG_HAS_HA_TRAILER
        } else {
            0
        };
        buf[0..8].copy_from_slice(&SUPERBLOCK_MAGIC);
        buf[8..12].copy_from_slice(&self.version.to_le_bytes());
        buf[12..16].copy_from_slice(&flags.to_le_bytes());
        buf[16..24].copy_from_slice(&self.generation.to_le_bytes());
        buf[24..32].copy_from_slice(&self.next_page_id.to_le_bytes());
        buf[32..40].copy_from_slice(&self.commit_seq.to_le_bytes());
        buf[40..48].copy_from_slice(&self.dag_meta_page.to_le_bytes());
        buf[48..56].copy_from_slice(&self.dag_meta_len.to_le_bytes());
        buf[56..64].copy_from_slice(&self.wal_checkpoint_lsn.to_le_bytes());
        let csum = checksum64(&buf[0..64]);
        buf[64..72].copy_from_slice(&csum.to_le_bytes());
        if has_ha_trailer {
            buf[72..76].copy_from_slice(&HA_TRAILER_MAGIC);
            buf[76..78].copy_from_slice(&HA_TRAILER_VERSION.to_le_bytes());
            buf[78] = self.role as u8;
            buf[79] = 0;
            buf[80..96].copy_from_slice(&self.cluster_id.to_le_bytes());
            buf[96..104].copy_from_slice(&self.term.to_le_bytes());
            buf[104..112].copy_from_slice(&self.fenced_term.to_le_bytes());
            let ha_csum = checksum64(&buf[0..112]);
            buf[112..120].copy_from_slice(&ha_csum.to_le_bytes());
        }
        buf
    }

    pub fn decode(buf: &[u8; PAGE_SIZE]) -> Result<Self> {
        if buf[0..8] != SUPERBLOCK_MAGIC {
            return Err(StoreError::CorruptSuperblock("invalid magic".into()));
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if version != SUPERBLOCK_VERSION {
            return Err(StoreError::CorruptSuperblock(format!(
                "unsupported version {version}"
            )));
        }
        let stored_csum = u64::from_le_bytes(buf[64..72].try_into().unwrap());
        let computed = checksum64(&buf[0..64]);
        if stored_csum != computed {
            return Err(StoreError::CorruptSuperblock("checksum mismatch".into()));
        }
        let flags = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        if flags & !SUPERBLOCK_FLAG_HAS_HA_TRAILER != 0 {
            return Err(StoreError::CorruptSuperblock(format!(
                "unsupported superblock flags {flags:#x}"
            )));
        }
        let expects_ha_trailer = (flags & SUPERBLOCK_FLAG_HAS_HA_TRAILER) != 0;
        let (cluster_id, term, fenced_term, role) = if !expects_ha_trailer
            && buf[HA_TRAILER_START..HA_TRAILER_END]
                .iter()
                .all(|&b| b == 0)
        {
            (0u128, 0u64, 0u64, SuperblockRole::Primary)
        } else if buf[72..76] == HA_TRAILER_MAGIC {
            let ha_version = u16::from_le_bytes(buf[76..78].try_into().unwrap());
            if ha_version != HA_TRAILER_VERSION {
                return Err(StoreError::CorruptSuperblock(format!(
                    "unsupported HA trailer version {ha_version}"
                )));
            }
            let stored_ha_csum = u64::from_le_bytes(buf[112..120].try_into().unwrap());
            let computed_ha_csum = checksum64(&buf[0..112]);
            if stored_ha_csum != computed_ha_csum {
                return Err(StoreError::CorruptSuperblock(
                    "HA trailer checksum mismatch".into(),
                ));
            }
            if buf[79] != 0 {
                return Err(StoreError::CorruptSuperblock(format!(
                    "unsupported HA trailer flags {}",
                    buf[79]
                )));
            }
            let role = SuperblockRole::from_u8(buf[78]).ok_or_else(|| {
                StoreError::CorruptSuperblock(format!("invalid HA role tag {}", buf[78]))
            })?;
            let cluster_id = u128::from_le_bytes(buf[80..96].try_into().unwrap());
            let term = u64::from_le_bytes(buf[96..104].try_into().unwrap());
            let fenced_term = u64::from_le_bytes(buf[104..112].try_into().unwrap());
            (cluster_id, term, fenced_term, role)
        } else {
            return Err(StoreError::CorruptSuperblock(
                "corrupt superblock HA trailer".into(),
            ));
        };
        let sb = Self {
            version,
            generation: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            next_page_id: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            commit_seq: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            dag_meta_page: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
            dag_meta_len: u64::from_le_bytes(buf[48..56].try_into().unwrap()),
            wal_checkpoint_lsn: u64::from_le_bytes(buf[56..64].try_into().unwrap()),
            cluster_id,
            term,
            fenced_term,
            role,
        };
        let pages = FIRST_DATA_PAGE..sb.next_page_id;
        let counters = [
            sb.generation,
            sb.commit_seq,
            sb.wal_checkpoint_lsn,
            sb.term,
            sb.fenced_term,
        ];
        if !(FIRST_DATA_PAGE..=MAX_PAGE_ID).contains(&sb.next_page_id)
            || counters.iter().any(|&c| c > MAX_COUNTER)
            || (sb.dag_meta_page != 0 && !pages.contains(&sb.dag_meta_page))
        {
            return Err(StoreError::CorruptSuperblock(format!(
                "impossible values: {sb:?}"
            )));
        }
        Ok(sb)
    }

    pub fn slot_page_id(&self) -> PageId {
        if self.generation.is_multiple_of(2) {
            SUPERBLOCK_A_PAGE
        } else {
            SUPERBLOCK_B_PAGE
        }
    }

    pub fn write_to(&self, io: &dyn StorageIo) -> Result<()> {
        let encoded = self.encode();
        io.write_at(self.slot_page_id() * PAGE_SIZE as u64, &encoded)
    }

    /// Replace the older superblock too. Call this once this one is durable, but before the WAL
    /// starts over: from then on, the older one lacks the commits in between, so falling back to
    /// it if this one gets damaged would lose them.
    pub fn write_copy_to(&self, io: &dyn StorageIo) -> Result<()> {
        let other = SUPERBLOCK_A_PAGE + SUPERBLOCK_B_PAGE - self.slot_page_id();
        io.write_at(other * PAGE_SIZE as u64, &self.encode())
    }

    /// Load the highest-generation valid superblock from Page 1 or Page 2.
    /// Returns `Ok(None)` only for a fresh database. Damaged or newer-format superblocks are an
    /// error: treating them as "fresh" would overwrite existing data.
    pub fn load_latest(io: &dyn StorageIo) -> Result<Option<Self>> {
        if io.len()? < (SUPERBLOCK_A_PAGE + 1) * PAGE_SIZE as u64 {
            return Ok(None);
        }
        let mut candidates = Vec::new();
        let mut slot_a_written = false;
        for pid in [SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE] {
            let mut buf = [0u8; PAGE_SIZE];
            let n = io.read_at(pid * PAGE_SIZE as u64, &mut buf)?;
            // The first checkpoint ever writes slot B, so a torn slot B with an all-zero slot A
            // is still a fresh database.
            if pid == SUPERBLOCK_A_PAGE {
                slot_a_written = buf.iter().any(|&b| b != 0);
            }
            if n < PAGE_SIZE {
                continue;
            }
            match Self::decode(&buf) {
                Ok(sb) => candidates.push(sb),
                Err(e) if Self::is_intact(&buf) => return Err(e),
                Err(_) => {}
            }
        }
        if candidates.is_empty() && slot_a_written {
            return Err(StoreError::CorruptSuperblock(
                "no valid superblock found in a non-empty data file".into(),
            ));
        }
        candidates.sort_by_key(|s| s.generation);
        Ok(candidates.pop())
    }

    /// Magic and checksum match, i.e. the page was fully written (possibly by a newer version).
    fn is_intact(buf: &[u8; PAGE_SIZE]) -> bool {
        if buf[0..8] != SUPERBLOCK_MAGIC
            || u64::from_le_bytes(buf[64..72].try_into().unwrap()) != checksum64(&buf[0..64])
        {
            return false;
        }
        let flags = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        let expects_ha_trailer = (flags & SUPERBLOCK_FLAG_HAS_HA_TRAILER) != 0;
        let trailer = &buf[HA_TRAILER_START..HA_TRAILER_END];
        if !expects_ha_trailer && trailer.iter().all(|&b| b == 0) {
            return true;
        }
        buf[72..76] == HA_TRAILER_MAGIC
            && u64::from_le_bytes(buf[112..120].try_into().unwrap()) == checksum64(&buf[0..112])
    }
}
