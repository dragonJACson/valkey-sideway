//! RDMA control-plane protocol types mirrored from `valkey/src/rdma.c`.
//! Structures use network-byte-order wrappers so callers stay explicit about
//! host <-> wire conversions.

use std::fmt;
use zerocopy::error::CastError;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};
use zerocopy::{NetworkEndian, U16, U32, U64};

#[repr(u16)]
#[derive(Immutable, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyRdmaOpcode {
    GetServerFeature = 0,
    SetClientFeature = 1,
    Keepalive = 2,
    RegisterXferMemory = 3,
}

impl ValkeyRdmaOpcode {
    pub fn view(bytes: &[u8]) -> Result<&Self, CastError<&[u8], U16<zerocopy::BigEndian>>>
    where
        Self: Immutable,
    {
        match U16::<NetworkEndian>::ref_from_bytes(bytes) {
            Ok(op) => match op.get() {
                0 => Ok(&Self::GetServerFeature),
                1 => Ok(&Self::SetClientFeature),
                2 => Ok(&Self::Keepalive),
                3 => Ok(&Self::RegisterXferMemory),
                _ => panic!("Unsupported opcode"),
            },
            Err(err) => Err(err),
        }
    }
}

#[repr(C)]
#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub struct FeatureCommand {
    pub opcode: U16<NetworkEndian>,
    pub select: U16<NetworkEndian>,
    pub reserved: [u8; 20],
    pub features: U64<NetworkEndian>,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Clone, Copy, Debug)]
#[allow(dead_code)]
pub struct KeepaliveCommand {
    pub opcode: U16<NetworkEndian>,
    pub reserved: [u8; 30],
}

impl fmt::Display for KeepaliveCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeepaliveCommand {{ opcode: {:?} }}", self.opcode.get(),)
    }
}

#[allow(dead_code)]
impl KeepaliveCommand {
    /// Reinterpret the provided immutable byte slice as a `KeepaliveCommand`.
    pub fn view(bytes: &[u8]) -> Result<&Self, CastError<&[u8], Self>>
    where
        Self: Immutable,
    {
        Self::ref_from_bytes(bytes)
    }

    /// Reinterpret the provided mutable byte slice as a `KeepaliveCommand`.
    pub fn view_mut(bytes: &mut [u8]) -> Result<&mut Self, CastError<&mut [u8], Self>>
    where
        Self: IntoBytes,
    {
        Self::mut_from_bytes(bytes)
    }
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Clone, Copy, Debug)]
pub struct MemoryCommand {
    pub opcode: U16<NetworkEndian>,
    pub reserved: [u8; 14],
    pub addr: U64<NetworkEndian>,
    pub length: U32<NetworkEndian>,
    pub key: U32<NetworkEndian>,
}

impl fmt::Display for MemoryCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MemoryCommand {{ opcode: {:?}, addr: 0x{:x}, length: {}, key: {} }}",
            self.opcode.get(),
            self.addr.get(),
            self.length.get(),
            self.key.get(),
        )
    }
}

impl MemoryCommand {
    /// Reinterpret the provided immutable byte slice as a `MemoryCommand`.
    pub fn view(bytes: &[u8]) -> Result<&Self, CastError<&[u8], Self>>
    where
        Self: Immutable,
    {
        Self::ref_from_bytes(bytes)
    }

    /// Reinterpret the provided mutable byte slice as a `MemoryCommand`.
    pub fn view_mut(bytes: &mut [u8]) -> Result<&mut Self, CastError<&mut [u8], Self>>
    where
        Self: IntoBytes,
    {
        Self::mut_from_bytes(bytes)
    }
}
