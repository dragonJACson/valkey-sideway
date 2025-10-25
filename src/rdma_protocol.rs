//! RDMA control-plane protocol types mirrored from `valkey/src/rdma.c`.
//! Structures use network-byte-order wrappers so callers stay explicit about
//! host <-> wire conversions.

use std::fmt;

#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Net16(u16);

impl Net16 {
    pub fn from_host(value: u16) -> Self {
        Self(value.to_be())
    }

    pub fn to_host(self) -> u16 {
        u16::from_be(self.0)
    }
}

impl fmt::Debug for Net16 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Net16").field(&self.to_host()).finish()
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Net32(u32);

impl Net32 {
    pub fn from_host(value: u32) -> Self {
        Self(value.to_be())
    }

    pub fn to_host(self) -> u32 {
        u32::from_be(self.0)
    }
}

impl fmt::Debug for Net32 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Net32").field(&self.to_host()).finish()
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Net64(u64);

impl Net64 {
    pub fn from_host(value: u64) -> Self {
        Self(value.to_be())
    }

    pub fn to_host(self) -> u64 {
        u64::from_be(self.0)
    }
}

impl fmt::Debug for Net64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Net64").field(&self.to_host()).finish()
    }
}

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opcode {
    GetServerFeature = 0,
    SetClientFeature = 1,
    Keepalive = 2,
    RegisterXferMemory = 3,
}

impl Opcode {
    pub fn as_net(self) -> Net16 {
        Net16::from_host(self as u16)
    }

    pub fn from_net(value: Net16) -> Option<Self> {
        match value.to_host() {
            0 => Some(Self::GetServerFeature),
            1 => Some(Self::SetClientFeature),
            2 => Some(Self::Keepalive),
            3 => Some(Self::RegisterXferMemory),
            _ => None,
        }
    }
}

#[repr(C)]
#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub struct FeatureCommand {
    pub opcode: Net16,
    pub select: Net16,
    pub reserved: [u8; 20],
    pub features: Net64,
}

#[allow(dead_code)]
impl FeatureCommand {
    pub fn new(select: u16, features: u64) -> Self {
        Self {
            opcode: Opcode::GetServerFeature.as_net(),
            select: Net16::from_host(select),
            reserved: [0; 20],
            features: Net64::from_host(features),
        }
    }
}

#[repr(C)]
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Default)]
pub struct KeepaliveCommand {
    pub opcode: Net16,
    pub reserved: [u8; 30],
}

#[allow(dead_code)]
impl KeepaliveCommand {
    pub fn new() -> Self {
        Self {
            opcode: Opcode::Keepalive.as_net(),
            ..Default::default()
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct MemoryCommand {
    pub opcode: Net16,
    pub reserved: [u8; 14],
    pub addr: Net64,
    pub length: Net32,
    pub key: Net32,
}

impl MemoryCommand {
    pub fn new_register(addr: u64, length: u32, key: u32) -> Self {
        Self {
            opcode: Opcode::RegisterXferMemory.as_net(),
            reserved: [0; 14],
            addr: Net64::from_host(addr),
            length: Net32::from_host(length),
            key: Net32::from_host(key),
        }
    }

    pub fn opcode(&self) -> Opcode {
        Opcode::from_net(self.opcode).expect("memory command has fixed opcode")
    }

    pub fn addr_host(&self) -> u64 {
        self.addr.to_host()
    }

    pub fn length_host(&self) -> u32 {
        self.length.to_host()
    }

    pub fn key_host(&self) -> u32 {
        self.key.to_host()
    }
}

impl fmt::Display for MemoryCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MemoryCommand {{ opcode: {:?}, addr: 0x{:x}, length: {}, key: {} }}",
            self.opcode(),
            self.addr_host(),
            self.length_host(),
            self.key_host()
        )
    }
}
