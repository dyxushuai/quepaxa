//! Canonical Wire v4 encoding of network packets (spec §7).
//!
//! Little-endian, fixed-width integers, zero-copy payloads and 2-segment [`Frame`]
//! emission for large `Data`/`RecordRequest` frames. Every length is checked against the
//! remaining input and the configured limit before anything is allocated.

mod io;

#[cfg(test)]
pub(crate) use io::has_coalesce_pair;
use io::{DATA_ID_LEN, decode_body, write_sub_message};
pub(crate) use io::{Reader, coalesce_outbound, put_data_id, put_head, put_opt_proposal};

use alloc::vec::Vec;
use bytes::{BufMut, Bytes};

use crate::api::OutboundClass;
use crate::batch::DataId;
use crate::frame::Frame;
use crate::proposal::{Proposal, ValueKey};
use crate::types::{NodeId, Slot, Step};

pub(crate) const MAGIC: [u8; 2] = *b"QP";
pub(crate) const WIRE_VERSION: u8 = 4;
pub(crate) const HEADER_LEN: usize = 38;

pub(crate) const FLAG_BROADCAST: u8 = 1 << 0;
pub(crate) const FLAG_HAS_EXT: u8 = 1 << 1;
pub(crate) const CRITICAL_MASK: u8 = 0xF0;
pub(crate) const SUB_FLAG_CRITICAL: u8 = 0x80;
pub(crate) const MAX_BATCH_MESSAGES: usize = 256;
pub(crate) const COALESCE_MAX_FRAME_BYTES: usize = 1024;
pub(crate) const COALESCE_MAX_PACKET_BYTES: usize = 64 * 1024;

/// Decoded fixed Wire v4 packet header, for multi-group routing without decoding the body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PacketHeader {
    /// Wire protocol version (`4`).
    pub version: u8,
    /// Header flags (`bit 0 = broadcast`, `bit 1 = has_ext`, `bits 2..3 = outbound class`).
    pub flags: u8,
    /// Cluster identifier (with any custom `leader_order` mixed in).
    pub cluster_id: [u8; 16],
    /// Sender replica.
    pub from: NodeId,
    /// Destination replica (`NodeId(u32::MAX)` when broadcast).
    pub to: NodeId,
    /// Sender's held commit index.
    pub commit_index: u64,
    /// Number of sub-messages carried in this packet (`1..=256`).
    pub msg_count: u16,
}

impl PacketHeader {
    /// Whether this packet carries the broadcast flag.
    #[must_use]
    pub fn is_broadcast(&self) -> bool {
        self.flags & FLAG_BROADCAST != 0
    }

    /// Traffic class encoded in the header flags.
    #[must_use]
    pub fn class(&self) -> OutboundClass {
        decode_class(self.flags)
    }
}

/// Inspects a Wire v4 packet header without allocating or decoding sub-messages.
#[must_use]
pub fn peek_header(bytes: &[u8]) -> Option<PacketHeader> {
    if bytes.len() < HEADER_LEN || bytes[0..2] != MAGIC || bytes[2] != WIRE_VERSION {
        return None;
    }
    let flags = bytes[3];
    if flags & CRITICAL_MASK != 0 {
        return None;
    }
    let mut cluster_id = [0u8; 16];
    cluster_id.copy_from_slice(&bytes[4..20]);
    let from = NodeId(u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]));
    let to = NodeId(u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]));
    if flags & FLAG_BROADCAST != 0 && to.0 != u32::MAX {
        return None;
    }
    let commit_index = u64::from_le_bytes([
        bytes[28], bytes[29], bytes[30], bytes[31], bytes[32], bytes[33], bytes[34], bytes[35],
    ]);
    let msg_count = u16::from_le_bytes([bytes[36], bytes[37]]);
    if !(1..=MAX_BATCH_MESSAGES as u16).contains(&msg_count) {
        return None;
    }
    Some(PacketHeader { version: WIRE_VERSION, flags, cluster_id, from, to, commit_index, msg_count })
}

pub(crate) fn encode_class(class: OutboundClass) -> u8 {
    (match class {
        OutboundClass::Consensus => 0,
        OutboundClass::Control => 1,
        OutboundClass::Bulk => 2,
    }) << 2
}

fn decode_class(flags: u8) -> OutboundClass {
    match (flags >> 2) & 0x03 {
        1 => OutboundClass::Control,
        2 => OutboundClass::Bulk,
        _ => OutboundClass::Consensus,
    }
}

/// Traffic class of an encoded message, inspected from its Wire v4 header flags.
pub(crate) fn outbound_class(frame: &Frame) -> OutboundClass {
    let head = frame.head();
    if head.len() < 4 || head[0..2] != MAGIC || head[2] != WIRE_VERSION {
        return OutboundClass::Consensus;
    }
    decode_class(head[3])
}

/// Fields every packet carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Envelope {
    pub cluster_id: [u8; 16],
    pub from: NodeId,
    pub to: NodeId,
    pub commit_index: u64,
    pub broadcast: bool,
}

/// A proposal as it appears in a reply: its value may be elided when the requester
/// already holds it (same key as the request's proposal).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(crate) struct WireProposal {
    pub priority: u64,
    pub key: ValueKey,
    pub value: Option<Bytes>,
}

impl WireProposal {
    /// Restores an elided value from the request's proposal; `None` if the reply refers
    /// to a value the requester cannot have (protocol violation by the peer).
    pub fn resolve(self, request: &Proposal) -> Option<Proposal> {
        let value = self.value.or_else(|| (self.key == request.key).then(|| request.value.clone()))?;
        Some(Proposal { priority: self.priority, key: self.key, value })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(crate) enum Body {
    RecordRequest {
        slot: Slot,
        step: Step,
        proposal: Proposal,
    },
    RecordReply {
        slot: Slot,
        req_step: Step,
        step: Step,
        first: Option<WireProposal>,
        prev_agg: Option<WireProposal>,
    },
    /// A slot's decided value by its priority and key, broadcast by the decider or sent
    /// instead of a record reply. The receiver resolves the value from what it holds under
    /// that key, else catches up from the sender (a key names exactly one value).
    Decided {
        slot: Slot,
        priority: u64,
        key: ValueKey,
    },
    /// Asks a peer for decided slots starting at `from`.
    CatchUp {
        from: Slot,
    },
    /// Contiguous decided slots starting at `first`, with the content of the data batches
    /// their values reference, so that a page is self-contained.
    Entries {
        first: Slot,
        proposals: Vec<Proposal>,
        content: Vec<(DataId, Bytes)>,
    },
    /// Entries a follower hands to the leader (an encoded batch), numbered by the sender so
    /// the receiver can acknowledge it; a forward sent again keeps its number.
    Forward {
        seq: u64,
        batch: Bytes,
    },
    /// The sender took the `Forward`s numbered `seqs` (those since its last acknowledgement):
    /// it is alive, whatever its disk is doing. Sent before any write, it reports no state.
    ForwardAck {
        seqs: Vec<u64>,
    },
    /// The sender no longer has slots up to `through`; fetch its snapshot instead.
    Compacted {
        through: Slot,
    },
    /// Asks a recorder for its high-water mark, for read round `round` of the asker's
    /// `incarnation`.
    ReadQuery {
        incarnation: u64,
        round: u64,
    },
    /// The sender holds no state for any slot at or after `high`.
    ReadReply {
        incarnation: u64,
        round: u64,
        high: Slot,
    },
    /// Leader placement: the sender's incarnation and clock when sent, the smoothed commit
    /// latency of its own entries (0: none yet), and its smoothed round trip to each member
    /// it has a fresh one for, in nanoseconds.
    RttProbe {
        incarnation: u64,
        sent: u64,
        commit: u64,
        table: Vec<(NodeId, u64)>,
    },
    /// Echoes an `RttProbe`'s `incarnation` and `sent`.
    RttReply {
        incarnation: u64,
        sent: u64,
    },
    /// A data batch's content (an encoded batch of entries), from its origin or a holder.
    Data {
        id: DataId,
        bytes: Bytes,
    },
    /// Asks a holder for the content of data batches that values of `slot` reference. The
    /// slot lets a holder that compacted it answer `Compacted` (DEV-3).
    Fetch {
        slot: Slot,
        ids: Vec<DataId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Message {
    pub env: Envelope,
    pub body: Body,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Packet {
    pub env: Envelope,
    pub bodies: Vec<Body>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DecodedPacket {
    Empty,
    One(Envelope, Body),
    Many(Packet),
}

impl Body {
    /// The announcement of `p` decided in `slot`.
    #[cfg(test)]
    pub fn decided(slot: Slot, p: Proposal) -> Self {
        Body::Decided { slot, priority: p.priority, key: p.key }
    }

    pub(crate) fn class(&self) -> OutboundClass {
        match self {
            Body::ForwardAck { .. } | Body::RttProbe { .. } | Body::RttReply { .. } => OutboundClass::Control,
            Body::Data { .. } | Body::Entries { .. } => OutboundClass::Bulk,
            _ => OutboundClass::Consensus,
        }
    }

    fn framing_len(&self) -> usize {
        let wire_len = |p: &Option<WireProposal>| {
            p.as_ref().map_or(1, |w| w.value.as_ref().map_or(29, |v| 33 + v.len()))
        };
        match self {
            Body::RecordRequest { proposal, .. } => 44 + proposal.value.len(),
            Body::RecordReply { first, prev_agg, .. } => 16 + wire_len(first) + wire_len(prev_agg),
            Body::Decided { .. } => 36,
            Body::CatchUp { .. } | Body::Compacted { .. } => 8,
            Body::ReadQuery { .. } | Body::RttReply { .. } => 16,
            Body::ReadReply { .. } => 24,
            Body::ForwardAck { seqs } => 4 + 8 * seqs.len(),
            Body::RttProbe { table, .. } => 28 + 12 * table.len(),
            Body::Forward { batch, .. } => 12 + batch.len(),
            Body::Entries { proposals, content, .. } => {
                let values: usize = proposals.iter().map(|p| p.value.len() + 32).sum();
                16 + values + content.iter().map(|(_, b)| b.len() + DATA_ID_LEN + 4).sum::<usize>()
            }
            Body::Data { bytes, .. } => DATA_ID_LEN + 4 + bytes.len(),
            Body::Fetch { ids, .. } => 12 + DATA_ID_LEN * ids.len(),
        }
    }
}

/// What the receiver expects from every message.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "model", derive(Hash))]
pub(crate) struct WireCtx {
    pub cluster_id: [u8; 16],
    pub max_message_bytes: u32,
    /// Largest proposal value (encoded batch) accepted.
    pub max_value_bytes: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecodeError {
    TooLarge,
    Truncated,
    BadMagic,
    BadVersion,
    WrongCluster,
    UnknownKind,
    BadTag,
    Trailing,
    BadChecksum,
}

/// Builds a reply proposal, eliding its value when it is the request's own proposal.
pub(crate) fn reply_proposal(p: &Proposal, request_key: ValueKey) -> WireProposal {
    let value = (p.key != request_key).then(|| p.value.clone());
    WireProposal { priority: p.priority, key: p.key, value }
}

fn write_header(out: &mut Vec<u8>, env: &Envelope, class: OutboundClass, msg_count: u16) {
    out.put_slice(&MAGIC);
    out.put_u8(WIRE_VERSION);
    let flags = (if env.broadcast { FLAG_BROADCAST } else { 0 }) | encode_class(class);
    out.put_u8(flags);
    out.put_slice(&env.cluster_id);
    out.put_u32_le(env.from.0);
    out.put_u32_le(if env.broadcast { u32::MAX } else { env.to.0 });
    out.put_u64_le(env.commit_index);
    out.put_u16_le(msg_count);
}

#[inline]
fn encode_single_frame(env: &Envelope, body: &Body) -> Frame {
    let total_len = HEADER_LEN + 6 + body.framing_len();
    let tail_len = match body {
        Body::Data { bytes, .. } if total_len > COALESCE_MAX_FRAME_BYTES => bytes.len(),
        Body::RecordRequest { proposal, .. } if total_len > COALESCE_MAX_FRAME_BYTES => proposal.value.len(),
        _ => 0,
    };
    let mut out = Vec::with_capacity(total_len - tail_len);
    write_header(&mut out, env, body.class(), 1);
    let tail = write_sub_message(&mut out, body, true);
    debug_assert_eq!(out.len(), out.capacity());
    match tail {
        Some(tail) => Frame::from_parts(Bytes::from(out), tail),
        None => Frame::from_bytes(Bytes::from(out)),
    }
}

impl Message {
    pub fn encode_frame(&self) -> Frame {
        encode_single_frame(&self.env, &self.body)
    }

    pub fn encode_broadcast_frame(
        cluster_id: [u8; 16],
        from: NodeId,
        commit_index: u64,
        body: &Body,
    ) -> Frame {
        let env = Envelope { cluster_id, from, to: NodeId(u32::MAX), commit_index, broadcast: true };
        encode_single_frame(&env, body)
    }

    #[cfg(test)]
    pub fn encode(&self) -> Bytes {
        self.encode_frame().into_bytes()
    }

    #[cfg(test)]
    pub fn decode(buf: &Bytes, ctx: &WireCtx) -> Result<Self, DecodeError> {
        match decode_fast(buf, ctx)? {
            DecodedPacket::One(env, body) => Ok(Self { env, body }),
            DecodedPacket::Empty => Err(DecodeError::UnknownKind),
            DecodedPacket::Many(_) => Err(DecodeError::BadTag),
        }
    }
}

#[inline]
fn decode_header<'a>(buf: &'a Bytes, ctx: &WireCtx) -> Result<(Envelope, usize, Reader<'a>), DecodeError> {
    if buf.len() > ctx.max_message_bytes as usize {
        return Err(DecodeError::TooLarge);
    }
    let mut r = Reader::new(buf);
    if r.take(2)? != MAGIC {
        return Err(DecodeError::BadMagic);
    }
    if r.u8()? != WIRE_VERSION {
        return Err(DecodeError::BadVersion);
    }
    let flags = r.u8()?;
    if flags & CRITICAL_MASK != 0 {
        return Err(DecodeError::BadTag);
    }
    let mut cluster_id = [0u8; 16];
    cluster_id.copy_from_slice(r.take(16)?);
    if cluster_id != ctx.cluster_id {
        return Err(DecodeError::WrongCluster);
    }
    let from = NodeId(r.u32()?);
    let to = NodeId(r.u32()?);
    let broadcast = flags & FLAG_BROADCAST != 0;
    if broadcast && to.0 != u32::MAX {
        return Err(DecodeError::BadTag);
    }
    let commit_index = r.u64()?;
    let msg_count = r.u16()? as usize;
    if !(1..=MAX_BATCH_MESSAGES).contains(&msg_count) {
        return Err(DecodeError::BadTag);
    }
    if flags & FLAG_HAS_EXT != 0 {
        let ext_len = r.u16()? as usize;
        r.take(ext_len)?;
    }
    Ok((Envelope { cluster_id, from, to, commit_index, broadcast }, msg_count, r))
}

#[inline]
fn decode_one_sub(r: &mut Reader<'_>, ctx: &WireCtx) -> Result<Option<Body>, DecodeError> {
    let sub_kind = r.u8()?;
    let sub_flags = r.u8()?;
    let sub_len = r.u32()? as usize;
    let mut sub_r = r.sub_reader(sub_len)?;
    match decode_body(sub_kind, &mut sub_r, ctx) {
        Ok(body) => Ok(Some(body)),
        Err(DecodeError::UnknownKind) if sub_flags & SUB_FLAG_CRITICAL == 0 => Ok(None),
        Err(err) => Err(err),
    }
}

fn decode_multi(r: &mut Reader<'_>, msg_count: usize, ctx: &WireCtx) -> Result<Vec<Body>, DecodeError> {
    r.checked_count(msg_count, 6)?;
    let mut bodies = Vec::with_capacity(msg_count);
    for _ in 0..msg_count {
        if let Some(b) = decode_one_sub(r, ctx)? {
            bodies.push(b);
        }
    }
    r.finish()?;
    Ok(bodies)
}

/// Decodes a Wire v4 packet without heap-allocating `Vec<Body>` for single-message packets.
#[inline]
pub(crate) fn decode_fast(buf: &Bytes, ctx: &WireCtx) -> Result<DecodedPacket, DecodeError> {
    let (env, msg_count, mut r) = decode_header(buf, ctx)?;
    if msg_count == 1 {
        let body = decode_one_sub(&mut r, ctx)?;
        r.finish()?;
        return Ok(body.map_or(DecodedPacket::Empty, |b| DecodedPacket::One(env, b)));
    }
    let mut bodies = decode_multi(&mut r, msg_count, ctx)?;
    Ok(match bodies.len() {
        0 => DecodedPacket::Empty,
        1 => bodies.pop().map_or(DecodedPacket::Empty, |b| DecodedPacket::One(env, b)),
        _ => DecodedPacket::Many(Packet { env, bodies }),
    })
}

impl Packet {
    #[cfg(test)]
    pub fn encode_frame(&self) -> Frame {
        debug_assert!(!self.bodies.is_empty() && self.bodies.len() <= MAX_BATCH_MESSAGES);
        if self.bodies.len() == 1 {
            return encode_single_frame(&self.env, &self.bodies[0]);
        }
        let class = self.bodies[0].class();
        let total: usize = self.bodies.iter().map(|b| 6 + b.framing_len()).sum();
        let mut out = Vec::with_capacity(HEADER_LEN + total);
        write_header(&mut out, &self.env, class, self.bodies.len() as u16);
        for body in &self.bodies {
            let _ = write_sub_message(&mut out, body, false);
        }
        debug_assert_eq!(out.len(), out.capacity());
        Frame::from_bytes(Bytes::from(out))
    }

    #[cfg(test)]
    pub fn decode(buf: &Bytes, ctx: &WireCtx) -> Result<Self, DecodeError> {
        let (env, msg_count, mut r) = decode_header(buf, ctx)?;
        if msg_count == 1 {
            let body = decode_one_sub(&mut r, ctx)?;
            r.finish()?;
            return Ok(Self { env, bodies: body.into_iter().collect() });
        }
        Ok(Self { env, bodies: decode_multi(&mut r, msg_count, ctx)? })
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
