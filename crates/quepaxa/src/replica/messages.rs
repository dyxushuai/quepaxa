//! Messages: encoding and sending (gated on durability where they report state), and
//! accepting and dispatching received ones.

use bytes::Bytes;

use super::Replica;
use crate::api::Outbound;
use crate::batch::DataId;
use crate::codec::{
    Body, Envelope, FLAG_HAS_EXT, HEADER_LEN, Message, decode_header, decode_multi, decode_one_sub,
    prefix_crc_v5,
};
use crate::crc::{crc32c_append, crc32c_uncombine_prefix};
use crate::frame::Frame;
use crate::types::{NodeId, Slot};
use crate::wire::Reader;

/// Byte offset where a single-sub-message unextended `Body::Data` payload begins:
/// 50-byte wire header + 6-byte sub-header + 20-byte `DataId` + 4-byte payload length.
const SINGLE_DATA_PREFIX_LEN: usize = HEADER_LEN + 6 + 20 + 4;

#[derive(Clone, Copy)]
enum BroadcastDelivery {
    Immediate,
    #[cfg(test)]
    Gated,
    Hold,
}

fn is_request(body: &Body) -> bool {
    matches!(
        body,
        Body::RecordRequest { .. }
            | Body::CatchUp { .. }
            | Body::Forward { .. }
            | Body::ReadQuery { .. }
            | Body::Data { .. }
            | Body::Fetch { .. }
    )
}

impl Replica {
    pub(super) fn encode(&self, to: NodeId, body: Body) -> Outbound {
        let env = Envelope {
            cluster_id: self.wire.cluster_id,
            from: self.me,
            to,
            commit_index: self.log_state.held(),
            from_incarnation: self.incarnation,
            broadcast: false,
        };
        Outbound { to, frame: Message { env, body }.encode_frame() }
    }

    pub(super) fn encode_broadcast(&self, body: &Body) -> Frame {
        self.encode_broadcast_opt_crc(body, None)
    }

    fn encode_broadcast_opt_crc(&self, body: &Body, tail_crc: Option<u32>) -> Frame {
        Message::encode_broadcast_frame(
            self.wire.cluster_id,
            self.me,
            self.incarnation,
            self.log_state.held(),
            body,
            tail_crc,
        )
    }

    /// Broadcasts a `Data` batch using its precomputed CRC-32C so wire sealing skips re-reading the payload.
    pub(super) fn broadcast_data(
        &mut self,
        peers: impl IntoIterator<Item = NodeId>,
        id: DataId,
        bytes: Bytes,
        crc: u32,
    ) {
        let body = Body::Data { id, bytes };
        let deliver_self = self.fanout_remote_opt_crc(peers, &body, BroadcastDelivery::Immediate, Some(crc));
        if deliver_self {
            self.inbox.push_back((self.me, self.incarnation, body, Some(crc)));
        }
    }

    /// A send that does not depend on durable state.
    pub(super) fn send(&mut self, to: NodeId, body: Body) {
        if to == self.me {
            self.inbox.push_back((to, self.incarnation, body, None));
            return;
        }
        let out = self.encode(to, body);
        self.gate.send(out, &mut self.actions);
    }

    /// A send that reports state possibly not yet durable.
    pub(super) fn send_gated(&mut self, to: NodeId, body: Body) {
        let out = self.encode(to, body);
        self.gate.send_after_durable(out, &mut self.actions);
    }

    /// Broadcasts `body` to `peers` without depending on durable state, encoding once with
    /// `FLAG_BROADCAST` for all non-self targets and delivering locally for `self.me` by move.
    pub(super) fn broadcast(&mut self, peers: impl IntoIterator<Item = NodeId>, body: Body) {
        self.broadcast_with(peers, body, BroadcastDelivery::Immediate);
    }

    /// Broadcasts `body` to `peers` gated on durability, encoding once with `FLAG_BROADCAST`
    /// for non-self targets and routing `self.me` through `after_durable(Effect::LocalReply(...))`.
    #[cfg(test)]
    pub(super) fn broadcast_gated(&mut self, peers: impl IntoIterator<Item = NodeId>, body: Body) {
        self.broadcast_with(peers, body, BroadcastDelivery::Gated);
    }

    fn broadcast_with(
        &mut self,
        peers: impl IntoIterator<Item = NodeId>,
        body: Body,
        mode: BroadcastDelivery,
    ) {
        let deliver_self = self.fanout_remote_opt_crc(peers, &body, mode, None);
        if deliver_self {
            match mode {
                BroadcastDelivery::Immediate => self.inbox.push_back((self.me, self.incarnation, body, None)),
                #[cfg(test)]
                BroadcastDelivery::Gated => self.after_durable(super::Effect::LocalReply(body)),
                BroadcastDelivery::Hold => unreachable!("hold_broadcast never targets self"),
            }
        }
    }

    fn fanout_remote_opt_crc(
        &mut self,
        peers: impl IntoIterator<Item = NodeId>,
        body: &Body,
        mode: BroadcastDelivery,
        tail_crc: Option<u32>,
    ) -> bool {
        let mut shared: Option<Frame> = None;
        let mut pending: Option<NodeId> = None;
        let mut deliver_self = false;
        for peer in peers {
            if peer == self.me {
                debug_assert!(
                    !matches!(mode, BroadcastDelivery::Hold),
                    "hold_broadcast must not target self"
                );
                debug_assert!(!deliver_self, "duplicate self in broadcast peers");
                deliver_self = true;
            } else if let Some(prev) = pending.replace(peer) {
                let frame =
                    shared.get_or_insert_with(|| self.encode_broadcast_opt_crc(body, tail_crc)).clone();
                self.deliver_broadcast(prev, frame, mode);
            }
        }
        if let Some(last) = pending {
            let frame = shared.unwrap_or_else(|| self.encode_broadcast_opt_crc(body, tail_crc));
            self.deliver_broadcast(last, frame, mode);
        }
        deliver_self
    }

    #[inline]
    fn deliver_broadcast(&mut self, to: NodeId, frame: Frame, mode: BroadcastDelivery) {
        let out = Outbound { to, frame };
        match mode {
            BroadcastDelivery::Immediate => self.gate.send(out, &mut self.actions),
            #[cfg(test)]
            BroadcastDelivery::Gated => self.gate.send_after_durable(out, &mut self.actions),
            BroadcastDelivery::Hold => self.gate.hold(out),
        }
    }

    /// Announces `slot` decided to every known replica in the current or pending epoch.
    pub(super) fn broadcast_decided(&mut self, slot: Slot, priority: u64, key: crate::proposal::ValueKey) {
        let body = Body::Decided { slot, priority, key };
        let mut shared: Option<Frame> = None;
        let mut pending: Option<NodeId> = None;
        for i in 0..self.log_state.schedule().everyone().len() {
            let peer = self.log_state.schedule().everyone()[i];
            if peer != self.me
                && let Some(prev) = pending.replace(peer)
            {
                let frame = shared.get_or_insert_with(|| self.encode_broadcast(&body)).clone();
                self.gate.send(Outbound { to: prev, frame }, &mut self.actions);
            }
        }
        if let Some(last) = pending {
            let frame = shared.unwrap_or_else(|| self.encode_broadcast(&body));
            self.gate.send(Outbound { to: last, frame }, &mut self.actions);
        }
    }

    /// Holds a `FLAG_BROADCAST` send behind pending writes for all non-self targets.
    pub(super) fn hold_broadcast(&mut self, peers: impl IntoIterator<Item = NodeId>, body: &Body) {
        self.fanout_remote_opt_crc(peers, body, BroadcastDelivery::Hold, None);
    }

    #[inline]
    fn accept_envelope(&mut self, env: Envelope) -> bool {
        if (!env.broadcast && env.to != self.me) || env.from == self.me {
            self.metrics.messages_rejected += 1;
            return false;
        }
        true
    }

    #[inline]
    fn check_peer_incarnation(&mut self, from: NodeId, inc: u64) -> bool {
        if let Some(map) = &self.peer_incarnations
            && let Some(&prev) = map.0.get(&from)
            && inc < prev
        {
            self.metrics.messages_rejected += 1;
            return false;
        }
        self.peer_incarnations.get_or_insert_with(Default::default).0.insert(from, inc);
        true
    }

    pub(super) fn prune_peer_incarnations(&mut self) {
        for (origin, inc) in self.log_state.dedup().max_incarnations() {
            let map = &mut self.peer_incarnations.get_or_insert_with(Default::default).0;
            let e = map.entry(origin).or_insert(inc);
            *e = (*e).max(inc);
        }
        if let Some(map) = &mut self.peer_incarnations {
            map.0.retain(|&id, _| {
                self.log_state.dedup().has_origin(id) || self.log_state.schedule().knows(id)
            });
        }
    }

    #[inline]
    pub(super) fn is_known_sender(&self, from: NodeId) -> bool {
        self.outside()
            || self.cfg.as_config().members.contains(&from)
            || self.log_state.schedule().knows(from)
            || self.log_state.applied_knows(from)
    }

    #[inline]
    fn should_tune_commit(body: &Body) -> bool {
        !matches!(
            body,
            Body::ForwardAck { .. }
                | Body::RttProbe { .. }
                | Body::RttReply { .. }
                | Body::CatchUp { .. }
                | Body::Entries { .. }
                | Body::Data { .. }
        )
    }

    fn note_packet_heard(&mut self, from: NodeId, commit_index: u64, committed: u64, tune: bool) {
        self.heard_from(from);
        self.watch.note_committed(from, commit_index);
        if tune
            && self.window.is_tuned()
            && self.leads_now()
            && self.log_state.committed_members().contains(&from)
        {
            let retransmit = self.cfg.retransmit_interval_ns();
            let silence_limit = self
                .pacing
                .request_rtt()
                .unwrap_or(retransmit)
                .saturating_mul(4)
                .max(retransmit.saturating_mul(2));
            if let Some(w) = self
                .window
                .tuner_mut()
                .and_then(|t| t.on_peer_commit(from, commit_index, committed, self.now, silence_limit))
            {
                self.apply_tuned_w(w);
            }
        }
    }

    #[inline]
    fn dispatch_body(
        &mut self,
        env: &Envelope,
        committed: u64,
        outside: bool,
        body: Body,
        data_crc: Option<u32>,
    ) {
        let (from, commit_index) = (env.from, env.commit_index);
        let (is_entries, non_empty_entries) = match &body {
            Body::Entries { proposals, .. } => (true, !proposals.is_empty()),
            _ => (false, false),
        };
        let advanced = non_empty_entries || commit_index > committed;
        self.note_follow_heard(from, is_entries, advanced);
        // Control/liveness messages may travel on a separate stream ahead of `Decided`; do not
        // let their envelope trigger speculative bulk catch-up on voting members before
        // in-flight decisions land. `Data` also travels on the bulk stream, so record its
        // `commit_index` for timer-driven recovery without firing an immediate `CatchUp`.
        let control = matches!(body, Body::ForwardAck { .. } | Body::RttProbe { .. } | Body::RttReply { .. });
        if outside || !control {
            self.catch_up.heard(from, commit_index);
            if !outside
                && self.catch_up.ahead_of(committed)
                && self.log_state.schedule().members(Slot(committed)).contains(&self.me)
            {
                self.seen.entry(Slot(committed)).or_insert(self.now);
            }
            let lag = self.catch_up_lag();
            // `Entries` is handled after applying its page in `on_entries`, so an observer's
            // non-empty follow reply does not echo a stale duplicate `CatchUp` before advancing.
            if !outside && matches!(body, Body::Data { .. }) {
                if self.catch_up.behind(committed, false) {
                    self.catch_up.defer(self.now);
                }
            } else if !matches!(body, Body::Compacted { .. } | Body::Entries { .. })
                && commit_index > committed.saturating_add(lag)
                && self.catch_up_due()
            {
                self.request_catch_up(from);
            }
        }
        if let Body::Entries { .. } = body {
            self.phase.answered(from);
            self.note_progress(from, commit_index);
        }
        self.inbox.push_back((from, env.from_incarnation, body, data_crc));
    }

    #[inline]
    fn deliver_packet(
        &mut self,
        env: Envelope,
        tune: bool,
        bodies: impl IntoIterator<Item = (Body, Option<u32>)>,
    ) {
        if !self.accept_envelope(env) {
            return;
        }
        let from = env.from;
        // A replica outside the latest epoch it knows (joining, removed, or added back) may
        // have lost every replica it knows to later changes: only members of an epoch it has
        // not learned yet can tell it the log, so it listens to anyone in the cluster.
        if !self.is_known_sender(from) {
            // Anyone may read, disseminate or fetch: a joining or removed replica exchanges
            // these with members it may not know yet.
            for (body, data_crc) in bodies {
                if is_request(&body) {
                    self.inbox.push_back((from, env.from_incarnation, body, data_crc));
                } else {
                    self.metrics.messages_rejected += 1;
                }
            }
            return;
        }
        if !self.check_peer_incarnation(from, env.from_incarnation) {
            return;
        }
        let outside = self.outside();
        let committed = self.log_state.committed();
        self.note_packet_heard(from, env.commit_index, committed, tune);
        for (body, data_crc) in bodies {
            self.dispatch_body(&env, committed, outside, body, data_crc);
        }
    }

    pub(super) fn on_message(&mut self, bytes: &Bytes) {
        let Ok((env, msg_count, mut r, expected_crc)) = decode_header(bytes, &self.wire) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        if msg_count != 1 {
            self.on_message_multi(env, &mut r, msg_count);
            return;
        }
        let Ok(maybe_body) = decode_one_sub(&mut r, &self.wire) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        if r.finish().is_err() {
            self.metrics.messages_rejected += 1;
            return;
        }
        let Some(body) = maybe_body else {
            return;
        };
        let data_crc = match &body {
            Body::Data { bytes: payload, .. }
                if bytes[3] & FLAG_HAS_EXT == 0 && bytes.len() == SINGLE_DATA_PREFIX_LEN + payload.len() =>
            {
                let prefix_crc =
                    crc32c_append(prefix_crc_v5(bytes[3], &bytes[0..4]), &bytes[8..SINGLE_DATA_PREFIX_LEN]);
                Some(crc32c_uncombine_prefix(prefix_crc, expected_crc, payload.len()))
            }
            _ => None,
        };
        let tune = Self::should_tune_commit(&body);
        self.deliver_packet(env, tune, core::iter::once((body, data_crc)));
    }

    #[cold]
    #[inline(never)]
    fn on_message_multi(&mut self, env: Envelope, r: &mut Reader<'_>, msg_count: usize) {
        let Ok(bodies) = decode_multi(r, msg_count, &self.wire) else {
            self.metrics.messages_rejected += 1;
            return;
        };
        if bodies.is_empty() {
            return;
        }
        let tune = bodies.iter().any(Self::should_tune_commit);
        self.deliver_packet(env, tune, bodies.into_iter().map(|b| (b, None)));
    }

    pub(super) fn pump(&mut self) {
        if self.phase.fenced() {
            return;
        }
        loop {
            while let Some((from, from_inc, body, data_crc)) = self.inbox.pop_front() {
                match body {
                    Body::RecordRequest { slot, step, proposal } => {
                        self.on_request(from, from_inc, slot, step, proposal)
                    }
                    Body::RecordReply { slot, req_incarnation, req_step, step, first, prev_agg } => self
                        .on_reply(
                            from,
                            super::proposing::RecordReplyMsg {
                                slot,
                                req_incarnation,
                                req_step,
                                step,
                                first,
                                prev_agg,
                            },
                        ),
                    Body::Decided { slot, priority, key } => self.on_decided(from, slot, priority, key),
                    Body::CatchUp { from: start } => self.on_catch_up(from, start),
                    Body::Entries { first, proposals, content } => {
                        self.on_entries(from, first, proposals, content)
                    }
                    Body::Forward { seq, batch } => self.on_forward(from, seq, &batch),
                    // Arriving at all shows the sender alive (`heard_from`, `watch.rs`); the
                    // numbers say which forwards it took (`watch/forwards.rs`).
                    Body::ForwardAck { seqs } => self.watch.forward_acked(from, &seqs, self.now),
                    Body::Compacted { through } => self.on_compacted(from, through),
                    Body::ReadQuery { incarnation, round } => self.on_read_query(from, incarnation, round),
                    Body::ReadReply { incarnation, round, high } => {
                        self.on_read_reply(from, incarnation, round, high)
                    }
                    Body::RttProbe { incarnation, sent, commit, table } => {
                        if let Some(p) = &mut self.placement
                            && let Some(reply) = p.on_rtt_probe(
                                self.now,
                                from,
                                super::placement::RttProbeInput { incarnation, sent, commit, table },
                                self.log_state.committed_members(),
                            )
                        {
                            self.send(from, reply);
                        }
                    }
                    Body::RttReply { incarnation, sent } => {
                        if let Some(p) = &mut self.placement {
                            p.on_rtt_reply(self.now, self.incarnation, from, incarnation, sent);
                        }
                    }
                    Body::Data { id, bytes } => self.on_data(from, id, bytes, data_crc),
                    Body::Fetch { slot, ids } => self.on_fetch(from, slot, ids),
                }
            }
            // Before driving: a retirement barrier it submits is proposed in this round.
            self.check_retired();
            self.check_reads();
            self.drive();
            if self.inbox.is_empty() {
                break;
            }
        }
        self.entries.probe_entries();
    }
}
