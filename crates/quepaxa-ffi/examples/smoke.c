/* Drives a 3-replica in-process cluster through the C ABI until every replica commits
 * a proposal. Storage and network are in-memory queues; every persist completes at once.
 * Build from repo root:
 *   cargo build --release -p quepaxa-ffi && cc -std=c11 -I crates/quepaxa-ffi/include \
 *     crates/quepaxa-ffi/examples/smoke.c target/release/libquepaxa_ffi.a -lpthread -ldl -lm -o smoke */
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "quepaxa.h"

#define N 3
#define CAP 4096

typedef struct { uint32_t to; uint8_t *data; size_t len; } msg;

static msg net[CAP];
static size_t net_len;
static uint64_t committed[N];
static int saw_payload[N];
static int saw_large[N];
static int saw_tail;
static uint8_t expected_wire_id[16];

static void check(int32_t rc, const char *what) {
  if (rc < 0) {
    char detail[256];
    size_t len;
    if (qpx_last_error(detail, sizeof detail, &len) != QPX_OK) detail[0] = '\0';
    fprintf(stderr, "%s failed: %s (%s)\n", what, qpx_status_str(rc), detail);
    exit(1);
  }
}

static void expect_rc(int32_t rc, int32_t expected, const char *what) {
  if (rc != expected) {
    char detail[256];
    size_t len;
    if (qpx_last_error(detail, sizeof detail, &len) != QPX_OK) detail[0] = '\0';
    fprintf(stderr, "%s returned %s, expected %s (%s)\n",
            what, qpx_status_str(rc), qpx_status_str(expected), detail);
    exit(1);
  }
}

static void enqueue(uint32_t to, qpx_bytes head, qpx_bytes tail) {
  assert(net_len < CAP);
  if (tail.len > 0) saw_tail = 1;
  size_t total = head.len + tail.len;
  net[net_len].to = to;
  net[net_len].data = total > 0 ? malloc(total) : NULL;
  assert(total == 0 || net[net_len].data != NULL);
  if (head.len > 0) memcpy(net[net_len].data, head.ptr, head.len);
  if (tail.len > 0) memcpy(net[net_len].data + head.len, tail.ptr, tail.len);
  net[net_len].len = total;
  qpx_packet_header hdr;
  expect_rc(qpx_peek_header(net[net_len].data, total, &hdr), QPX_OK, "qpx_peek_header");
  assert(hdr.version == 5);
  assert(hdr.from_incarnation >= 1);
  assert(memcmp(hdr.cluster_id, expected_wire_id, 16) == 0);
  assert(hdr.msg_count >= 1);
  assert(hdr.outbound_class >= QPX_OUTBOUND_CONTROL && hdr.outbound_class <= QPX_OUTBOUND_BULK);
  net_len++;
}

/* Executes every pending action of replica i. Persists are "durable" immediately, but
 * qpx_persisted is a mutating call, so it waits until the actions are fully drained. */
static void drain(qpx_replica **r, int i, uint64_t now_ns) {
  uint64_t persisted[64];
  size_t n_persisted = 0;
  for (;;) {
    qpx_action a;
    int32_t rc = qpx_poll(r[i], &a);
    check(rc, "qpx_poll");
    if (rc == QPX_EMPTY) break;
    switch (a.kind) {
    case QPX_ACTION_SEND:
      enqueue(a.peer, a.head, a.tail);
      break;
    case QPX_ACTION_PERSIST:
      for (size_t k = 0; k < a.count; k++) {
        qpx_bytes head, tail;
        check(qpx_action_record(r[i], k, &head, &tail), "qpx_action_record");
        assert(head.len + tail.len > 0); /* a real host appends head+tail to its log and fsyncs */
      }
      for (size_t k = 0; k < a.then_count; k++) {
        uint32_t to;
        qpx_bytes head, tail;
        check(qpx_action_then(r[i], k, &to, &head, &tail), "qpx_action_then");
        enqueue(to, head, tail);
      }
      assert(n_persisted < 64);
      persisted[n_persisted++] = a.id;
      break;
    case QPX_ACTION_COMMIT:
      for (size_t k = 0; k < a.count; k++) {
        qpx_entry e;
        check(qpx_action_entry(r[i], k, &e), "qpx_action_entry");
        if (e.payload.len == 5 && memcmp(e.payload.ptr, "hello", 5) == 0) saw_payload[i] = 1;
        if (e.payload.len == 2048 && e.payload.ptr[0] == 0x5A) saw_large[i] = 1;
      }
      committed[i] = a.slot + 1;
      break;
    default:
      break;
    }
  }
  if (n_persisted > 0) {
    /* Acknowledging the highest id covers every earlier persist. */
    check(qpx_persisted(r[i], now_ns, persisted[n_persisted - 1]), "qpx_persisted");
    drain(r, i, now_ns);
  }
}

int main(void) {
  assert(QPX_ABI_VERSION_MAJOR == 2 && QPX_ABI_VERSION_MINOR == 0);
  uint32_t abi = qpx_abi_version();
  assert(abi == 0x00020000u);
  assert(abi == ((QPX_ABI_VERSION_MAJOR << 16) | QPX_ABI_VERSION_MINOR));
  (void)abi;
  uint32_t members[N] = {0, 1, 2};
  qpx_replica *r[N];
  for (int i = 0; i < N; i++) {
    uint8_t seed[32];
    for (int k = 0; k < 32; k++) seed[k] = (uint8_t)(i * 31 + k); /* demo only: use a CSPRNG */
    qpx_config *cfg;
    check(qpx_config_new((const uint8_t *)"c-smoke-cluster!", (uint32_t)i, members, N, seed, &cfg),
          "qpx_config_new");
    check(qpx_config_set(cfg, QPX_CONFIG_MAX_IN_FLIGHT_SLOTS, 16), "qpx_config_set");
    check(qpx_replica_bootstrap(cfg, 0, &r[i]), "qpx_replica_bootstrap");
    qpx_config_free(cfg); /* the replica keeps its own copy */
    bool member = false;
    check(qpx_is_member(r[i], &member), "qpx_is_member");
    assert(member);
    uint8_t idle = 1;
    check(qpx_is_idle(r[i], &idle), "qpx_is_idle initial");
    assert(idle == 0);
    uint8_t wire_id[16];
    check(qpx_wire_cluster_id(r[i], wire_id), "qpx_wire_cluster_id");
    if (i == 0) memcpy(expected_wire_id, wire_id, 16);
    assert(memcmp(wire_id, expected_wire_id, 16) == 0);
    uint64_t inc = 0;
    check(qpx_incarnation(r[i], &inc), "qpx_incarnation");
    assert(inc == 1);
    drain(r, i, 0);
  }
  qpx_packet_header bad_hdr;
  const uint8_t bogus[4] = {'B', 'A', 'D', 0};
  expect_rc(qpx_peek_header(bogus, sizeof bogus, &bad_hdr), QPX_EMPTY, "qpx_peek_header bogus");

  uint64_t now_ns = 0;
  uint64_t id;
  check(qpx_propose(r[1], now_ns, (const uint8_t *)"hello", 5, &id), "qpx_propose");
  now_ns = 1000;
  check(qpx_note_peer_rtt(r[1], now_ns, 0, 5000000), "qpx_note_peer_rtt undrained");
  drain(r, 1, now_ns);
  uint8_t large[2048];
  memset(large, 0x5A, sizeof large);
  check(qpx_propose(r[1], now_ns, large, sizeof large, &id), "qpx_propose large");
  drain(r, 1, now_ns);
  for (int round = 0; round < 10000 && net_len > 0; round++) {
    msg m = net[0];
    memmove(net, net + 1, (net_len - 1) * sizeof(msg));
    net_len--;
    check(qpx_handle_message(r[m.to], now_ns, m.data, m.len), "qpx_handle_message");
    free(m.data);
    drain(r, (int)m.to, now_ns);
  }
  for (int step = 0; step < 64; step++) {
    uint64_t min_dl = 0;
    int has_dl = 0;
    for (int i = 0; i < N; i++) {
      uint64_t dl = 0;
      int32_t rc = qpx_next_deadline(r[i], &dl);
      check(rc, "qpx_next_deadline");
      if (rc == QPX_OK && (!has_dl || dl < min_dl)) {
        min_dl = dl;
        has_dl = 1;
      }
    }
    if (!has_dl && net_len == 0) break;
    if (has_dl) {
      if (min_dl > now_ns) now_ns = min_dl;
      for (int i = 0; i < N; i++) {
        check(qpx_handle_timeout(r[i], now_ns), "qpx_handle_timeout");
        drain(r, i, now_ns);
      }
    }
    for (int round = 0; round < 10000 && net_len > 0; round++) {
      msg m = net[0];
      memmove(net, net + 1, (net_len - 1) * sizeof(msg));
      net_len--;
      check(qpx_handle_message(r[m.to], now_ns, m.data, m.len), "qpx_handle_message");
      free(m.data);
      drain(r, (int)m.to, now_ns);
    }
  }
  if (!saw_tail) {
    fprintf(stderr, "expected at least one multi-segment tail frame\n");
    return 1;
  }
  for (int i = 0; i < N; i++) {
    if (!saw_payload[i] || !saw_large[i] || committed[i] == 0) {
      fprintf(stderr, "replica %d did not commit (committed=%llu)\n", i, (unsigned long long)committed[i]);
      return 1;
    }
    uint64_t emitted = 0;
    check(qpx_emitted_index(r[i], &emitted), "qpx_emitted_index");
    assert(emitted == committed[i]);
    size_t mcount = 0;
    check(qpx_members_count(r[i], &mcount), "qpx_members_count");
    assert(mcount == N);
    qpx_member_view mv;
    check(qpx_member(r[i], 0, &mv), "qpx_member");
    assert(mv.id == 0);
    uint64_t decided;
    check(qpx_metric(r[i], QPX_METRIC_SLOTS_DECIDED, &decided), "qpx_metric");
    if (decided == 0) {
      fprintf(stderr, "replica %d reports no decided slot\n", i);
      return 1;
    }
    uint8_t idle = 0;
    check(qpx_is_idle(r[i], &idle), "qpx_is_idle settled");
    assert(idle == 1);
    uint64_t dl = 0;
    expect_rc(qpx_next_deadline(r[i], &dl), QPX_EMPTY, "qpx_next_deadline settled");
  }

  /* Snapshot capture and installation across the C boundary. */
  uint64_t snap_ci = 0;
  check(qpx_commit_index(r[0], &snap_ci), "qpx_commit_index");
  assert(snap_ci >= 1);
  uint64_t snap_emitted = 0;
  check(qpx_emitted_index(r[0], &snap_emitted), "qpx_emitted_index snap");
  assert(snap_emitted == snap_ci);

  size_t cs_len = 0;
  expect_rc(qpx_core_state(r[0], NULL, 0, &cs_len), QPX_BUFFER_TOO_SMALL, "qpx_core_state size");
  assert(cs_len > 0);
  uint8_t *cs = malloc(cs_len);
  assert(cs != NULL);
  check(qpx_core_state(r[0], cs, cs_len, &cs_len), "qpx_core_state");
  expect_rc(qpx_install_snapshot(r[0], now_ns, snap_emitted - 1, cs, cs_len),
            QPX_IGNORED, "qpx_install_snapshot stale r[0]");

  uint8_t snap_seed[32];
  for (int k = 0; k < 32; k++) snap_seed[k] = (uint8_t)(200 + k);
  qpx_config *snap_cfg = NULL;
  check(qpx_config_new((const uint8_t *)"c-smoke-cluster!", 2, members, N, snap_seed, &snap_cfg),
        "qpx_config_new snap");
  check(qpx_config_set(snap_cfg, QPX_CONFIG_MAX_IN_FLIGHT_SLOTS, 16), "qpx_config_set snap");
  qpx_replica *r_snap = NULL;
  check(qpx_replica_bootstrap(snap_cfg, now_ns, &r_snap), "qpx_replica_bootstrap snap");
  qpx_config_free(snap_cfg);
  drain(&r_snap, 0, now_ns);

  uint64_t fresh_ci = 99;
  check(qpx_commit_index(r_snap, &fresh_ci), "qpx_commit_index fresh");
  assert(fresh_ci == 0);
  bool can_install = false;
  check(qpx_can_install_snapshot(r_snap, snap_emitted - 1, cs, cs_len, &can_install),
        "qpx_can_install_snapshot before");
  assert(can_install);
  expect_rc(qpx_install_snapshot(r_snap, now_ns, snap_emitted - 1, cs, cs_len),
            QPX_OK, "qpx_install_snapshot adopt");
  drain(&r_snap, 0, now_ns);

  uint64_t installed_ci = 0;
  check(qpx_commit_index(r_snap, &installed_ci), "qpx_commit_index installed");
  assert(installed_ci == snap_emitted);
  check(qpx_can_install_snapshot(r_snap, snap_emitted - 1, cs, cs_len, &can_install),
        "qpx_can_install_snapshot stale");
  assert(!can_install);
  expect_rc(qpx_install_snapshot(r_snap, now_ns, snap_emitted - 1, cs, cs_len),
            QPX_IGNORED, "qpx_install_snapshot stale r_snap");
  check(qpx_fence(r_snap), "qpx_fence");
  drain(&r_snap, 0, now_ns);
  expect_rc(qpx_can_install_snapshot(r_snap, snap_emitted - 1, cs, cs_len, &can_install),
            QPX_ERR_FENCED, "qpx_can_install_snapshot fenced");

  for (size_t k = 0; k < net_len; k++) free(net[k].data);
  net_len = 0;
  free(cs);
  qpx_replica_free(r_snap);
  for (int i = 0; i < N; i++) {
    qpx_replica_free(r[i]);
  }
  printf("c smoke ok: all %d replicas committed\n", N);
  return 0;
}
