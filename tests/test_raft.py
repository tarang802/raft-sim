import pytest

from raft_sim import Chaos, Config, Entry, InvariantViolation, RaftNode, Role, Simulator, Workload


def leaders(sim):
    return [n for n in sim.nodes if n.alive and n.role is Role.LEADER]


def wait_for_leader(sim, limit=3000.0):
    deadline = sim.now + limit
    while sim.now < deadline:
        sim.run_for(10)
        if leader := sim.leader():
            return leader
    raise AssertionError("no leader elected")


def submit_and_settle(sim, commands, settle=500.0):
    for c in commands:
        assert sim.submit(c), f"no leader accepted {c}"
    sim.run_for(settle)


# -- basic behaviour ---------------------------------------------------------


def test_elects_exactly_one_leader():
    sim = Simulator(seed=3)
    leader = wait_for_leader(sim)
    sim.run_for(2000)
    assert leaders(sim) == [leader]
    assert all(n.leader_id == leader.id for n in sim.nodes)


def test_replicates_commands_to_every_node():
    sim = Simulator(seed=1)
    wait_for_leader(sim)
    submit_and_settle(sim, ["x", "y", "z"])
    for node in sim.nodes:
        assert node.applied == ["x", "y", "z"]


@pytest.mark.parametrize("size", [1, 2, 3, 7])
def test_other_cluster_sizes(size):
    sim = Simulator(Config(nodes=size), seed=5)
    wait_for_leader(sim)
    submit_and_settle(sim, ["a", "b"])
    assert all(n.applied == ["a", "b"] for n in sim.nodes)


def test_same_seed_same_history():
    def history(seed):
        sim = Simulator(Config(drop_rate=0.1, duplicate_rate=0.05), seed=seed)
        Workload(until=3000).install(sim)
        Chaos(until=2000).install(sim)
        sim.run(3000)
        return [(e.time, e.kind, e.data) for e in sim.events], [n.log for n in sim.nodes]

    assert history(42) == history(42)
    assert history(42) != history(43)


# -- faults ------------------------------------------------------------------


def test_leader_crash_elects_new_leader_that_keeps_committed_entries():
    sim = Simulator(seed=2)
    old = wait_for_leader(sim)
    submit_and_settle(sim, ["a", "b"])
    sim.crash(old.id)
    new = wait_for_leader(sim)
    assert new.id != old.id and new.current_term > old.current_term
    submit_and_settle(sim, ["c"])
    sim.restart(old.id)
    sim.run_for(1000)
    assert all(n.applied == ["a", "b", "c"] for n in sim.nodes)


def test_minority_leader_cannot_commit_and_its_entries_are_discarded():
    sim = Simulator(seed=4)
    old = wait_for_leader(sim)
    submit_and_settle(sim, ["kept"])
    others = [n.id for n in sim.nodes if n.id != old.id]
    sim.partition([old.id, others[0]], others[1:])

    assert sim.submit("lost", via=old.id)  # it still believes it leads
    sim.run_for(1000)
    assert old.commit_index < old.last_log_index
    assert "lost" not in old.applied

    new = sim.leader()
    assert new is not None and new.id in others[1:]
    submit_and_settle(sim, ["won"])

    sim.heal()
    sim.run_for(1000)
    assert old.role is Role.FOLLOWER
    assert all(n.applied == ["kept", "won"] for n in sim.nodes)
    assert all(Entry(old.current_term, "lost") not in n.log for n in sim.nodes)


def test_lossy_network_still_converges():
    sim = Simulator(Config(drop_rate=0.3, duplicate_rate=0.1), seed=7)
    wait_for_leader(sim, limit=10000)
    for c in ["a", "b", "c"]:
        while not sim.submit(c):
            sim.run_for(50)
    sim.run_for(5000)
    assert all(n.applied == ["a", "b", "c"] for n in sim.nodes)


@pytest.mark.parametrize("seed", range(150))
def test_chaos_is_safe_and_recovers(seed):
    sim = Simulator(Config(drop_rate=0.05, duplicate_rate=0.02), seed=seed)
    Workload(until=4000).install(sim)
    Chaos(until=3500).install(sim)
    sim.run(4000)  # any safety violation raises here

    # Chaos ends at 3500ms with every node restarted and the network healed.
    wait_for_leader(sim)
    for c in ["after-1", "after-2"]:
        while not sim.submit(c):
            sim.run_for(50)
    sim.run_for(2000)
    first = sim.nodes[0].applied
    assert first[-2:] == ["after-1", "after-2"]
    assert all(n.applied == first for n in sim.nodes)


# -- the checker catches real bugs -------------------------------------------


def fuzz_until_violation(seeds=50):
    for seed in range(seeds):
        sim = Simulator(Config(drop_rate=0.05, duplicate_rate=0.02), seed=seed)
        Workload(until=5000).install(sim)
        Chaos(until=3500).install(sim)
        try:
            sim.run(5000)
        except InvariantViolation as v:
            return v
    return None


def test_catches_votes_for_out_of_date_candidates(monkeypatch):
    monkeypatch.setattr(RaftNode, "_log_up_to_date", lambda self, term, index: True)
    v = fuzz_until_violation()
    assert v is not None and v.invariant == "leader completeness"


def test_catches_voting_twice_in_a_term(monkeypatch):
    original = RaftNode._on_request_vote

    def forgetful(self, m):
        self.voted_for = None
        original(self, m)

    monkeypatch.setattr(RaftNode, "_on_request_vote", forgetful)
    v = fuzz_until_violation()
    assert v is not None and v.invariant == "election safety"


def commit_by_count_in_any_term(self):
    """The bug from Figure 8 of the Raft paper: counting replicas of an old-term entry."""
    for n in range(self.last_log_index, self.commit_index, -1):
        if 1 + sum(1 for p in self.peers if self.match_index[p] >= n) >= self.majority:
            self.commit_index = n
            self.sim.on_commit(self, n)
            self._apply()
            break


def run_figure_8(seed):
    """Replay Figure 8: a leader re-replicates an old-term entry, then crashes before its own term spreads.

    Node ids 0-4 stand for S1-S5. Starting state, as in figure 8(c): S1 leads term 4 and holds
    (2, b), which only S2 shares; S5 holds a conflicting (3, c) from its brief term-3 leadership.
    """
    sim = Simulator(Config(max_batch=1), seed=seed)
    a, b, c = Entry(1, "a"), Entry(2, "b"), Entry(3, "c")
    s1, s2, s3, s4, s5 = sim.nodes
    for node, term, log in [(s1, 4, [a, b]), (s2, 2, [a, b]), (s3, 3, [a]), (s4, 3, [a]), (s5, 3, [a, c])]:
        node.current_term, node.log = term, list(log)
    sim.crash(s5.id)
    sim.partition([s1.id, s2.id, s3.id], [s4.id, s5.id])
    s1.role = Role.CANDIDATE
    s1._become_leader()

    # (c) S1 replicates (2, b) to S3. Crash it the moment it believes anything past index 1 is committed.
    while s1.commit_index < 2 and sim.step():
        pass
    # The partition also drops whatever S1 still had in flight, as if it died mid-send.
    sim.crash(s1.id)
    sim.crash(s2.id)
    sim.partition([s1.id, s2.id], [s3.id, s4.id, s5.id])
    # (d) S5 comes back. If (2, b) really was committed, S5 must not be able to win and overwrite it.
    sim.restart(s5.id)
    sim.run_for(3000)


def test_figure_8_is_safe():
    for seed in range(20):
        run_figure_8(seed)


def test_catches_figure_8_commit_bug(monkeypatch):
    monkeypatch.setattr(RaftNode, "_advance_commit", commit_by_count_in_any_term)
    with pytest.raises(InvariantViolation) as exc:
        run_figure_8(seed=0)
    assert exc.value.invariant == "leader completeness"
