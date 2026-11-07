"""A Raft node: leader election, log replication and commitment (Raft paper, section 5)."""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING, Any, Iterable, NamedTuple

from .messages import AppendEntries, AppendEntriesReply, RequestVote, RequestVoteReply

if TYPE_CHECKING:
    from .sim import Simulator, Timer


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class Entry(NamedTuple):
    term: int
    command: Any  # None marks the no-op a new leader appends


class RaftNode:
    def __init__(self, node_id: int, cluster: Iterable[int], sim: Simulator) -> None:
        self.id = node_id
        self.peers = [p for p in cluster if p != node_id]
        self.sim = sim
        self.alive = True
        # Persistent state: survives crashes.
        self.current_term = 0
        self.voted_for: int | None = None
        self.log: list[Entry] = []
        self._reset_volatile()

    def _reset_volatile(self) -> None:
        self.role = Role.FOLLOWER
        self.leader_id: int | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.applied: list[Any] = []
        self.votes: set[int] = set()
        self.next_index: dict[int, int] = {}
        self.match_index: dict[int, int] = {}
        self._election_timer: Timer | None = None
        self._heartbeat_timer: Timer | None = None

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    # -- lifecycle ----------------------------------------------------------

    def start(self) -> None:
        self._reset_election_timer()

    def crash(self) -> None:
        self.alive = False
        self._cancel_timers()

    def restart(self) -> None:
        self.alive = True
        self._reset_volatile()
        self.start()

    def _cancel_timers(self) -> None:
        for timer in (self._election_timer, self._heartbeat_timer):
            if timer:
                timer.cancel()
        self._election_timer = self._heartbeat_timer = None

    # -- log helpers --------------------------------------------------------

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def term_at(self, index: int) -> int:
        return self.log[index - 1].term if index > 0 else 0

    def _log_up_to_date(self, last_term: int, last_index: int) -> bool:
        return (last_term, last_index) >= (self.last_log_term, self.last_log_index)

    # -- elections ----------------------------------------------------------

    def _reset_election_timer(self) -> None:
        if self._election_timer:
            self._election_timer.cancel()
        lo, hi = self.sim.cfg.election_timeout
        self._election_timer = self.sim.schedule(self.sim.rng.uniform(lo, hi), self._on_election_timeout)

    def _on_election_timeout(self) -> None:
        if not self.alive or self.role is Role.LEADER:
            return
        self.current_term += 1
        self.role = Role.CANDIDATE
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self.sim.record("election", node=self.id, term=self.current_term)
        self._reset_election_timer()
        req = RequestVote(self.current_term, self.id, self.last_log_index, self.last_log_term)
        for p in self.peers:
            self.sim.send(self.id, p, req)
        self._maybe_win()

    def _on_request_vote(self, m: RequestVote) -> None:
        grant = (
            m.term == self.current_term
            and self.voted_for in (None, m.candidate_id)
            and self._log_up_to_date(m.last_log_term, m.last_log_index)
        )
        if grant:
            self.voted_for = m.candidate_id
            self._reset_election_timer()
        self.sim.send(self.id, m.candidate_id, RequestVoteReply(self.current_term, grant, self.id))

    def _on_request_vote_reply(self, m: RequestVoteReply) -> None:
        if self.role is Role.CANDIDATE and m.term == self.current_term and m.vote_granted:
            self.votes.add(m.src)
            self._maybe_win()

    def _maybe_win(self) -> None:
        if self.role is Role.CANDIDATE and len(self.votes) >= self.majority:
            self._become_leader()

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.id
        if self._election_timer:
            self._election_timer.cancel()
            self._election_timer = None
        self.next_index = {p: self.last_log_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.sim.on_leader(self)
        # A no-op in the new term lets earlier-term entries commit (section 5.4.2).
        self.log.append(Entry(self.current_term, None))
        self._advance_commit()
        self._heartbeat()

    def _step_down(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        if self.role is Role.LEADER:
            if self._heartbeat_timer:
                self._heartbeat_timer.cancel()
                self._heartbeat_timer = None
            self._reset_election_timer()
        self.role = Role.FOLLOWER

    # -- replication --------------------------------------------------------

    def client_submit(self, command: Any) -> bool:
        if self.role is not Role.LEADER:
            return False
        self.log.append(Entry(self.current_term, command))
        self._advance_commit()  # a one-node cluster commits immediately
        return True

    def _heartbeat(self) -> None:
        if not self.alive or self.role is not Role.LEADER:
            return
        for p in self.peers:
            self._send_append(p)
        self._heartbeat_timer = self.sim.schedule(self.sim.cfg.heartbeat, self._heartbeat)

    def _send_append(self, peer: int) -> None:
        prev = self.next_index[peer] - 1
        entries = tuple(self.log[prev : prev + self.sim.cfg.max_batch])
        msg = AppendEntries(self.current_term, self.id, prev, self.term_at(prev), entries, self.commit_index)
        self.sim.send(self.id, peer, msg)

    def _on_append_entries(self, m: AppendEntries) -> None:
        if m.term < self.current_term:
            self.sim.send(self.id, m.leader_id, AppendEntriesReply(self.current_term, False, 0, self.id))
            return
        if self.role is not Role.FOLLOWER:
            self._step_down(m.term)
        self.leader_id = m.leader_id
        self._reset_election_timer()

        prev = m.prev_log_index
        if prev > self.last_log_index or self.term_at(prev) != m.prev_log_term:
            # Hint lets the leader skip a whole conflicting term in one round trip.
            if prev > self.last_log_index:
                hint = self.last_log_index
            else:
                hint = prev - 1
                conflict_term = self.term_at(prev)
                while hint > 0 and self.term_at(hint) == conflict_term:
                    hint -= 1
            self.sim.send(self.id, m.leader_id, AppendEntriesReply(self.current_term, False, hint, self.id))
            return

        # Truncate only on a real conflict: a stale, reordered request must not erase newer entries.
        index = prev
        for entry in m.entries:
            index += 1
            if index <= self.last_log_index:
                if self.log[index - 1].term == entry.term:
                    continue
                del self.log[index - 1 :]
            self.log.append(entry)

        match = prev + len(m.entries)
        if m.leader_commit > self.commit_index:
            self.commit_index = max(self.commit_index, min(m.leader_commit, match))
            self._apply()
        self.sim.send(self.id, m.leader_id, AppendEntriesReply(self.current_term, True, match, self.id))

    def _on_append_entries_reply(self, m: AppendEntriesReply) -> None:
        if self.role is not Role.LEADER or m.term != self.current_term:
            return
        peer = m.src
        if m.success:
            self.match_index[peer] = max(self.match_index[peer], m.index)
            self.next_index[peer] = max(self.next_index[peer], m.index + 1)
            self._advance_commit()
            if self.next_index[peer] <= self.last_log_index:
                self._send_append(peer)  # still behind: keep streaming instead of waiting a heartbeat
        else:
            self.next_index[peer] = max(self.match_index[peer] + 1, min(self.next_index[peer] - 1, m.index + 1))
            self._send_append(peer)

    def _advance_commit(self) -> None:
        # Only entries from the current term are committed by counting replicas (section 5.4.2).
        for n in range(self.last_log_index, self.commit_index, -1):
            if self.term_at(n) != self.current_term:
                break
            if 1 + sum(1 for p in self.peers if self.match_index[p] >= n) >= self.majority:
                self.commit_index = n
                self.sim.on_commit(self, n)
                self._apply()
                break

    def _apply(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.log[self.last_applied - 1].command
            if command is not None:
                self.applied.append(command)
            self.sim.on_apply(self, self.last_applied)

    # -- dispatch -----------------------------------------------------------

    def receive(self, m: Any) -> None:
        if not self.alive:
            return
        if m.term > self.current_term:
            self._step_down(m.term)
        if isinstance(m, AppendEntries):
            self._on_append_entries(m)
        elif isinstance(m, AppendEntriesReply):
            self._on_append_entries_reply(m)
        elif isinstance(m, RequestVote):
            self._on_request_vote(m)
        elif isinstance(m, RequestVoteReply):
            self._on_request_vote_reply(m)
        else:
            raise TypeError(f"unknown message {m!r}")
