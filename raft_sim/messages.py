"""RPC messages. Replies carry `src` because the network does not tell receivers who sent what."""

from __future__ import annotations

from typing import Any, NamedTuple


class RequestVote(NamedTuple):
    term: int
    candidate_id: int
    last_log_index: int
    last_log_term: int


class RequestVoteReply(NamedTuple):
    term: int
    vote_granted: bool
    src: int


class AppendEntries(NamedTuple):
    term: int
    leader_id: int
    prev_log_index: int
    prev_log_term: int
    entries: tuple[Any, ...]
    leader_commit: int


class AppendEntriesReply(NamedTuple):
    term: int
    success: bool
    # On success: the last index known to match the leader. On failure: a hint for next_index - 1.
    index: int
    src: int
