# Ch 9 (a footnote) — Pre-vote: whisper before you shout

*After M3 · Date: 2026-12-11*

## The result

- **A node that is cut off no longer inflates its term.** Before it starts an election it now asks "would you vote for me?" without changing anything. If it can't reach a majority, nothing happens.
  - `TestIsolatedFollowerDoesNotInflateTerm`: 3 nodes, cut one follower off for 1.5 s, then reconnect it. **Before pre-vote: its term went 1 → 6 (and 1 → 8 on another run). After: it stays at 1, and the leader is still the leader in the same term.**
  - Five small tests pin the rules of a pre-vote (see below).
- **The Docker bug from M3 is gone.**

| What I did (3 containers, Docker) | Before pre-vote | After pre-vote |
|---|---|---|
| Stop a follower, start it again | Term 17 → 22, the leader was replaced for no reason | **Term stays 1, same leader, 3 rounds out of 3** |
| Stop the leader | New leader | New leader in term 2 (still works) |
| Start the old leader again | — | Joins as a follower in term 2, no extra election |

- The whole Raft suite and the kvraft linearizability tests pass with the race detector.

---

## The problem, like I'm five

A real election starts with shouting "I'm the boss now, and it's term 7!" The term goes up **before** anyone answers, and it's saved to disk. It can never go back down.

A node alone in a room (cut off by the network, or still waiting for its network after a restart) keeps shouting into nobody: term 7, 8, 9, 10... When it can finally talk again, its huge term number reaches the real leader. Raft's rule is "anyone with a bigger term wins the argument", so the healthy leader steps down. One extra election, for nothing.

**Pre-vote** = whisper first: "If I ran for term 7, would you vote for me?" Nobody changes anything, nobody saves anything. Only if a majority whispers back "yes" does the node actually shout.

A node alone in a room gets no answers, so it never shouts, so its term never grows.

---

## The two rules

### Answering a whisper (`grantPreVote`)

| Question | If yes |
|---|---|
| Am I the leader? | No (a leader doesn't help replace itself) |
| Did I hear from a leader very recently? | No (we already have a boss) |
| Is your term newer than mine, **and** your log at least as complete as mine? | Yes, otherwise no |

And the most important rule: **change nothing.** No new term, no `votedFor`, nothing saved to disk.

```go
func (node *Node) grantPreVote(args RequestVoteArgs) bool {
	if node.role == Leader || node.heardFromLeaderRecently() {
		return false
	}
	return args.Term > node.currentTerm && node.candidateLogUpToDate(args)
}
```

The "heard from a leader recently" check is what makes the healthy cluster ignore a node that comes back: the other followers are getting heartbeats every 50 ms, so they all say no.

### Whispering (`startElection`)

It's `campaign()` (the real election) with every line that changes state removed:

| `campaign()` | `startElection()` (pre-vote) |
|---|---|
| `role = Candidate` | — |
| `currentTerm++` | — (the dangerous line) |
| `votedFor = me` | — |
| `persist()` | — |
| ask everyone for votes for `currentTerm` | ask everyone for a pre-vote for `currentTerm + 1` |
| majority → become leader | majority → **now** run `campaign()` |

```go
node.requestVotes(args, peers, func() {
	if node.role != Leader && node.currentTerm == termBefore {
		go node.campaign()
	}
})
```

Two details that matter:

- **The "has the world changed?" check.** Replies arrive late. By the time a majority says yes, maybe someone else already won an election and I'm a follower in a newer term. Then the old "yes" answers are stale and I must stay quiet.
- **`go node.campaign()`.** The callback runs while the node's lock is held, and `campaign()` takes the same lock. Calling it directly would wait for itself forever (a deadlock). `go` runs it a moment later, after the lock is released.

---

## What I changed around it

- `RequestVoteArgs` got a `PreVote bool` field. No new RPC: gob and `net/rpc` carry the new field for free, and older code just sees `false`.
- The vote-collecting loop moved out of the election into `requestVotes(args, peers, onMajority)`, so pre-vote and the real election share it.
- Each node remembers `lastLeaderContact`, set whenever a leader's AppendEntries or InstallSnapshot is accepted.
- Two older unit tests called `startElection()` and expected an immediate real election. They now call `campaign()`, because that's what they test.

---

## What surprised me

- **The fix is mostly deleting lines.** Pre-vote is the real election minus everything that changes state. Seeing the two functions side by side made it click.
- **A whisper still needs a "has anything changed?" check.** Anything asynchronous can come back to a different world than the one that asked.
- **Locks and callbacks don't mix well.** The callback runs with the lock held; anything it calls that also locks must go in a new goroutine.

---

## Glossary

| Word | Meaning |
|---|---|
| Pre-vote | A dry-run election: ask for votes for `term + 1` without changing anything |
| Term inflation | A cut-off node's term climbing on its own because every failed election adds one |
| Disruptive server | A node whose big term forces a healthy leader to step down |
| Leader contact | The last time this node accepted a message from a leader |
| Deadlock | Two pieces of code each waiting for the other forever (here: one function waiting for a lock it already holds) |
