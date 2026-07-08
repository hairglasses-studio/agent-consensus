# agent-consensus

A quorum-before-you-act primitive for multi-agent systems.

When several autonomous agents can each independently decide to take a
consequential action — merge a PR, delete a repo, deploy something — you
want more than "first agent to try it wins." `agent-consensus` gives you a
small `Coordinator` that agents `Propose` an `Action` to, other agents
`Respond` with votes, and the proposal resolves to **approved** (one agent
gets to proceed) or **escalated** (timeout or dissent — nobody proceeds,
a human or higher-level policy should decide) once quorum is reached.

## Why this shape

- **Content-addressed proposals.** An `Action{Kind, Target, Params}` hashes
  (SHA-256, over stable JSON) to an `ActionKey`. Two agents proposing the
  *same* action concurrently join the *same* proposal instead of racing —
  the first proposer becomes the leader and is the only one whose `Outcome`
  ever has `Proceed == true`, even if both see `Status == approved`.
- **Quorum, not majority-of-everyone.** You set `Quorum` per proposal
  (default 2). The first N approvals resolve it approved; if enough votes
  come in before quorum is reached but include a dissent, it resolves
  escalated instead of hanging forever waiting for unanimous agreement.
- **Timeouts escalate, they don't block.** If quorum isn't reached within
  `Timeout` (default 750ms), the proposal escalates with reason `"quorum
  timeout"` rather than leaving callers waiting indefinitely.
- **Observable by default.** Every request/cast/resolve transition publishes
  an `Event` on a `Bus` so you can log, dashboard, or test against the vote
  lifecycle without instrumenting `Coordinator` itself.

## Install

```sh
go get github.com/hairglasses-studio/agent-consensus
```

## Usage

```go
bus := consensus.NewBus(100)
coord := consensus.NewCoordinator(bus)

action := consensus.Action{Kind: "merge_pr", Target: "pr-42"}

// Agent A proposes.
outA, _ := coord.Propose(ctx, consensus.ProposalRequest{
	AgentID: "agent-a",
	Action:  action,
	Quorum:  2,
	Timeout: time.Second,
})

// Agent B independently proposes the *same* action — joins A's proposal.
outB, _ := coord.Propose(ctx, consensus.ProposalRequest{
	AgentID: "agent-b",
	Action:  action,
	Quorum:  2,
	Timeout: time.Second,
})

// outA.Proceed == true  (agent-a is the leader and quorum was reached)
// outB.Proceed == false (agent-b joined but does not also get to act)
```

An agent can also vote against a proposal it didn't originate:

```go
out, _ := coord.Respond(ctx, consensus.VoteRequest{
	ProposalID: proposalID, // from an Event's Data["proposal_id"]
	AgentID:    "agent-b",
	Approve:    false,
	Timeout:    time.Second,
})
// out.Status == consensus.OutcomeEscalated, Reason == "quorum disagreed"
```

See [`example/main.go`](example/main.go) for a runnable end-to-end demo
(`go run ./example`).

## Events

`Bus` is a minimal in-process pub/sub hub (bounded history, buffered
per-subscriber channels, drop-on-full rather than block). Three event
types are emitted: `VoteRequested` (proposal opened), `VoteCast` (an agent
voted), and `VoteResolved` (proposal left pending). `bus.go` is a single,
dependency-free file — if you already have your own event bus or
channel/callback plumbing, it's easy to fork `Coordinator`'s handful of
`bus.Publish(...)` call sites onto it instead.

## License

MIT — see [LICENSE](LICENSE).
