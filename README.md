# agent-consensus

> **Maintenance has ended.** The source and documentation remain available for existing Go imports and reference. No further releases or fixes are planned.

[![ci](https://github.com/hairglasses-studio/agent-consensus/actions/workflows/ci.yml/badge.svg)](https://github.com/hairglasses-studio/agent-consensus/actions/workflows/ci.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/hairglasses-studio/agent-consensus.svg)](https://pkg.go.dev/github.com/hairglasses-studio/agent-consensus) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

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

## How it works

```mermaid
flowchart TD
    P["Propose(agent, Action)"] --> K["Action.Key: SHA-256 of JSON"]
    K --> L{"key already open?"}
    L -- no --> O["openLocked: caller is leader, emit VoteRequested"]
    L -- yes --> J["join existing proposal"]
    O --> V["castLocked: record approve vote"]
    J --> V
    R["Respond(proposalID, agent, approve)"] --> V
    V --> C{"resolveIfReadyLocked"}
    C -- "approvals >= quorum" --> A["approved"]
    C -- "votes >= quorum, dissent" --> E["escalated: quorum disagreed"]
    C -- "still short" --> W["await: done channel, Timeout, ctx"]
    W -- "Timeout" --> T["escalated: quorum timeout"]
    A --> X["outcomeForLocked: Proceed only for leader, once"]
```

All state lives in one `Coordinator` guarded by a single mutex
(`propose.go`). `Action.Key` validates `Kind` and `Target` and hashes the
JSON encoding with SHA-256; `encoding/json` sorts map keys, so `Params`
order does not change the key. The proposal ID is `vote-` plus the first 12
hex characters.

- `Propose` looks the key up in `byActionKey`. A miss calls `openLocked`
  (caller becomes leader, `VoteRequested` is emitted); a hit joins the open
  proposal. Either way the caller's vote is an approval.
- `Respond` records a vote by proposal ID, approve or dissent. An unknown ID
  is an error.
- `resolveIfReadyLocked` runs after every vote: approvals at or above the
  quorum approve; otherwise, once the vote count reaches the quorum, the
  proposal escalates with reason `quorum disagreed`.
- Callers still pending block in `await` on the proposal `done` channel,
  bounded by `Timeout` and the context. A timeout resolves the proposal as
  escalated (`quorum timeout`) for every waiter; a cancelled context returns
  `ctx.Err()` and leaves the proposal open.
- `outcomeForLocked` sets `Proceed` only for the leader, only when approved,
  and only on the first read (`proceedClaimed`).

Invariants the code enforces: one decision per action key; `resolveLocked`
is a no-op once a proposal has left pending, so a decision never flips;
votes are keyed by agent ID, so a repeated identical vote is not counted
twice. Failure cases handled: a silent or crashed peer (timeout escalates),
a duplicate proposer (joins instead of racing), a slow event subscriber
(`Bus.Publish` drops for that subscriber, and events are published after
the lock is released, so the coordinator never blocks on it).

## Install

```sh
go get github.com/hairglasses-studio/agent-consensus
```

## Quickstart

From a fresh clone, with Go installed:

```sh
git clone https://github.com/hairglasses-studio/agent-consensus
cd agent-consensus
go run ./example
```

Output from a real run (which agent leads varies, because the two proposer
goroutines race; exactly one outcome has `proceed=true`):

```text
outcome: leader=agent-b status=approved proceed=false votes=2/2
outcome: leader=agent-b status=approved proceed=true votes=2/2
[event] consensus.vote_resolved status=approved approvals=2/2
```

Run the checks with `./ci.sh` (`go vet ./...` and `go test -count=1 ./...`).

## Usage

```go
bus := consensus.NewBus(100)
coord := consensus.NewCoordinator(bus)
action := consensus.Action{Kind: "merge_pr", Target: "pr-42"}

type result struct {
	out consensus.Outcome
	err error
}
results := make(chan result, 2)
for _, agent := range []string{"agent-a", "agent-b"} {
	go func(id string) {
		out, err := coord.Propose(ctx, consensus.ProposalRequest{
			AgentID: id, Action: action, Quorum: 2, Timeout: time.Second,
		})
		results <- result{out, err}
	}(agent)
}

// Both agents vote on the same action. Once quorum is reached, both see
// approval, and only the elected leader sees Proceed == true.
for i := 0; i < 2; i++ {
	r := <-results
	if r.err != nil {
		fmt.Printf("proposal failed: %v\n", r.err)
		continue
	}
	fmt.Printf("status=%s proceed=%t votes=%d/%d\n",
		r.out.Status, r.out.Proceed, r.out.ApprovalCount, r.out.Quorum)
}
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
(`go run ./example`). The package also has runnable examples with checked
output in [`example_test.go`](example_test.go), which pkg.go.dev shows.

## Events

`Bus` is a minimal in-process pub/sub hub (bounded history, buffered
per-subscriber channels, drop-on-full rather than block). Three event
types are emitted: `VoteRequested` (proposal opened), `VoteCast` (an agent
voted), and `VoteResolved` (proposal left pending). `bus.go` is a single,
dependency-free file — if you already have your own event bus or
channel/callback plumbing, it's easy to fork `Coordinator`'s handful of
`bus.Publish(...)` call sites onto it instead.

## Guarantees and non-goals

Each guarantee names the test in `propose_test.go` that proves it.

- Two agents proposing the same action join one proposal with one leader,
  only the leader gets `Proceed == true`, and one `VoteResolved` event is
  emitted: `TestCoordinatorDuplicateActionElectsSingleLeader`.
- If quorum is not reached in time the proposal escalates and nobody
  proceeds: `TestCoordinatorTimeoutEscalates`.
- A dissenting vote escalates with reason `quorum disagreed`, and nobody
  proceeds: `TestCoordinatorDissentEscalates`.
- `Params` order does not change the action key:
  `TestActionKeyStableForParamOrder`.
- Non-goal: no persistence. State is in memory and is lost on restart.
- Non-goal: no agent authentication and no Byzantine fault tolerance. Any
  caller that supplies an agent ID can vote under it.

Behaviour without a dedicated test (read from the code, not proven by a test):

- A resolved action key is never reopened, so a later `Propose` of the same
  action returns the stored outcome.
- `Proceed` is granted to the leader once (`proceedClaimed`).
- The default quorum (2) and timeout (750ms).
- The `Bus`: drop-on-full for a slow subscriber and the history bound.

## Where this fits

Use it as the quorum step in front of a consequential action, such as a
merge, a deploy or a deletion that several agents could each decide to do:
agents that agree let exactly one proceed, and dissent or silence hands the
decision to a human or a policy. It pairs with
[leasequeue](https://github.com/hairglasses-studio/leasequeue) (who owns the
work, with fencing) and
[worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate)
(where each agent works), and sits beside a tool front door like
[mcp-gateway](https://github.com/hairglasses-studio/mcp-gateway) in a
larger agent harness.

## How it was built

The owner designed the package and directed AI coding agents to write most
of the code. The CI checks (gofmt, `go vet`, race-enabled tests and
`govulncheck`) gate every change. One commit in the history carries an AI
co-author trailer.

## Status

Latest release is v0.1.0. The API may change before v1.0.

## Related

Part of a set of small Go packages for running fleets of coding agents:

- [mcp-gateway](https://github.com/hairglasses-studio/mcp-gateway): JSON-RPC reverse proxy for MCP servers
- [hook-runner](https://github.com/hairglasses-studio/hook-runner): governed hook execution for agent tool use
- [agent-patterns](https://github.com/hairglasses-studio/agent-patterns): multi-agent coordination primitives
- [durable-recovery](https://github.com/hairglasses-studio/durable-recovery): crash recovery and resume for agent sessions
- [leasequeue](https://github.com/hairglasses-studio/leasequeue): crash-safe work leases with fencing tokens
- [worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate): git worktrees for parallel agents
- [agentloop](https://github.com/hairglasses-studio/agentloop): guarded control loop with budget enforcement
- [provider-quota](https://github.com/hairglasses-studio/provider-quota): LLM rate-limit headroom signal
- [provider-shim](https://github.com/hairglasses-studio/provider-shim): one interface over the Claude, Codex and Gemini CLIs
- [browserctl](https://github.com/hairglasses-studio/browserctl): Chrome DevTools Protocol reliability facade
- [syspressure](https://github.com/hairglasses-studio/syspressure): system pressure classifier

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).
