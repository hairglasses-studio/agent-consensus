# agent-consensus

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

## Install

```sh
go get github.com/hairglasses-studio/agent-consensus
```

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
(`go run ./example`).

## Events

`Bus` is a minimal in-process pub/sub hub (bounded history, buffered
per-subscriber channels, drop-on-full rather than block). Three event
types are emitted: `VoteRequested` (proposal opened), `VoteCast` (an agent
voted), and `VoteResolved` (proposal left pending). `bus.go` is a single,
dependency-free file — if you already have your own event bus or
channel/callback plumbing, it's easy to fork `Coordinator`'s handful of
`bus.Publish(...)` call sites onto it instead.

## Status

No tagged releases yet. The API may change before v1.0.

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
