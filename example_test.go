package consensus_test

import (
	"context"
	"fmt"
	"time"

	consensus "github.com/hairglasses-studio/agent-consensus"
)

// Two agents propose the same action. The first becomes the leader and the
// second joins its proposal. Once two approvals arrive the proposal is
// approved, and only the leader is told to proceed.
func ExampleCoordinator_Propose() {
	bus := consensus.NewBus(50)
	coord := consensus.NewCoordinator(bus)
	requested := bus.SubscribeFiltered("example", consensus.VoteRequested)
	action := consensus.Action{Kind: "merge_pr", Target: "pr-42"}

	leader := make(chan consensus.Outcome, 1)
	go func() {
		out, _ := coord.Propose(context.Background(), consensus.ProposalRequest{
			AgentID: "agent-a", Action: action, Quorum: 2, Timeout: 5 * time.Second,
		})
		leader <- out
	}()

	// Wait until agent-a has opened the proposal, so it is the leader.
	<-requested

	joined, _ := coord.Propose(context.Background(), consensus.ProposalRequest{
		AgentID: "agent-b", Action: action, Quorum: 2, Timeout: 5 * time.Second,
	})
	first := <-leader

	fmt.Printf("agent-a: status=%s proceed=%t votes=%d/%d\n",
		first.Status, first.Proceed, first.ApprovalCount, first.Quorum)
	fmt.Printf("agent-b: status=%s proceed=%t leader=%s\n",
		joined.Status, joined.Proceed, joined.LeaderAgent)
	// Output:
	// agent-a: status=approved proceed=true votes=2/2
	// agent-b: status=approved proceed=false leader=agent-a
}

// A dissenting vote escalates the proposal instead of approving it, and
// nobody proceeds.
func ExampleCoordinator_Respond() {
	bus := consensus.NewBus(50)
	coord := consensus.NewCoordinator(bus)
	requested := bus.SubscribeFiltered("example", consensus.VoteRequested)

	done := make(chan consensus.Outcome, 1)
	go func() {
		out, _ := coord.Propose(context.Background(), consensus.ProposalRequest{
			AgentID: "agent-a",
			Action:  consensus.Action{Kind: "delete_repo", Target: "repo-z"},
			Quorum:  2,
			Timeout: 5 * time.Second,
		})
		done <- out
	}()

	ev := <-requested
	proposalID, _ := ev.Data["proposal_id"].(string)

	out, _ := coord.Respond(context.Background(), consensus.VoteRequest{
		ProposalID: proposalID, AgentID: "agent-b", Approve: false,
	})
	proposer := <-done

	fmt.Printf("status=%s reason=%q proceed=%t\n", out.Status, out.Reason, out.Proceed)
	fmt.Printf("proposer proceed=%t\n", proposer.Proceed)
	// Output:
	// status=escalated reason="quorum disagreed" proceed=false
	// proposer proceed=false
}
