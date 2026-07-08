package consensus

import (
	"context"
	"testing"
	"time"
)

func TestCoordinatorDuplicateActionElectsSingleLeader(t *testing.T) {
	bus := NewBus(20)
	coord := NewCoordinator(bus)
	action := Action{Kind: "merge_pr", Target: "pr-123"}
	requested := bus.SubscribeFiltered("test-requested", VoteRequested)

	firstCh := make(chan Outcome, 1)
	errCh := make(chan error, 1)
	go func() {
		out, err := coord.Propose(context.Background(), ProposalRequest{
			AgentID: "agent-a",
			Action:  action,
			Quorum:  2,
			Timeout: time.Second,
		})
		if err != nil {
			errCh <- err
			return
		}
		firstCh <- out
	}()

	select {
	case <-requested:
	case err := <-errCh:
		t.Fatalf("first propose failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for vote request")
	}

	second, err := coord.Propose(context.Background(), ProposalRequest{
		AgentID: "agent-b",
		Action:  action,
		Quorum:  2,
		Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("second propose: %v", err)
	}

	var first Outcome
	select {
	case first = <-firstCh:
	case err := <-errCh:
		t.Fatalf("first propose failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first outcome")
	}

	if first.Status != OutcomeApproved || second.Status != OutcomeApproved {
		t.Fatalf("statuses = %s/%s, want approved/approved", first.Status, second.Status)
	}
	if !first.Proceed {
		t.Fatalf("leader outcome should proceed: %+v", first)
	}
	if second.Proceed {
		t.Fatalf("joining duplicate action must not also proceed: %+v", second)
	}
	if first.LeaderAgent != "agent-a" || second.LeaderAgent != "agent-a" {
		t.Fatalf("leader = %q/%q, want agent-a", first.LeaderAgent, second.LeaderAgent)
	}
	if first.VoteCount != 2 || first.ApprovalCount != 2 {
		t.Fatalf("tally = votes %d approvals %d, want 2/2", first.VoteCount, first.ApprovalCount)
	}
	if got := len(bus.History(VoteResolved, 10)); got != 1 {
		t.Fatalf("resolved events = %d, want 1", got)
	}
}

func TestCoordinatorTimeoutEscalates(t *testing.T) {
	coord := NewCoordinator(NewBus(10))

	out, err := coord.Propose(context.Background(), ProposalRequest{
		AgentID: "agent-a",
		Action:  Action{Kind: "delete_repo", Target: "repo-z"},
		Quorum:  2,
		Timeout: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if out.Status != OutcomeEscalated {
		t.Fatalf("status = %s, want escalated", out.Status)
	}
	if out.Proceed {
		t.Fatalf("timeout outcome must not proceed: %+v", out)
	}
	if out.Reason != "quorum timeout" {
		t.Fatalf("reason = %q, want quorum timeout", out.Reason)
	}
}

func TestCoordinatorDissentEscalates(t *testing.T) {
	bus := NewBus(20)
	coord := NewCoordinator(bus)
	requested := bus.SubscribeFiltered("test-requested-dissent", VoteRequested)

	firstCh := make(chan Outcome, 1)
	errCh := make(chan error, 1)
	go func() {
		out, err := coord.Propose(context.Background(), ProposalRequest{
			AgentID: "agent-a",
			Action:  Action{Kind: "merge_pr", Target: "pr-456"},
			Quorum:  2,
			Timeout: time.Second,
		})
		if err != nil {
			errCh <- err
			return
		}
		firstCh <- out
	}()

	var proposalID string
	select {
	case ev := <-requested:
		proposalID, _ = ev.Data["proposal_id"].(string)
	case err := <-errCh:
		t.Fatalf("first propose failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for vote request")
	}
	if proposalID == "" {
		t.Fatal("vote request missing proposal_id")
	}

	second, err := coord.Respond(context.Background(), VoteRequest{
		ProposalID: proposalID,
		AgentID:    "agent-b",
		Approve:    false,
		Timeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("Respond: %v", err)
	}
	first := <-firstCh

	if first.Status != OutcomeEscalated || second.Status != OutcomeEscalated {
		t.Fatalf("statuses = %s/%s, want escalated/escalated", first.Status, second.Status)
	}
	if first.Proceed || second.Proceed {
		t.Fatalf("dissent outcome must not proceed: first=%+v second=%+v", first, second)
	}
	if second.Reason != "quorum disagreed" {
		t.Fatalf("reason = %q, want quorum disagreed", second.Reason)
	}
}

func TestActionKeyStableForParamOrder(t *testing.T) {
	left := Action{Kind: "merge_pr", Target: "pr-1", Params: map[string]string{"b": "2", "a": "1"}}
	right := Action{Kind: "merge_pr", Target: "pr-1", Params: map[string]string{"a": "1", "b": "2"}}

	leftKey, err := left.Key()
	if err != nil {
		t.Fatalf("left key: %v", err)
	}
	rightKey, err := right.Key()
	if err != nil {
		t.Fatalf("right key: %v", err)
	}
	if leftKey != rightKey {
		t.Fatalf("keys differ for same params: %s != %s", leftKey, rightKey)
	}
}
