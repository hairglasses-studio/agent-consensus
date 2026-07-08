// Command example runs two agents proposing the same action concurrently
// and shows the Coordinator electing a single leader once quorum (2 votes)
// is reached. Run it with:
//
//	go run ./example
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hairglasses-studio/agent-consensus"
)

func main() {
	bus := consensus.NewBus(50)
	coord := consensus.NewCoordinator(bus)

	// Watch resolution events as they happen.
	resolved := bus.SubscribeFiltered("watcher", consensus.VoteResolved)
	go func() {
		for ev := range resolved {
			fmt.Printf("[event] %s status=%v approvals=%v/%v\n",
				ev.Type, ev.Data["status"], ev.Data["approval_count"], ev.Data["quorum"])
		}
	}()

	action := consensus.Action{Kind: "merge_pr", Target: "pr-42"}

	results := make(chan consensus.Outcome, 2)
	for _, agent := range []string{"agent-a", "agent-b"} {
		agent := agent
		go func() {
			out, err := coord.Propose(context.Background(), consensus.ProposalRequest{
				AgentID: agent,
				Action:  action,
				Quorum:  2,
				Timeout: time.Second,
			})
			if err != nil {
				fmt.Println("propose error:", err)
				return
			}
			results <- out
		}()
	}

	for i := 0; i < 2; i++ {
		out := <-results
		fmt.Printf("outcome: leader=%s status=%s proceed=%v votes=%d/%d\n",
			out.LeaderAgent, out.Status, out.Proceed, out.ApprovalCount, out.Quorum)
	}

	time.Sleep(50 * time.Millisecond) // let the watcher goroutine print
}
