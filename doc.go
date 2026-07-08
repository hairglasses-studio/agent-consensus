// Package consensus implements a quorum-before-you-act primitive for
// multi-agent systems: agents Propose an Action, other agents Respond with
// votes, and the Coordinator resolves the proposal to approved (proceed) or
// escalated (timeout or dissent) once quorum is reached. See propose.go for
// the full API and bus.go for the pub/sub event hub used to observe state
// transitions.
package consensus
