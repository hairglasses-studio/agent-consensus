package consensus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultQuorum  = 2
	DefaultTimeout = 750 * time.Millisecond
)

type OutcomeStatus string

const (
	OutcomePending   OutcomeStatus = "pending"
	OutcomeApproved  OutcomeStatus = "approved"
	OutcomeEscalated OutcomeStatus = "escalated"
)

type Action struct {
	Kind   string            `json:"kind"`
	Target string            `json:"target"`
	Params map[string]string `json:"params,omitempty"`
}

type ProposalRequest struct {
	AgentID   string
	Action    Action
	Quorum    int
	Timeout   time.Duration
	Rationale string
}

type VoteRequest struct {
	ProposalID string
	AgentID    string
	Approve    bool
	Rationale  string
	Timeout    time.Duration
}

type Outcome struct {
	ProposalID    string        `json:"proposal_id"`
	ActionKey     string        `json:"action_key"`
	Status        OutcomeStatus `json:"status"`
	Proceed       bool          `json:"proceed"`
	LeaderAgent   string        `json:"leader_agent"`
	VoteCount     int           `json:"vote_count"`
	ApprovalCount int           `json:"approval_count"`
	Quorum        int           `json:"quorum"`
	Reason        string        `json:"reason,omitempty"`
}

type Vote struct {
	AgentID   string    `json:"agent_id"`
	Approve   bool      `json:"approve"`
	Rationale string    `json:"rationale,omitempty"`
	At        time.Time `json:"at"`
}

type Coordinator struct {
	mu          sync.Mutex
	byActionKey map[string]*proposalState
	byID        map[string]*proposalState
	bus         *Bus
	now         func() time.Time
}

type Option func(*Coordinator)

func WithClock(now func() time.Time) Option {
	return func(c *Coordinator) {
		if now != nil {
			c.now = now
		}
	}
}

type proposalState struct {
	id             string
	actionKey      string
	action         Action
	leaderAgent    string
	quorum         int
	createdAt      time.Time
	votes          map[string]Vote
	status         OutcomeStatus
	reason         string
	done           chan struct{}
	proceedClaimed bool
}

func NewCoordinator(bus *Bus, opts ...Option) *Coordinator {
	c := &Coordinator{
		byActionKey: make(map[string]*proposalState),
		byID:        make(map[string]*proposalState),
		bus:         bus,
		now:         time.Now,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *Coordinator) Propose(ctx context.Context, req ProposalRequest) (Outcome, error) {
	if err := validateProposalRequest(req); err != nil {
		return Outcome{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	quorum := req.Quorum
	if quorum <= 0 {
		quorum = DefaultQuorum
	}

	actionKey, err := req.Action.Key()
	if err != nil {
		return Outcome{}, err
	}

	var toPublish []Event
	c.mu.Lock()
	st, ok := c.byActionKey[actionKey]
	if !ok {
		st = c.openLocked(req.Action, actionKey, req.AgentID, quorum)
		toPublish = append(toPublish, c.eventLocked(VoteRequested, st, nil))
	}
	if st.status != OutcomePending {
		out := c.outcomeForLocked(st, req.AgentID)
		c.mu.Unlock()
		c.publishAll(toPublish)
		return out, nil
	}
	if c.castLocked(st, Vote{AgentID: req.AgentID, Approve: true, Rationale: req.Rationale, At: c.now().UTC()}) {
		toPublish = append(toPublish, c.eventLocked(VoteCast, st, map[string]any{
			"agent_id": req.AgentID,
			"approve":  true,
		}))
	}
	if c.resolveIfReadyLocked(st) {
		toPublish = append(toPublish, c.eventLocked(VoteResolved, st, nil))
		out := c.outcomeForLocked(st, req.AgentID)
		c.mu.Unlock()
		c.publishAll(toPublish)
		return out, nil
	}
	c.mu.Unlock()
	c.publishAll(toPublish)

	return c.await(ctx, st.id, req.AgentID, timeout)
}

func (c *Coordinator) Respond(ctx context.Context, req VoteRequest) (Outcome, error) {
	if req.ProposalID == "" {
		return Outcome{}, errors.New("consensus: proposal ID required")
	}
	if req.AgentID == "" {
		return Outcome{}, errors.New("consensus: agent ID required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}

	var toPublish []Event
	c.mu.Lock()
	st, ok := c.byID[req.ProposalID]
	if !ok {
		c.mu.Unlock()
		return Outcome{}, fmt.Errorf("consensus: proposal %q not found", req.ProposalID)
	}
	if st.status != OutcomePending {
		out := c.outcomeForLocked(st, req.AgentID)
		c.mu.Unlock()
		return out, nil
	}
	if c.castLocked(st, Vote{AgentID: req.AgentID, Approve: req.Approve, Rationale: req.Rationale, At: c.now().UTC()}) {
		toPublish = append(toPublish, c.eventLocked(VoteCast, st, map[string]any{
			"agent_id": req.AgentID,
			"approve":  req.Approve,
		}))
	}
	if c.resolveIfReadyLocked(st) {
		toPublish = append(toPublish, c.eventLocked(VoteResolved, st, nil))
		out := c.outcomeForLocked(st, req.AgentID)
		c.mu.Unlock()
		c.publishAll(toPublish)
		return out, nil
	}
	c.mu.Unlock()
	c.publishAll(toPublish)

	return c.await(ctx, req.ProposalID, req.AgentID, timeout)
}

func (c *Coordinator) Get(proposalID string) (Outcome, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.byID[proposalID]
	if !ok {
		return Outcome{}, false
	}
	return c.outcomeForLocked(st, ""), true
}

func (c *Coordinator) await(ctx context.Context, proposalID, agentID string, timeout time.Duration) (Outcome, error) {
	c.mu.Lock()
	st, ok := c.byID[proposalID]
	if !ok {
		c.mu.Unlock()
		return Outcome{}, fmt.Errorf("consensus: proposal %q not found", proposalID)
	}
	if st.status != OutcomePending {
		out := c.outcomeForLocked(st, agentID)
		c.mu.Unlock()
		return out, nil
	}
	done := st.done
	c.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return Outcome{}, ctx.Err()
	case <-done:
		c.mu.Lock()
		defer c.mu.Unlock()
		st, ok := c.byID[proposalID]
		if !ok {
			return Outcome{}, fmt.Errorf("consensus: proposal %q not found", proposalID)
		}
		return c.outcomeForLocked(st, agentID), nil
	case <-timer.C:
		var toPublish []Event
		c.mu.Lock()
		st, ok := c.byID[proposalID]
		if !ok {
			c.mu.Unlock()
			return Outcome{}, fmt.Errorf("consensus: proposal %q not found", proposalID)
		}
		if st.status == OutcomePending {
			c.resolveLocked(st, OutcomeEscalated, "quorum timeout")
			toPublish = append(toPublish, c.eventLocked(VoteResolved, st, nil))
		}
		out := c.outcomeForLocked(st, agentID)
		c.mu.Unlock()
		c.publishAll(toPublish)
		return out, nil
	}
}

func (c *Coordinator) openLocked(action Action, actionKey, leaderAgent string, quorum int) *proposalState {
	id := "vote-" + actionKey[:12]
	st := &proposalState{
		id:          id,
		actionKey:   actionKey,
		action:      action,
		leaderAgent: leaderAgent,
		quorum:      quorum,
		createdAt:   c.now().UTC(),
		votes:       make(map[string]Vote),
		status:      OutcomePending,
		done:        make(chan struct{}),
	}
	c.byActionKey[actionKey] = st
	c.byID[id] = st
	return st
}

func (c *Coordinator) castLocked(st *proposalState, vote Vote) bool {
	if vote.At.IsZero() {
		vote.At = c.now().UTC()
	}
	prev, ok := st.votes[vote.AgentID]
	if ok && prev.Approve == vote.Approve && prev.Rationale == vote.Rationale {
		return false
	}
	st.votes[vote.AgentID] = vote
	return true
}

func (c *Coordinator) resolveIfReadyLocked(st *proposalState) bool {
	if st.status != OutcomePending {
		return false
	}
	approvals := approvalCount(st.votes)
	switch {
	case approvals >= st.quorum:
		c.resolveLocked(st, OutcomeApproved, "quorum approved")
		return true
	case len(st.votes) >= st.quorum:
		c.resolveLocked(st, OutcomeEscalated, "quorum disagreed")
		return true
	default:
		return false
	}
}

func (c *Coordinator) resolveLocked(st *proposalState, status OutcomeStatus, reason string) {
	if st.status != OutcomePending {
		return
	}
	st.status = status
	st.reason = reason
	close(st.done)
}

func (c *Coordinator) outcomeForLocked(st *proposalState, agentID string) Outcome {
	approvals := approvalCount(st.votes)
	proceed := st.status == OutcomeApproved && agentID != "" && agentID == st.leaderAgent && !st.proceedClaimed
	if proceed {
		st.proceedClaimed = true
	}
	return Outcome{
		ProposalID:    st.id,
		ActionKey:     st.actionKey,
		Status:        st.status,
		Proceed:       proceed,
		LeaderAgent:   st.leaderAgent,
		VoteCount:     len(st.votes),
		ApprovalCount: approvals,
		Quorum:        st.quorum,
		Reason:        st.reason,
	}
}

func (c *Coordinator) eventLocked(typ EventType, st *proposalState, extra map[string]any) Event {
	data := map[string]any{
		"proposal_id":    st.id,
		"action_key":     st.actionKey,
		"action_kind":    st.action.Kind,
		"target":         st.action.Target,
		"leader_agent":   st.leaderAgent,
		"quorum":         st.quorum,
		"vote_count":     len(st.votes),
		"approval_count": approvalCount(st.votes),
		"status":         string(st.status),
	}
	if st.reason != "" {
		data["reason"] = st.reason
	}
	for key, value := range extra {
		data[key] = value
	}
	return Event{
		Type:      typ,
		Timestamp: c.now().UTC(),
		Data:      data,
	}
}

func (c *Coordinator) publishAll(items []Event) {
	if c.bus == nil {
		return
	}
	for _, event := range items {
		c.bus.Publish(event)
	}
}

func validateProposalRequest(req ProposalRequest) error {
	if req.AgentID == "" {
		return errors.New("consensus: agent ID required")
	}
	if req.Quorum < 0 {
		return errors.New("consensus: quorum cannot be negative")
	}
	return req.Action.Validate()
}

func (a Action) Validate() error {
	if a.Kind == "" {
		return errors.New("consensus: action kind required")
	}
	if a.Target == "" {
		return errors.New("consensus: action target required")
	}
	return nil
}

func (a Action) Key() (string, error) {
	if err := a.Validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(a)
	if err != nil {
		return "", fmt.Errorf("consensus: encode action: %w", err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func approvalCount(votes map[string]Vote) int {
	var n int
	for _, vote := range votes {
		if vote.Approve {
			n++
		}
	}
	return n
}
