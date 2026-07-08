package consensus

import (
	"sync"
	"time"
)

// EventType categorizes notifications emitted by a Coordinator as proposals
// move through the quorum lifecycle.
type EventType string

const (
	// VoteRequested fires once, when a new proposal is opened and peers are
	// asked to vote.
	VoteRequested EventType = "consensus.vote_requested"
	// VoteCast fires each time an agent (including the proposer) casts or
	// changes a vote on an open proposal.
	VoteCast EventType = "consensus.vote_cast"
	// VoteResolved fires once, when a proposal transitions out of pending
	// (approved, escalated by dissent, or escalated by timeout).
	VoteResolved EventType = "consensus.vote_resolved"
)

// Event is a single pub/sub notification emitted by a Coordinator. Data
// carries the same fields Coordinator would otherwise log or persist:
// proposal_id, action_key, action_kind, target, leader_agent, quorum,
// vote_count, approval_count, status, and (when applicable) agent_id,
// approve, and reason.
type Event struct {
	Type      EventType
	Timestamp time.Time
	Data      map[string]any
}

// Bus is a minimal in-process publish/subscribe hub with bounded history.
// It exists so a Coordinator can be observed (dashboards, logging, tests)
// without pulling in a full event-sourcing/transport stack — inline this
// type or swap it for your own channel/callback plumbing if you already
// have one.
type Bus struct {
	mu         sync.RWMutex
	subs       map[string]subscriber
	history    []Event
	maxHistory int
}

type subscriber struct {
	ch    chan Event
	types map[EventType]struct{} // nil/empty means "all types"
}

// NewBus creates a Bus that retains up to maxHistory events (default 256 if
// maxHistory <= 0).
func NewBus(maxHistory int) *Bus {
	if maxHistory <= 0 {
		maxHistory = 256
	}
	return &Bus{
		subs:       make(map[string]subscriber),
		maxHistory: maxHistory,
	}
}

// Publish fans an event out to every subscriber whose filter accepts it and
// appends it to history. Publish never blocks on a slow subscriber: each
// subscriber channel is buffered (see SubscribeFiltered) and a full channel
// silently drops the event for that subscriber rather than stalling the
// Coordinator.
func (b *Bus) Publish(e Event) {
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	}

	b.mu.Lock()
	b.history = append(b.history, e)
	if over := len(b.history) - b.maxHistory; over > 0 {
		b.history = b.history[over:]
	}
	subs := make([]subscriber, 0, len(b.subs))
	for _, s := range b.subs {
		subs = append(subs, s)
	}
	b.mu.Unlock()

	for _, s := range subs {
		if !s.accepts(e.Type) {
			continue
		}
		select {
		case s.ch <- e:
		default:
			// Drop rather than block; subscribers that need every event
			// should read with a large enough buffer or their own worker.
		}
	}
}

// Subscribe registers a subscriber that receives every event type. The
// returned channel is buffered (capacity 32) and is never closed by the
// Bus; callers that need cleanup should track the id and call Unsubscribe.
func (b *Bus) Subscribe(id string) <-chan Event {
	return b.subscribe(id, nil)
}

// SubscribeFiltered registers a subscriber that only receives the given
// event types. Passing no types is equivalent to Subscribe (receive all).
func (b *Bus) SubscribeFiltered(id string, types ...EventType) <-chan Event {
	var filter map[EventType]struct{}
	if len(types) > 0 {
		filter = make(map[EventType]struct{}, len(types))
		for _, t := range types {
			filter[t] = struct{}{}
		}
	}
	return b.subscribe(id, filter)
}

func (b *Bus) subscribe(id string, filter map[EventType]struct{}) <-chan Event {
	ch := make(chan Event, 32)
	b.mu.Lock()
	b.subs[id] = subscriber{ch: ch, types: filter}
	b.mu.Unlock()
	return ch
}

// Unsubscribe removes a subscriber registered under id. It does not close
// the channel, so any in-flight reader can drain it safely.
func (b *Bus) Unsubscribe(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.subs, id)
}

// History returns up to limit most-recent events matching filter (in
// chronological order). Pass an empty filter to return events of any type.
func (b *Bus) History(filter EventType, limit int) []Event {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var matched []Event
	for _, e := range b.history {
		if filter != "" && e.Type != filter {
			continue
		}
		matched = append(matched, e)
	}
	if limit > 0 && len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	return matched
}

func (s subscriber) accepts(t EventType) bool {
	if len(s.types) == 0 {
		return true
	}
	_, ok := s.types[t]
	return ok
}
