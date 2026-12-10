package sim

import "container/heap"

type event struct {
	at   VirtualTime
	seq  uint64
	kind string // trace label, e.g. "tick", "deliver", "client"
	node uint64 // node the event pertains to (0 if none)
	// Detail is a canonical rendering of the event payload, recorded into the trace.
	detail string
	// Action performs the event's effect.
	action func()
}

type eventQueue struct {
	items []*event
}

func (q *eventQueue) Len() int { return len(q.items) }

func (q *eventQueue) Less(i, j int) bool {
	a, b := q.items[i], q.items[j]
	if a.at != b.at {
		return a.at < b.at
	}
	return a.seq < b.seq
}

func (q *eventQueue) Swap(i, j int) { q.items[i], q.items[j] = q.items[j], q.items[i] }

func (q *eventQueue) Push(x any) { q.items = append(q.items, x.(*event)) }

func (q *eventQueue) Pop() any {
	old := q.items
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	q.items = old[:n-1]
	return it
}

func (q *eventQueue) push(e *event) { heap.Push(q, e) }

func (q *eventQueue) pop() *event {
	if len(q.items) == 0 {
		return nil
	}
	return heap.Pop(q).(*event)
}

func (q *eventQueue) peek() *event {
	if len(q.items) == 0 {
		return nil
	}
	return q.items[0]
}
