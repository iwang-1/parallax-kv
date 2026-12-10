package raft

type progress struct {
	Match uint64
	Next  uint64
}

func (pr *progress) maybeUpdate(n uint64) bool {
	updated := false
	if pr.Match < n {
		pr.Match = n
		updated = true
	}
	if pr.Next < n+1 {
		pr.Next = n + 1
	}
	return updated
}

func (pr *progress) maybeDecrTo(rejected, hint uint64) bool {
	if pr.Next-1 != rejected {
		// Stale out-of-order rejection; ignore.
		return false
	}
	pr.Next = hint + 1
	if pr.Next < 1 {
		pr.Next = 1
	}
	return true
}
