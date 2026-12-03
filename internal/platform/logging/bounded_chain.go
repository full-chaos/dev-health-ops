package logging

import "reflect"

// An error chain is walked with a bound and under recover (CHAOS-7933): an error whose Unwrap returns itself (or a cycle) would
// make errors.Is / errors.As / a plain unwrap loop never return, and an Unwrap, Is or SQLState method on a typed nil receiver
// panics. The classifiers of this package see the chain only through boundedChain and the direct-comparison helpers below, so a
// hostile error cannot stall or crash a log call.
const (
	maxChainDepth = 32
	maxChainNodes = 64
	// retryChainNodes widens the walk of RetryableTransport only: a join of many ordinary errors must not push a real dial out of it.
	retryChainNodes = 1024
	// maxTimeoutHops bounds the stdlib Timeout delegation followed by safeTimeout, whose cycle check is by identity.
	maxTimeoutHops = 1 << 16
)

// boundedChain is chain with a guard of its own; a classifier that calls more than one method of the guard shares one.
func boundedChain(err error) []error { return newGuard().chain(err) }

// chain lists the errors reachable from err by Unwrap (single or multiple), outermost first, at most maxChainNodes of them,
// each at most once; a panicking, blocking or skipped Unwrap ends that branch.
func (g *guard) chain(err error) []error { return g.chainTo(err, maxChainDepth) }

// chainTo is chain with its own depth bound: ErrorAs reaches as deep as the node bound, every classifier keeps maxChainDepth.
func (g *guard) chainTo(err error, depthBound int) []error {
	return g.chainBounds(err, depthBound, maxChainNodes)
}

// chainBounds is chain with its own depth and node bounds.
func (g *guard) chainBounds(err error, depthBound, nodeBound int) []error {
	chain, _ := g.walk(err, depthBound, nodeBound)
	return chain
}

// walk is the walk of chainBounds; truncated is true when a bound or a panicking, blocking or skipped Unwrap left an error of the
// tree out of the chain.
func (g *guard) walk(err error, depthBound, nodeBound int) (chain []error, truncated bool) {
	if err == nil {
		return nil, false
	}
	chain = make([]error, 0, 8)
	// The queue holds the child lists as the errors returned them, not a copy of every child: a join of a million errors costs
	// one list, and the walk stops at nodeBound whatever the width.
	type group struct {
		errs  []error
		depth int
	}
	groups := []group{{[]error{err}, 0}}
	next := 0
	for ; next < len(groups) && len(chain) < nodeBound; next++ {
		current := groups[next]
		for _, candidate := range current.errs {
			if candidate == nil || seen(chain, candidate) {
				continue
			}
			if len(chain) >= nodeBound {
				return chain, true
			}
			if current.depth > depthBound {
				truncated = true
				continue
			}
			chain = append(chain, candidate)
			children := g.unwrapped(candidate)
			if len(children) > 0 {
				groups = append(groups, group{children, current.depth + 1})
			} else if !g.isLeaf(candidate) {
				truncated = true
			}
		}
	}
	for ; next < len(groups); next++ {
		for _, candidate := range groups[next].errs {
			if candidate != nil && !seen(chain, candidate) {
				return chain, true
			}
		}
	}
	return chain, truncated
}

// seen reports whether err is already in chain, comparing by identity where the dynamic type is comparable (a panic on an
// uncomparable one counts as not seen: the node bound still stops the walk).
func seen(chain []error, err error) (found bool) {
	defer func() {
		if recover() != nil {
			found = false
		}
	}()
	for _, existing := range chain {
		if existing == err {
			return true
		}
	}
	return false
}

// unwrapped calls err's Unwrap method (either form) under recover and the guard.
func (g *guard) unwrapped(err error) []error {
	switch err.(type) {
	case interface{ Unwrap() error }, interface{ Unwrap() []error }:
		return guarded(g, err, func() []error { return unwrappedNow(err) })
	}
	return nil
}

func unwrappedNow(err error) (next []error) {
	defer func() {
		if recover() != nil {
			next = nil
		}
	}()
	switch typed := err.(type) {
	case interface{ Unwrap() error }:
		if inner := typed.Unwrap(); inner != nil {
			return []error{inner}
		}
	case interface{ Unwrap() []error }:
		return typed.Unwrap()
	}
	return nil
}

func chainIs(chain []error, target error) bool { return newGuard().chainIs(chain, target) }

// chainIs is errors.Is over a bounded chain: each element is compared directly and through its own Is method, never through
// its Unwrap.
func (g *guard) chainIs(chain []error, target error) bool {
	for _, err := range chain {
		if g.directIs(err, target) {
			return true
		}
	}
	return false
}

func (g *guard) directIs(err, target error) (matched bool) {
	defer func() {
		if recover() != nil {
			matched = false
		}
	}()
	if err == target {
		return true
	}
	if _, ok := err.(interface{ Is(error) bool }); ok {
		return guarded(g, err, func() bool { return err.(interface{ Is(error) bool }).Is(target) })
	}
	return false
}

// chainAs is errors.As over a bounded chain: target is a non-nil pointer to an interface or to a type implementing error; the
// first element assignable to it is stored. An As method gets a private pointer, copied to target only on a match in time: a
// call abandoned at the deadline must not write into the caller's variable later.
func (g *guard) chainAs(chain []error, target any) bool {
	value := reflect.ValueOf(target)
	if value.Kind() != reflect.Pointer || value.IsNil() {
		return false
	}
	want := value.Type().Elem()
	for _, err := range chain {
		if reflect.TypeOf(err).AssignableTo(want) {
			value.Elem().Set(reflect.ValueOf(err))
			return true
		}
		if _, ok := err.(interface{ As(any) bool }); ok {
			private := reflect.New(want)
			if g.callAs(err, private.Interface()) {
				value.Elem().Set(private.Elem())
				return true
			}
		}
	}
	return false
}

// callAs calls err's As method with target, which the caller owns alone.
func (g *guard) callAs(err error, target any) bool {
	if _, ok := err.(interface{ As(any) bool }); !ok {
		return false
	}
	return guarded(g, err, func() bool { return err.(interface{ As(any) bool }).As(target) })
}

// safeSQLState reads a SQLSTATE under recover.
func safeSQLState(state sqlStater) (code string) {
	defer func() {
		if recover() != nil {
			code = ""
		}
	}()
	return state.SQLState()
}

// innermost is the last element of the first chain of single Unwraps: the Go type that names the failure.
func (g *guard) innermost(err error) error {
	for depth := 0; depth < maxChainDepth; depth++ {
		next := g.unwrappedOne(err)
		if next == nil {
			break
		}
		err = next
	}
	return err
}

func (g *guard) unwrappedOne(err error) error {
	if _, ok := err.(interface{ Unwrap() error }); !ok {
		return nil
	}
	return guarded(g, err, func() error { return unwrappedOneNow(err) })
}

func unwrappedOneNow(err error) (next error) {
	defer func() {
		if recover() != nil {
			next = nil
		}
	}()
	if typed, ok := err.(interface{ Unwrap() error }); ok {
		return typed.Unwrap()
	}
	return nil
}

// isLeaf reports whether err unwraps to nothing in either form: its Unwrap() error answers nil (or it has none) and its
// Unwrap() []error holds no non-nil element (or it has none). errors.Unwrap alone answers nil for every multi-error
// (errors.Join, fmt.Errorf with two %w), so it cannot decide this. A panicking Unwrap is not a leaf (CHAOS-8127 r2).
func (g *guard) isLeaf(err error) bool {
	switch err.(type) {
	case interface{ Unwrap() error }, interface{ Unwrap() []error }:
		return guarded(g, err, func() bool { return isLeafNow(err) })
	}
	return true
}

func isLeafNow(err error) (leaf bool) {
	defer func() {
		if recover() != nil {
			leaf = false
		}
	}()
	if single, ok := err.(interface{ Unwrap() error }); ok && single.Unwrap() != nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, inner := range multi.Unwrap() {
			if inner != nil {
				return false
			}
		}
	}
	return true
}

// ErrorLeaves lists the leaves (isLeaf) of the bounded chain of err, outermost first. A join of several errors has one leaf for each.
// complete is false when a bound or a panicking Unwrap left part of the tree out: the leaves are then not all of them.
func ErrorLeaves(err error) (leaves []error, complete bool) {
	g := newGuard()
	chain, truncated := g.walk(err, maxChainDepth, maxChainNodes)
	for _, node := range chain {
		if g.isLeaf(node) {
			leaves = append(leaves, node)
		}
	}
	return leaves, !truncated
}

// ErrorAs is errors.As over a BOUNDED chain with the As methods under recover: a self-returning or panicking Unwrap, a cycle or a
// panicking As cannot stall or crash the caller (CHAOS-7933). target is a non-nil pointer to an interface or to a type that
// implements error. It takes an error, never text.
func ErrorAs(err error, target any) bool {
	g := newGuard()
	return g.chainAs(g.chainTo(err, maxChainNodes), target)
}
