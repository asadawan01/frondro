package history

import (
	"cmp"
	"slices"
)

// The linking rules (spec §6.5, D16; L1_SCOPE.md §3.4.18). Pure: no I/O, no authorization.
//
//	identity(r): one-off → none; compose project and service set → (project, service, number);
//	             else → the name (the non-compose class). No container or created = 0 → none.
//	I(C) = { r ≠ C : identity(r) = identity(C) ≠ none ∧ r.created < C.created }
//	P(C) = { r ∈ I(C) : no other r' ∈ I(C) has r'.created ≥ r.last_archived }   (immediate)
//	link = the r ∈ P(C) iff |P(C)| = 1 ∧ r.last_archived ≤ C.created
//	stop = P(C) = ∅ → container-start · otherwise → ambiguous-predecessor, candidates = P(C)

// identity is a container's linking identity; the zero value is "none".
type identity struct {
	compose                bool
	project, service, name string
	number                 uint32
}

func identityOf(r Record) (identity, bool) {
	c := r.Container
	switch {
	case c == nil || c.GetCreatedUnixNano() == 0 || c.GetComposeOneoff():
		return identity{}, false
	case c.GetComposeProject() != "" && c.GetComposeService() != "":
		return identity{compose: true, project: c.GetComposeProject(), service: c.GetComposeService(), number: c.GetComposeNumber()}, true
	case c.GetName() != "":
		return identity{name: c.GetName()}, true
	}
	return identity{}, false
}

func created(r Record) int64 { return r.Container.GetCreatedUnixNano() }

// linker answers predecessor questions over one document's records, grouped by identity and
// sorted by creation time, so a chain of n hops costs O(n × group size).
type linker struct {
	groups map[identity][]Record
}

func newLinker(recs []Record) *linker {
	l := &linker{groups: map[identity][]Record{}}
	for _, r := range recs {
		if id, ok := identityOf(r); ok {
			l.groups[id] = append(l.groups[id], r)
		}
	}
	for _, g := range l.groups {
		slices.SortFunc(g, func(a, b Record) int { return cmp.Or(cmp.Compare(created(a), created(b)), cmp.Compare(a.ID, b.ID)) })
	}
	return l
}

// predecessor returns c's linked predecessor, or nil and the immediate candidates that stop the
// chain: none means container-start, any means ambiguous-predecessor (D16).
func (l *linker) predecessor(c Record) (*Record, []Record) {
	id, ok := identityOf(c)
	if !ok {
		return nil, nil
	}
	g := l.groups[id]
	n, _ := slices.BinarySearchFunc(g, created(c), func(r Record, t int64) int { return cmp.Compare(created(r), t) })
	earlier := make([]Record, 0, n) // I(C): sorted by created, so the newest two are at the end
	for _, r := range g[:n] {
		if r.ID != c.ID {
			earlier = append(earlier, r)
		}
	}
	var immediate []Record
	for i, r := range earlier {
		// The newest other candidate's creation: the last element's, or, for the last, the one before.
		other, j := int64(-1), len(earlier)-1
		if i == j {
			j--
		}
		if j >= 0 {
			other = created(earlier[j])
		}
		if other < r.LastArchived {
			immediate = append(immediate, r)
		}
	}
	if len(immediate) == 1 && immediate[0].LastArchived <= created(c) {
		return &immediate[0], nil
	}
	slices.SortFunc(immediate, func(a, b Record) int { return cmp.Or(cmp.Compare(created(b), created(a)), cmp.Compare(a.ID, b.ID)) })
	return nil, immediate
}
