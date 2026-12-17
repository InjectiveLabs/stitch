package selector

import (
	"slices"
	"strconv"
	"strings"

	"github.com/InjectiveLabs/stitch/internal/backend"
	"github.com/InjectiveLabs/stitch/internal/types"
)

type peerGroup struct {
	kind   backend.CoverageKind
	weight int
}

type rotationKey struct {
	peerGroup
	protocol types.Protocol
	primary  bool
	members  string
}

// balance works on a request-local, score-ordered list after all gates.
// Keep bounded and archive slots intact. Within the remaining slots, try
// pruned before open, retaining score order for different weights.
func (s *RangeSelector) balance(protocol types.Protocol, out []*backend.Backend) {
	var pruned, open []*backend.Backend
	for _, b := range out {
		switch b.Coverage.Kind {
		case backend.CovPruned:
			pruned = append(pruned, b)
		case backend.CovOpen:
			open = append(open, b)
		}
	}
	if len(pruned)+len(open) < 2 {
		return
	}

	slots := make(map[peerGroup][]int)
	for i, b := range out {
		if b.Coverage.Kind != backend.CovPruned && b.Coverage.Kind != backend.CovOpen {
			continue
		}
		if len(pruned) > 0 {
			b, pruned = pruned[0], pruned[1:]
		} else {
			b, open = open[0], open[1:]
		}
		out[i] = b
		g := peerGroup{b.Coverage.Kind, b.Weight}
		slots[g] = append(slots[g], i)
	}

	for group, indices := range slots {
		if len(indices) < 2 {
			continue
		}
		// Lag can reorder scores on each probe. Use a stable ring so a
		// change in score order cannot cancel a turn.
		peers := make([]*backend.Backend, len(indices))
		for j, i := range indices {
			peers[j] = out[i]
		}
		slices.SortFunc(peers, func(a, b *backend.Backend) int { return strings.Compare(a.Name, b.Name) })
		// Unused open fallbacks on pruned reads must not consume turns
		// for historical reads that go directly to open nodes.
		key := rotationKey{group, protocol, indices[0] == 0, peerNames(peers)}
		start := s.nextTurn(key, len(peers))
		for j, i := range indices {
			out[i] = peers[(start+j)%len(peers)]
		}
	}
}

// Key by the actual overlap, never by height. Length prefixes keep arbitrary
// backend names unambiguous.
func peerNames(peers []*backend.Backend) string {
	var names strings.Builder
	for _, b := range peers {
		names.WriteString(strconv.Itoa(len(b.Name)))
		names.WriteByte(':')
		names.WriteString(b.Name)
	}
	return names.String()
}

func (s *RangeSelector) nextTurn(key rotationKey, size int) int {
	s.rotationMu.Lock()
	defer s.rotationMu.Unlock()
	// Health transitions and config reloads can create many different sets.
	// Bound retained state. Losing a cursor only restarts that rotation.
	const maxRotations = 1024
	next, ok := s.turns[key]
	if !ok && len(s.turns) >= maxRotations {
		clear(s.turns)
	}
	s.turns[key] = (next + 1) % size
	return next
}
