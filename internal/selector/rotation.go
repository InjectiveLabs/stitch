package selector

import (
	"slices"
	"strconv"
	"strings"

	"github.com/InjectiveLabs/stitch/internal/backend"
	"github.com/InjectiveLabs/stitch/internal/types"
)

type rotationKey struct {
	kind     backend.CoverageKind
	weight   int
	protocol types.Protocol
	primary  bool
	members  string
}

// balance works on a request-local, score-ordered list after all gates.
// Only rotate consecutive peers. A differently weighted node between two
// peers must keep its score priority relative to both of them.
func (s *RangeSelector) balance(protocol types.Protocol, out []*backend.Backend) {
	prunedFirst(out)
	for i := 0; i < len(out); {
		b := out[i]
		kind := b.Coverage.Kind
		if kind != backend.CovPruned && kind != backend.CovOpen {
			i++
			continue
		}
		end := i + 1
		for end < len(out) && out[end].Coverage.Kind == kind && out[end].Weight == b.Weight {
			end++
		}
		if end-i > 1 {
			s.rotate(protocol, out[i:end], i == 0)
		}
		i = end
	}
}

// prunedFirst preserves score order within each tier and leaves bounded
// and archive slots intact. Already ordered candidates need no scratch space.
func prunedFirst(out []*backend.Backend) {
	firstOpen, lastPruned := len(out), -1
	for i, b := range out {
		switch b.Coverage.Kind {
		case backend.CovOpen:
			firstOpen = min(firstOpen, i)
		case backend.CovPruned:
			lastPruned = i
		}
	}
	if firstOpen >= lastPruned {
		return
	}

	span := out[firstOpen : lastPruned+1]
	ordered := make([]*backend.Backend, 0, len(span))
	for _, kind := range [...]backend.CoverageKind{backend.CovPruned, backend.CovOpen} {
		for _, b := range span {
			if b.Coverage.Kind == kind {
				ordered = append(ordered, b)
			}
		}
	}
	for i, b := range span {
		if b.Coverage.Kind == backend.CovPruned || b.Coverage.Kind == backend.CovOpen {
			span[i], ordered = ordered[0], ordered[1:]
		}
	}
}

func (s *RangeSelector) rotate(protocol types.Protocol, peers []*backend.Backend, primary bool) {
	// Stable order keeps changes in lag from cancelling a turn.
	slices.SortFunc(peers, func(a, b *backend.Backend) int { return strings.Compare(a.Name, b.Name) })
	// Unused fallbacks must not consume turns for primary reads.
	key := rotationKey{
		kind:     peers[0].Coverage.Kind,
		weight:   peers[0].Weight,
		protocol: protocol,
		primary:  primary,
		members:  peerNames(peers),
	}
	if start := s.nextTurn(key, len(peers)); start != 0 {
		// Rotate left in place, keeping the remaining failover order cyclic.
		slices.Reverse(peers[:start])
		slices.Reverse(peers[start:])
		slices.Reverse(peers)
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
