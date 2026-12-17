package selector

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/InjectiveLabs/stitch/internal/backend"
	"github.com/InjectiveLabs/stitch/internal/circuit"
	"github.com/InjectiveLabs/stitch/internal/health"
	"github.com/InjectiveLabs/stitch/internal/types"
)

func peer(name string, coverage backend.Coverage, weight int) *backend.Backend {
	return &backend.Backend{
		Name: name, Coverage: coverage, Weight: weight,
		Endpoints: map[types.Protocol]string{types.ProtoRPC: "http://" + name, types.ProtoGRPC: name},
	}
}

func peerSelector(bs ...*backend.Backend) *RangeSelector {
	h := health.NewRegistry()
	for _, b := range bs {
		for p := range b.Endpoints {
			h.Update(health.Snapshot{Backend: b.Name, Protocol: p, Healthy: true, LatestHeight: 1000})
		}
	}
	return NewRangeSelector(backend.NewRegistry(bs), h, circuit.NewManager(circuit.Policy{
		MinRequests: 1, ErrorThreshold: 0.5, OpenDuration: time.Minute,
	}), 30)
}

func TestPrunedFirstWithinCoverage(t *testing.T) {
	// Force the original numeric scores to favor the open peers.
	a := peer("open-a", backend.Coverage{Kind: backend.CovOpen, Lower: 100}, 200)
	b := peer("open-b", backend.Coverage{Kind: backend.CovOpen, Lower: 300}, 200)
	p := peer("pruned-long", backend.Coverage{Kind: backend.CovPruned, Keep: 100}, 100)
	q := peer("pruned-short", backend.Coverage{Kind: backend.CovPruned, Keep: 50}, 100)
	s := peerSelector(a, b, p, q)
	for _, tc := range []struct {
		name  string
		key   types.RouteKey
		tiers [][]*backend.Backend
	}{
		{"latest", types.RouteKey{Class: types.ClassLatest}, [][]*backend.Backend{{p, q}, {a, b}}},
		{"pruned floor", types.RouteKey{Class: types.ClassByHeight, Height: mkHeight(951)}, [][]*backend.Backend{{p, q}, {a, b}}},
		{"whole range", types.RouteKey{Class: types.ClassByHeightRange, Range: &types.HeightRange{Lower: mkHeight(950), Upper: mkHeight(960)}}, [][]*backend.Backend{{p}, {a, b}}},
		{"open floor", types.RouteKey{Class: types.ClassByHeight, Height: mkHeight(300)}, [][]*backend.Backend{{a, b}}},
		{"single open", types.RouteKey{Class: types.ClassByHeight, Height: mkHeight(299)}, [][]*backend.Backend{{a}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := tc.key
			key.Protocol = types.ProtoRPC
			var prev []*backend.Backend
			for range 4 {
				got := s.Candidates(key)
				i := 0
				for _, tier := range tc.tiers {
					for _, b := range tier {
						if i+len(tier) > len(got) || !slices.Contains(got[i:i+len(tier)], b) {
							t.Fatalf("missing %s in tier at position %d", b.Name, i)
						}
					}
					if len(tier) == 2 && prev != nil && got[i] == prev[i] {
						t.Errorf("%s was first in its tier twice", got[i].Name)
					}
					i += len(tier)
				}
				if len(got) != i {
					t.Fatalf("got %d candidates, want %d", len(got), i)
				}
				prev = got
			}
		})
	}
}

func TestRotationIndependentOfLagAndProtocol(t *testing.T) {
	a := peer("a", backend.Coverage{Kind: backend.CovOpen, Lower: 100}, 100)
	b := peer("b", backend.Coverage{Kind: backend.CovOpen, Lower: 101}, 100)
	s := peerSelector(a, b)
	previous := map[types.Protocol]*backend.Backend{}
	for i := range 20 {
		for _, proto := range []types.Protocol{types.ProtoRPC, types.ProtoGRPC} {
			// Reversing score order between requests must not cancel rotation.
			s.health.Update(health.Snapshot{Backend: a.Name, Protocol: proto, Healthy: true, LatestHeight: 1000, Lag: int64(i%2)*2 - 1})
			first := s.Candidates(types.RouteKey{Protocol: proto, Class: types.ClassLatest})[0]
			if previous[proto] == first {
				t.Fatalf("%s picked %s twice despite both peers being eligible", proto, first.Name)
			}
			previous[proto] = first
		}
	}
	s.Candidates(types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassBroadcast})
	if s.Candidates(types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassLatest})[0] == previous[types.ProtoRPC] {
		t.Error("broadcast consumed a read turn")
	}
}

func TestRotationExcludesUnavailablePeers(t *testing.T) {
	cov := backend.Coverage{Kind: backend.CovPruned, Keep: 90}
	a, b, c, d, e := peer("a", cov, 100), peer("b", cov, 100), peer("c", cov, 100), peer("d", cov, 100), peer("e", cov, 100)
	s := peerSelector(a, b, c, d, e)
	key := types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassLatest}
	s.registry.Drain(b.Name)
	s.health.Update(health.Snapshot{Backend: c.Name, Protocol: key.Protocol, Healthy: false})
	s.health.Update(health.Snapshot{Backend: d.Name, Protocol: key.Protocol, Healthy: true, Lag: 31})
	s.circuit.Record(e.Name, key.Protocol, false)
	for range 4 {
		if got := s.Candidates(key); !slices.Equal(got, []*backend.Backend{a}) {
			t.Fatalf("want only a, got %d candidates", len(got))
		}
	}
	s.registry.Enable(b.Name)
	first := s.Candidates(key)[0]
	if second := s.Candidates(key)[0]; first == second {
		t.Error("re-enabled peer did not rejoin rotation")
	}
}

func TestRotationPreservesOtherRankings(t *testing.T) {
	// At height 500 the bounded shard outranks both open peers. The
	// lower-weight open node and full archive should remain behind them.
	bounded := peer("shard", backend.Coverage{Kind: backend.CovBounded, Lower: 499, Upper: 501}, 100)
	a := peer("a", backend.Coverage{Kind: backend.CovOpen, Lower: 300}, 100)
	b := peer("b", backend.Coverage{Kind: backend.CovOpen, Lower: 400}, 100)
	spare := peer("spare", b.Coverage, 80)
	archive := peer("archive", backend.Coverage{Kind: backend.CovArchive}, 100)
	s := peerSelector(a, archive, spare, bounded, b)
	key := types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassByHeight, Height: mkHeight(500)}
	for range 4 {
		got := s.Candidates(key)
		if len(got) != 5 || got[0] != bounded || got[3] != spare || got[4] != archive {
			t.Fatalf("unexpected candidate order: %v", got)
		}
	}
}

func TestRotationRespectsWeightBoundaries(t *testing.T) {
	// At head 1000 these coverages give b, c, a scores of 1.499, 1.0485,
	// and 0.699. Rotating a and b across c would reverse its priority.
	for _, tc := range []struct {
		wide, narrow backend.Coverage
	}{
		{backend.Coverage{Kind: backend.CovOpen, Lower: 100}, backend.Coverage{Kind: backend.CovOpen, Lower: 900}},
		{backend.Coverage{Kind: backend.CovPruned, Keep: 901}, backend.Coverage{Kind: backend.CovPruned, Keep: 101}},
	} {
		t.Run(tc.wide.Kind.String(), func(t *testing.T) {
			a := peer("a", tc.wide, 100)
			b := peer("b", tc.narrow, 100)
			c := peer("c", tc.wide, 150)
			s := peerSelector(a, b, c)
			key := types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassByHeight, Height: mkHeight(950)}
			for range 4 {
				if got := s.Candidates(key); !slices.Equal(got, []*backend.Backend{b, c, a}) {
					t.Fatal("expected b, c, a in score order across the weight boundary")
				}
			}

			// Once c leaves, a and b are adjacent and can share first attempts.
			s.registry.Drain(c.Name)
			first, second := s.Candidates(key), s.Candidates(key)
			if len(first) != 2 || len(second) != 2 || first[0] == second[0] {
				t.Fatal("expected alternating first attempts after draining c")
			}
		})
	}
}

func TestPrunedFirstPreservesFixedSlots(t *testing.T) {
	wide := peer("wide", backend.Coverage{Kind: backend.CovOpen, Lower: 100}, 100)
	narrow := peer("narrow", backend.Coverage{Kind: backend.CovOpen, Lower: 300}, 100)
	pruned := peer("pruned", backend.Coverage{Kind: backend.CovPruned, Keep: 90}, 100)
	bounded := peer("bounded", backend.Coverage{Kind: backend.CovBounded, Lower: 1, Upper: 1000}, 100)
	archive := peer("archive", backend.Coverage{Kind: backend.CovArchive}, 100)

	got := []*backend.Backend{narrow, bounded, wide, archive, pruned}
	prunedFirst(got)
	if !slices.Equal(got, []*backend.Backend{pruned, bounded, narrow, archive, wide}) {
		t.Fatal("expected stable tier order around bounded and archive slots")
	}
}

func TestConcurrentRotationAcrossOverlaps(t *testing.T) {
	a := peer("a", backend.Coverage{Kind: backend.CovOpen, Lower: 100}, 100)
	b := peer("b", backend.Coverage{Kind: backend.CovOpen, Lower: 200}, 100)
	c := peer("c", backend.Coverage{Kind: backend.CovOpen, Lower: 300}, 100)
	s := peerSelector(a, b, c)
	var hits [2][3]atomic.Int64
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for i := range 100 {
				for j, lower := range []int64{200, 300} {
					height := lower + int64(i)
					got := s.Candidates(types.RouteKey{Protocol: types.ProtoRPC, Class: types.ClassByHeight, Height: &height})
					hits[j][slices.Index([]*backend.Backend{a, b, c}, got[0])].Add(1)
				}
			}
		})
	}
	wg.Wait()
	for j, expected := range [2][3]int64{{300, 300, 0}, {200, 200, 200}} {
		for i, want := range expected {
			if n := hits[j][i].Load(); n != want {
				t.Errorf("pool %d peer %d picked %d times, want %d", j, i, n, want)
			}
		}
	}
}
