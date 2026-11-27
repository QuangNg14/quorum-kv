package sim

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/QuangNg14/quorum-kv/kv"
)

// outcome is the observed output of an operation. Unknown operations timed
// out at the client, so any output is acceptable and the operation may take
// effect at any point after its call.
type outcome struct {
	res     kv.Result
	unknown bool
}

// kvModel is the sequential specification of one key: its state is the
// key's value, "" when missing.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range history {
			k := op.Input.(kv.Op).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		var parts [][]porcupine.Operation
		for _, k := range keys {
			parts = append(parts, byKey[k])
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		s, op, out := state.(string), input.(kv.Op), output.(outcome)
		switch op.Kind {
		case kv.Get:
			return out.unknown || out.res.Value == s, s
		case kv.Put:
			return true, op.Value
		default: // CAS
			if s == op.Expect {
				return out.unknown || out.res.OK, op.Value
			}
			return out.unknown || !out.res.OK, s
		}
	},
	DescribeOperation: func(input, output any) string {
		op, out := input.(kv.Op), output.(outcome)
		res := fmt.Sprintf("%q ok=%v", out.res.Value, out.res.OK)
		if out.unknown {
			res = "unknown"
		}
		return fmt.Sprintf("%s(%s %q %q) -> %s", op.Kind, op.Key, op.Expect, op.Value, res)
	},
}

// TestLinearizableUnderFaults runs clients against seeded clusters under
// message loss, duplication, reordering, partitions, crashes and torn
// writes, then checks every history for linearizability with Porcupine.
// Histories include reads, acknowledged writes and timed-out operations
// whose outcome is unknown. After the faults stop, every client must
// complete operations again.
func TestLinearizableUnderFaults(t *testing.T) {
	seeds := 125
	if testing.Short() {
		seeds = 5
	}
	var runs, ops, acked, unknown, reads, puts, cas, casOK int
	var total Stats
	for _, cfg := range configs {
		for seed := range uint64(seeds) {
			c := New(seed, cfg.nodes, cfg.snapshotEvery)
			c.Faults = true
			c.AddClients(5, 3)
			c.RunFor(5_000)
			healed := c.Now()
			c.Heal()
			c.RunFor(2_000)
			c.StopClients()
			c.RunUntil(c.ClientsIdle, 5_000)
			if c.Err != nil {
				t.Fatalf("%+v seed=%d: %v", cfg, seed, c.Err)
			}

			history := c.History()
			progressed := map[int]bool{}
			var pops []porcupine.Operation
			for _, r := range history {
				ret := r.Return
				if r.Unknown {
					ret = math.MaxInt64
					unknown++
				} else {
					acked++
					if r.Call >= healed {
						progressed[r.Client] = true
					}
				}
				switch {
				case r.Op.Kind == kv.Get:
					reads++
				case r.Op.Kind == kv.Put:
					puts++
				case r.Result.OK:
					cas++
					casOK++
				default:
					cas++
				}
				pops = append(pops, porcupine.Operation{
					ClientId: r.Client,
					Input:    r.Op,
					Call:     r.Call,
					Output:   outcome{res: r.Result, unknown: r.Unknown},
					Return:   ret,
				})
			}
			if len(progressed) != len(c.clients) {
				t.Fatalf("%+v seed=%d: only %d of %d clients completed an operation after faults stopped",
					cfg, seed, len(progressed), len(c.clients))
			}
			result, info := porcupine.CheckOperationsVerbose(kvModel, pops, time.Minute)
			if result != porcupine.Ok {
				path := filepath.Join(os.TempDir(), fmt.Sprintf("quorum-kv-n%d-s%d-seed%d.html", cfg.nodes, cfg.snapshotEvery, seed))
				porcupine.VisualizePath(kvModel, info, path)
				t.Fatalf("%+v seed=%d: history of %d operations is %s; visualization: %s",
					cfg, seed, len(pops), result, path)
			}
			runs++
			ops += len(pops)
			add(&total, c.Stats)
		}
	}
	t.Logf("no linearizability violations in %d histories (%d operations: %d acknowledged, %d timed out with unknown outcome; %d reads, %d puts, %d CAS of which %d succeeded)",
		runs, ops, acked, unknown, reads, puts, cas, casOK)
	t.Logf("faults injected: %+v", total)
}
