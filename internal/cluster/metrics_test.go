package cluster_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Terrywu0208/shardkv/internal/client"
	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/server"
)

// TestMetricsPopulated: after traffic, the leader's registry must carry the
// operational counters an on-call engineer would look at, rendered in
// Prometheus text format.
func TestMetricsPopulated(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-metrics-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	g, err := cluster.StartGroup(3, root, server.Options{BatchWindow: time.Millisecond, LeaseReads: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Shutdown()
	leader := waitLeader(t, g)

	c := client.New(g.Addrs, "metrics-writer")
	defer c.Close()
	for i := 0; i < 10; i++ {
		if err := c.Put("mk", "v"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Get("mk"); err != nil {
			t.Fatal(err)
		}
	}
	reg := g.Metrics[leader]
	if reg == nil {
		t.Fatal("leader has no metrics registry")
	}
	if got := reg.Get("shardkv_client_ops_total"); got < 20 {
		t.Fatalf("client_ops_total = %d, want >= 20", got)
	}
	if got := reg.Get("shardkv_proposals_total"); got == 0 {
		t.Fatal("proposals_total = 0 on the leader")
	}
	if got := reg.Get("shardkv_entries_applied_total"); got == 0 {
		t.Fatal("entries_applied_total = 0 on the leader")
	}
	out := reg.Render()
	for _, want := range []string{"# TYPE shardkv_client_ops_total counter", "shardkv_applied_index"} {
		if !strings.Contains(out, want) {
			t.Fatalf("rendered metrics missing %q:\n%s", want, out)
		}
	}
}
