package observability

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

// The shipped Grafana dashboard must only query metrics replicare actually emits, and
// its sync/table filters must come from a metric that exists during an initial copy:
// filters fed by streaming-only metrics left every panel at "No data" until streaming.
func TestGrafanaDashboardMatchesContract(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/grafana/replicare-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	for _, m := range Metrics {
		known[m.Name] = true
	}
	for _, name := range regexp.MustCompile(`replicare_[a-z_]+`).FindAllString(string(raw), -1) {
		base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_sum"), "_count")
		if !known[base] && !known[name] {
			t.Errorf("dashboard queries %q, which replicare does not emit", name)
		}
	}

	var d struct {
		Templating struct {
			List []struct {
				Name       string `json:"name"`
				Definition string `json:"definition"`
			} `json:"list"`
		} `json:"templating"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	for _, v := range d.Templating.List {
		if (v.Name == "sync" || v.Name == "table") && !strings.Contains(v.Definition, MetricPhaseInfo) {
			t.Errorf("variable %q is filled from %q; it must use %s, which exists from the start of the initial copy",
				v.Name, v.Definition, MetricPhaseInfo)
		}
	}
}

// Every dashboard query must aggregate to the labels its panel shows. A real Prometheus
// adds labels of its own (production: __replica__, cluster, k8s_*), so a query that
// returns raw series shows those in a table panel instead of the table and state (it
// did, in 0.10.0's "Tables not confirmed (which ones)"), and can split one series into
// several. So each query must aggregate (sum/max/min/count/avg/... by, or a function of
// aggregated series), and every label a panel shows, in its legend or as a table column,
// must be one the query aggregates by.
func TestGrafanaDashboardQueriesAggregate(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/grafana/replicare-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Panels []struct {
			ID      int    `json:"id"`
			Title   string `json:"title"`
			Type    string `json:"type"`
			Targets []struct {
				Expr   string `json:"expr"`
				Legend string `json:"legendFormat"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	aggregates := regexp.MustCompile(`\b(sum|max|min|count|avg|topk|bottomk|histogram_quantile)\s*(by\s*\(|without\s*\(|\()`)
	byClause := regexp.MustCompile(`\bby\s*\(([^)]*)\)`)
	legendLabel := regexp.MustCompile(`\{\{\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\}\}`)
	checked := 0
	for _, p := range d.Panels {
		for _, tg := range p.Targets {
			if !strings.Contains(tg.Expr, "replicare_") {
				continue
			}
			checked++
			if !aggregates.MatchString(tg.Expr) {
				t.Errorf("panel %d %q: query %q does not aggregate; wrap it in max/sum/count by (the labels the panel shows)", p.ID, p.Title, tg.Expr)
				continue
			}
			kept := map[string]bool{}
			for _, m := range byClause.FindAllStringSubmatch(tg.Expr, -1) {
				for _, l := range strings.Split(m[1], ",") {
					kept[strings.TrimSpace(l)] = true
				}
			}
			for _, m := range legendLabel.FindAllStringSubmatch(tg.Legend, -1) {
				if !kept[m[1]] {
					t.Errorf("panel %d %q: legend shows {{%s}}, but the query does not aggregate by it: %q", p.ID, p.Title, m[1], tg.Expr)
				}
			}
			if p.Type == "table" && len(kept) == 0 {
				t.Errorf("panel %d %q: a table panel shows the query's labels as columns, so its query must aggregate by (the columns): %q", p.ID, p.Title, tg.Expr)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no dashboard queries found; the test is not reading the dashboard")
	}
}
