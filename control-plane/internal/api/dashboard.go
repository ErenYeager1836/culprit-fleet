package api

import (
	"html/template"
	"net/http"
	"time"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
)

const dashboardTpl = `<!doctype html>
<html>
<head>
<meta charset="utf-8">
<title>culprit-fleet dashboard</title>
<style>
body { font-family: -apple-system, Segoe UI, Helvetica, Arial, sans-serif; margin: 2rem; background: #0b0f14; color: #e6edf3; }
h1 { font-size: 1.4rem; }
h2 { font-size: 1.1rem; margin-top: 2rem; border-bottom: 1px solid #30363d; padding-bottom: .3rem; }
table { border-collapse: collapse; width: 100%; margin-top: .5rem; }
th, td { text-align: left; padding: .4rem .6rem; border-bottom: 1px solid #21262d; font-size: .9rem; }
th { color: #8b949e; font-weight: 600; }
.leader { color: #3fb950; font-weight: 700; }
.follower { color: #8b949e; }
.unreachable { color: #f85149; }
.level-high { color: #f85149; font-weight: 700; }
.level-medium { color: #d29922; }
.level-low { color: #8b949e; }
.pill { display: inline-block; padding: .1rem .5rem; border-radius: 1rem; font-size: .75rem; }
.pill-leader { background: #0f3d1f; color: #3fb950; }
.pill-follower { background: #21262d; color: #8b949e; }
.pill-unreachable { background: #3d0f0f; color: #f85149; }
.muted { color: #8b949e; font-size: .85rem; }
code { background: #161b22; padding: .1rem .3rem; border-radius: .25rem; }
</style>
</head>
<body>
<h1>culprit-fleet &mdash; viewed from control-plane node <code>{{.SelfID}}</code></h1>
<p class="muted">Rendered {{.GeneratedAt}}. This page is served by whichever control-plane node you hit; it shows the whole cluster's state, not just this node's.</p>

<h2>Control-plane cluster (Raft)</h2>
<table>
<tr><th>Node</th><th>Role</th><th>Term</th><th>Believes leader is</th></tr>
{{range .Cluster}}
<tr>
<td>{{.NodeID}}</td>
<td><span class="pill pill-{{.Role}}">{{.Role}}</span></td>
<td>{{.Term}}</td>
<td>{{.LeaderID}}</td>
</tr>
{{end}}
</table>

<h2>Fleet nodes</h2>
<table>
<tr><th>Node</th><th>Last seen</th><th>Platform</th><th>Processes</th><th>Blocked</th><th>Suspicious</th><th>Accepted by</th></tr>
{{range .Nodes}}
<tr>
<td>{{.Node}}</td>
<td>{{.LastSeenRelative}}</td>
<td>{{.Platform}}</td>
<td>{{.ProcessCount}}</td>
<td>{{.BlockedCount}}</td>
<td>{{.SuspiciousCount}}</td>
<td>{{.ReceivedByID}}</td>
</tr>
{{end}}
{{if not .Nodes}}<tr><td colspan="7" class="muted">No agents have reported in yet.</td></tr>{{end}}
</table>

<h2>Recent suspicious findings (fleet-wide)</h2>
<table>
<tr><th>Node</th><th>When</th><th>PID</th><th>Comm</th><th>Score</th><th>Level</th><th>Signals</th><th>Persistence</th></tr>
{{range .Findings}}
<tr>
<td>{{.Node}}</td>
<td>{{.WhenRelative}}</td>
<td>{{.Finding.Pid}}</td>
<td>{{.Finding.Comm}}</td>
<td>{{.Finding.Score}}</td>
<td><span class="level-{{.LevelClass}}">{{.Finding.Level}}</span></td>
<td>{{range .Finding.Signals}}<code>{{.}}</code> {{end}}</td>
<td>{{range .Finding.Persistence}}<code>{{.Kind}}</code> {{end}}</td>
</tr>
{{end}}
{{if not .Findings}}<tr><td colspan="8" class="muted">No suspicious findings reported yet.</td></tr>{{end}}
</table>

<p class="muted">culprit-fleet: Raft-elected control-plane leadership + culprit agents + minilsm-backed storage. See the repository README for exactly what is and isn't demonstrated.</p>
</body>
</html>
`

type dashboardNodeView struct {
	Node             string
	LastSeenRelative string
	Platform         string
	ProcessCount     int
	BlockedCount     int
	SuspiciousCount  int
	ReceivedByID     string
}

type dashboardFindingView struct {
	Node         string
	WhenRelative string
	LevelClass   string
	Finding      model.SuspiciousFinding
}

var dashboardTemplate = template.Must(template.New("dashboard").Parse(dashboardTpl))

func relativeTime(unixSecs uint64) string {
	if unixSecs == 0 {
		return "never"
	}
	t := time.Unix(int64(unixSecs), 0)
	d := time.Since(t)
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return d.Round(time.Second).String() + " ago"
	default:
		return t.Format("2006-01-02 15:04:05")
	}
}

func levelClass(level string) string {
	switch level {
	case "High":
		return "high"
	case "Medium":
		return "medium"
	default:
		return "low"
	}
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	nodes, _ := s.Store.ListNodes()
	findings, _ := s.Store.ListFindings(50)
	cluster := s.fetchClusterStatus()

	nodeViews := make([]dashboardNodeView, 0, len(nodes))
	for _, n := range nodes {
		nodeViews = append(nodeViews, dashboardNodeView{
			Node:             n.Node,
			LastSeenRelative: relativeTime(n.LastSeenUnix),
			Platform:         n.LastReport.Platform,
			ProcessCount:     n.LastReport.ProcessCount,
			BlockedCount:     n.LastReport.BlockedCount,
			SuspiciousCount:  len(n.LastReport.Suspicious),
			ReceivedByID:     n.ReceivedByID,
		})
	}

	findingViews := make([]dashboardFindingView, 0, len(findings))
	for _, f := range findings {
		findingViews = append(findingViews, dashboardFindingView{
			Node:         f.Node,
			WhenRelative: relativeTime(f.TimestampUnix),
			LevelClass:   levelClass(f.Finding.Level),
			Finding:      f.Finding,
		})
	}

	data := struct {
		SelfID      string
		GeneratedAt string
		Cluster     []StatusResponse
		Nodes       []dashboardNodeView
		Findings    []dashboardFindingView
	}{
		SelfID:      s.SelfID,
		GeneratedAt: time.Now().Format("2006-01-02 15:04:05 MST"),
		Cluster:     cluster,
		Nodes:       nodeViews,
		Findings:    findingViews,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := dashboardTemplate.Execute(w, data); err != nil {
		http.Error(w, "render error", http.StatusInternalServerError)
	}
}
