// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

// PROTOTYPE of docs/design/20261222-learning-optimizer.md, to check that a
// second run of a query plans with the rows its first run saw. Not for merge:
// always on, per CN, no account in the key, no invalidation.

import (
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

var planFeedback = struct {
	sync.RWMutex
	rows map[uint64]float64
}{rows: make(map[uint64]float64)}

// feedbackSignature names the rows a node computes, whatever the join order:
// the multiset of its base tables and the set of its filters and inner join
// conditions, which are filters on the product. Other joins tag their
// conditions with their type. A node it cannot name gives false.
func feedbackSignature(qry *plan.Query, node *plan.Node) (uint64, bool) {
	var terms []string
	if !feedbackTerms(qry, node, &terms) {
		return 0, false
	}
	slices.Sort(terms)
	if feedbackDebug(terms) {
		logutil.Infof("planfeedback terms %s %d: %q", node.NodeType, node.NodeId, terms)
	}
	h := fnv.New64a()
	for _, t := range terms {
		h.Write([]byte(t))
		h.Write([]byte{0})
	}
	return h.Sum64(), true
}

func feedbackTerms(qry *plan.Query, node *plan.Node, terms *[]string) bool {
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if node.TableDef == nil {
			return false
		}
		*terms = append(*terms, "T:"+strconv.FormatUint(node.TableDef.TblId, 10))
		for _, f := range node.FilterList {
			*terms = append(*terms, "P:"+feedbackExpr(f))
		}
		return true
	case plan.Node_FILTER:
		for _, f := range node.FilterList {
			*terms = append(*terms, "P:"+feedbackExpr(f))
		}
	case plan.Node_JOIN:
		prefix := "P:"
		if node.JoinType != plan.Node_INNER {
			prefix = "J" + node.JoinType.String() + ":"
		}
		for _, f := range node.OnList {
			*terms = append(*terms, prefix+feedbackExpr(f))
		}
	case plan.Node_PROJECT:
	default:
		return false
	}
	for _, child := range node.Children {
		if !feedbackTerms(qry, qry.Nodes[child], terms) {
			return false
		}
	}
	return true
}

func feedbackExpr(e *plan.Expr) string {
	var sb strings.Builder
	writeFeedbackExpr(&sb, e)
	return sb.String()
}

func writeFeedbackExpr(sb *strings.Builder, e *plan.Expr) {
	switch x := e.Expr.(type) {
	case *plan.Expr_Col:
		name := strings.ToLower(x.Col.Name)
		if i := strings.LastIndexByte(name, '.'); i >= 0 {
			name = name[i+1:]
		}
		sb.WriteString(name)
	case *plan.Expr_Lit:
		sb.WriteString(x.Lit.String())
	case *plan.Expr_F:
		name := x.F.Func.ObjName
		args := make([]string, len(x.F.Args))
		for i, a := range x.F.Args {
			args[i] = feedbackExpr(a)
		}
		if len(args) == 2 && (name == "=" || name == "and" || name == "or") {
			slices.Sort(args)
		}
		sb.WriteString(name + "(" + strings.Join(args, ",") + ")")
	default:
		sb.WriteString(e.String())
	}
}

// applyPlanFeedback replaces the estimate of a node with the rows an earlier
// execution saw for the same expression.
func applyPlanFeedback(qry *plan.Query, node *plan.Node, stats *plan.Stats) {
	if stats == nil {
		return
	}
	planFeedback.RLock()
	empty := len(planFeedback.rows) == 0
	planFeedback.RUnlock()
	if empty {
		return
	}
	sig, ok := feedbackSignature(qry, node)
	if !ok {
		return
	}
	planFeedback.RLock()
	rows, found := planFeedback.rows[sig]
	planFeedback.RUnlock()
	if !found || rows == stats.Outcnt {
		return
	}
	old := stats.Outcnt
	if old > 0 {
		stats.Selectivity = min(1, max(stats.Selectivity*rows/old, 1e-12))
	}
	stats.Outcnt = max(rows, 1)
	logutil.Infof("planfeedback apply node %d %s sig %x: %.0f -> %.0f", node.NodeId, node.NodeType, sig, old, rows)
}

// RecordPlanFeedback keeps the rows of every node of a completed SELECT whose
// estimate was off by 4x or more on at least 1000 rows.
func RecordPlanFeedback(qry *plan.Query) {
	if qry == nil || qry.StmtType != plan.Query_SELECT {
		return
	}
	for _, node := range qry.Nodes {
		if node.AnalyzeInfo == nil || node.Stats == nil {
			continue
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if len(node.RuntimeFilterProbeList) > 0 {
				continue // its output is after runtime filters
			}
		case plan.Node_JOIN, plan.Node_FILTER:
		default:
			continue
		}
		est, act := node.Stats.Outcnt, float64(node.AnalyzeInfo.OutputRows)
		if max(est, act) < 1000 || max(est, act) < 4*max(1, min(est, act)) {
			continue
		}
		sig, ok := feedbackSignature(qry, node)
		if !ok {
			continue
		}
		planFeedback.Lock()
		planFeedback.rows[sig] = act
		planFeedback.Unlock()
		logutil.Infof("planfeedback record node %d %s sig %x: est %.0f actual %.0f", node.NodeId, node.NodeType, sig, est, act)
	}
}

func feedbackDebug(terms []string) bool {
	for _, t := range terms {
		if strings.Contains(strings.ToLower(t), "india") {
			return true
		}
	}
	return false
}
