package report

import (
	"strings"
	"testing"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/founding"
)

func lost(ids ...cluster.MemberID) founding.Question {
	return founding.Question{Loss: founding.Loss{Database: "db", Missing: ids}, Where: make([]string, len(ids)), Rebuilds: true}
}

// Someone reads this once, at the worst moment: without the line, the warning or the half-built upgrade they lose writes they could have kept.
func TestTheQuestionSaysHowToAnswerItAndWhatIsLost(t *testing.T) {
	repairs, half := lost("c"), lost("b", "c")
	repairs.Repairs, repairs.Rebuilds = []cluster.MemberID{"b"}, false
	half.Half = cluster.Half{Cluster: "upgrade", History: cluster.History{Term: 3, End: 200}}
	for _, q := range []founding.Question{lost("b", "c"), repairs, half} {
		says := Question(q)
		if strings.Count(says, "recover: {question: \""+q.Code()+"\", lost: [\"") != 1 || !strings.Contains(says, "switch those machines off") || strings.Contains(says, "upgrade holds writes up to") != (q.Half.Cluster != "") {
			t.Errorf("%s", says)
		}
	}
}

func TestAnAnswerThatDoesNotFitDoesNothingAndSaysWhy(t *testing.T) {
	q := lost("b", "c")
	for name, tc := range map[string]struct {
		given config.Recover
		asks  bool
		says  string
	}{
		"no lines":                       {config.Recover{}, true, ""},
		"it fits":                        {config.Recover{Question: q.Code(), Lost: []string{"c", "b"}, By: "ops"}, true, ""},
		"lines of v0.2.6":                {config.Recover{Lost: []string{"b", "c"}, By: "ops"}, true, "no question's code"},
		"an older question":              {config.Recover{Question: "k7f2", Lost: []string{"b", "c"}, By: "ops"}, true, "the open one is " + q.Code()},
		"it names one that is not asked": {config.Recover{Question: q.Code(), Lost: []string{"a", "b", "c"}, By: "ops"}, true, "the question names b, c"},
		"nothing is asked":               {config.Recover{Question: q.Code(), Lost: []string{"b", "c"}, By: "ops"}, false, "no question " + q.Code() + " is open"},
	} {
		if got := Hear(q, tc.asks, tc.given); (got == "") != (tc.says == "") || !strings.Contains(got, tc.says) {
			t.Errorf("%s: says %q, want %q", name, got, tc.says)
		}
	}
}
