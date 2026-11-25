package peers

import (
	"encoding/json"
	"fmt"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

const path = "/v1/exchange"

type envelope struct {
	Cluster  string            `json:"cluster"`
	Identity cluster.ClusterID `json:"identity,omitempty"`
	Kind     string            `json:"kind"`
	Body     json.RawMessage   `json:"body"`
}

// address is the name and identity a message is sealed with and checked against.
type address struct {
	name     string
	identity cluster.ClusterID
}

// foreign says why e is addressed to another cluster: another name, or another identity when both are known.
func (a address) foreign(e envelope) (string, bool) {
	switch {
	case e.Cluster != a.name:
		return fmt.Sprintf("its cluster is %q", e.Cluster), true
	case e.Identity != "" && a.identity != "" && e.Identity != a.identity:
		return fmt.Sprintf("its identity is %q", e.Identity), true
	}
	return "", false
}

func (a address) seal(v any) (envelope, error) {
	kind, err := kindOf(v)
	if err != nil {
		return envelope{}, err
	}
	body, err := json.Marshal(v)
	if err != nil {
		return envelope{}, fmt.Errorf("encode %s: %w", kind, err)
	}
	return envelope{Cluster: a.name, Identity: a.identity, Kind: kind, Body: body}, nil
}

func kindOf(v any) (string, error) {
	switch v.(type) {
	case cluster.Status:
		return "status", nil
	case cluster.AskFirst:
		return "ask_first", nil
	case cluster.VoteRequest:
		return "vote_request", nil
	case cluster.YesRequest:
		return "yes_request", nil
	case cluster.StatusRequest:
		return "status_request", nil
	case cluster.FollowRequest:
		return "follow_request", nil
	case cluster.AskFirstAnswer:
		return "ask_first_answer", nil
	case cluster.VoteAnswer:
		return "vote_answer", nil
	case cluster.YesAnswer:
		return "yes_answer", nil
	case cluster.StatusAnswer:
		return "status_answer", nil
	case cluster.FollowAnswer:
		return "follow_answer", nil
	}
	return "", fmt.Errorf("no wire kind for %T", v)
}

func (e envelope) message() (cluster.Message, error) {
	switch e.Kind {
	case "status":
		return unseal[cluster.Status](e)
	case "ask_first":
		return unseal[cluster.AskFirst](e)
	case "vote_request":
		return unseal[cluster.VoteRequest](e)
	case "yes_request":
		return unseal[cluster.YesRequest](e)
	case "status_request":
		return unseal[cluster.StatusRequest](e)
	case "follow_request":
		return unseal[cluster.FollowRequest](e)
	}
	return nil, fmt.Errorf("%q is not a message", e.Kind)
}

func (e envelope) answer() (cluster.Answer, error) {
	switch e.Kind {
	case "ask_first_answer":
		return unseal[cluster.AskFirstAnswer](e)
	case "vote_answer":
		return unseal[cluster.VoteAnswer](e)
	case "yes_answer":
		return unseal[cluster.YesAnswer](e)
	case "status_answer":
		return unseal[cluster.StatusAnswer](e)
	case "follow_answer":
		return unseal[cluster.FollowAnswer](e)
	}
	return nil, fmt.Errorf("%q is not an answer", e.Kind)
}

func unseal[T any](e envelope) (T, error) {
	var v T
	if err := json.Unmarshal(e.Body, &v); err != nil {
		return v, fmt.Errorf("decode %s: %w", e.Kind, err)
	}
	return v, nil
}
