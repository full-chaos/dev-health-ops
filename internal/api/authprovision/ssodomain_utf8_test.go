package authprovision_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
)

// A 200 from auth-service whose JSON holds a byte that is not UTF-8 inside a string fails each SSO domain answer call as
// ErrUnavailable, with no answer: json.Unmarshal into a RawMessage keeps the byte, so the client checks UTF-8 itself.
func TestSSODomainAnswersWithInvalidUTF8AreUnavailable(t *testing.T) {
	body := "{\"note\":\"a\xffb\"}"
	server := &usersServer{answer: func(string) (int, string) { return http.StatusOK, body }}
	client := authprovision.NewSSODomainsClient(newCoreFor(t, server))
	ctx, org, actor := context.Background(), uuid.New(), uuid.New()
	calls := map[string]func() (json.RawMessage, error){
		"list": func() (json.RawMessage, error) {
			return client.List(ctx, authprovision.SSODomainListRequest{Org: org, Actor: actor})
		},
		"issue": func() (json.RawMessage, error) {
			return client.Issue(ctx, org, actor, json.RawMessage(`"corp.example.test"`))
		},
		"verify": func() (json.RawMessage, error) {
			return client.Verify(ctx, org, actor, "corp.example.test")
		},
	}
	for op, call := range calls {
		answer, err := call()
		if !errors.Is(err, authprovision.ErrUnavailable) || errors.Is(err, authprovision.ErrRefused) || answer != nil {
			t.Errorf("%s: answer %q, err %v; want ErrUnavailable and no answer", op, answer, err)
		}
	}
}
