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

// CONTROL. A 200 from auth-service whose body is not JSON never reaches go-api's write: each SSO domain answer call fails
// as ErrUnavailable (go-api's named 503), not as a refusal and not with the body.
func TestSSODomainAnswersThatAreNotJSONAreUnavailable(t *testing.T) {
	for _, body := range []string{"<html>not json</html>", `{"domain":"corp.example.test"`, `{"domain":"a"} trailing`} {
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
				t.Errorf("%s, body %q: answer %q, err %v; want ErrUnavailable and no answer", op, body, answer, err)
			}
		}
	}
}
