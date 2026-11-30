package hotspots

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/vektah/gqlparser/v2/gqlerror"
)

func repoIDsOfSize(n int) []string {
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, fmt.Sprintf("repo-%d", i))
	}
	return ids
}

// CHAOS-14550: a repoIds list over MaxRepoIDsBound entries is refused with
// BAD_USER_INPUT that names the limit and the count sent, before any statement.
func TestRepoIdsOver1000IsRefusedOrDisclosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(client QueryClient, ids []string) error
	}{
		{"Resolve", func(c QueryClient, ids []string) error {
			_, err := Resolve(context.Background(), c, "org-1", mustTime(t, "2026-08-01T00:00:00Z"), mustTime(t, "2026-08-01T23:59:59Z"), ids, nil)
			return err
		}},
		{"ResolveScoped-with-team", func(c QueryClient, ids []string) error {
			_, err := ResolveScoped(context.Background(), c, "org-1", mustTime(t, "2026-08-01T00:00:00Z"), mustTime(t, "2026-08-01T23:59:59Z"), Scope{RepoIDs: ids, TeamIDs: []string{"team-1"}}, nil)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeClient{responses: []*fakeRowScanner{{rows: [][]any{}}}}
			err := tc.call(client, repoIDsOfSize(MaxRepoIDsBound+1))
			var gqlErr *gqlerror.Error
			if !errors.As(err, &gqlErr) {
				t.Fatalf("1001 repoIds: err %v; want a *gqlerror.Error", err)
			}
			want := fmt.Sprintf("hotspots: repoIds holds %d entries; the limit is %d", MaxRepoIDsBound+1, MaxRepoIDsBound)
			if gqlErr.Message != want {
				t.Errorf("message %q; want %q", gqlErr.Message, want)
			}
			if gqlErr.Extensions["code"] != "BAD_USER_INPUT" || gqlErr.Extensions["field"] != "repoIds" || gqlErr.Extensions["cap"] != MaxRepoIDsBound {
				t.Errorf("extensions %v; want code BAD_USER_INPUT, field repoIds, cap %d", gqlErr.Extensions, MaxRepoIDsBound)
			}
			if client.calls != 0 {
				t.Errorf("%d statements ran; want 0", client.calls)
			}
		})
	}
}

func TestExactly1000RepoIdsAreBoundWhole(t *testing.T) {
	client := &fakeClient{responses: []*fakeRowScanner{{rows: [][]any{}}}}
	_, err := Resolve(context.Background(), client, "org-1", mustTime(t, "2026-08-01T00:00:00Z"), mustTime(t, "2026-08-01T23:59:59Z"), repoIDsOfSize(MaxRepoIDsBound), nil)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for _, b := range client.bindings[0] {
		if b.Name == "repo_ids" {
			if got := b.Value.([]string); len(got) != MaxRepoIDsBound {
				t.Fatalf("repo_ids bound %d; want %d", len(got), MaxRepoIDsBound)
			}
			return
		}
	}
	t.Fatal("no repo_ids binding")
}
