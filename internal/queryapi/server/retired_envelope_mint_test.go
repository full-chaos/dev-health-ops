package server

import (
	"crypto/ed25519"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/pdp"
)

// retiredEnvelope is the claim set of the retired effective-principal envelope (schema v1, less the entitlement claims
// tier and licensed_features). query-api refuses the class as an unaccepted bearer; the refusal cells mint one.
type retiredEnvelope struct {
	OrgID               string
	Role                string
	IsSuperuser         bool
	IsSuperuserVerified bool
	Permissions         []string
	TokenVersion        int
	ImpersonatedBy      *string
	ImpersonationActive bool
}

func (c retiredEnvelope) mapClaims(issuer, audience, subject string, expires time.Time) jwt.MapClaims {
	claims := jwt.MapClaims{
		"v": 1, "org_id": c.OrgID, "role": c.Role, "is_superuser": c.IsSuperuser,
		"is_superuser_verified": c.IsSuperuserVerified, "permissions": c.Permissions, "token_version": c.TokenVersion,
		"impersonation_active": c.ImpersonationActive,
		"iss":                  issuer, "aud": []string{audience}, "sub": subject, "exp": expires.Unix(),
	}
	if c.ImpersonatedBy != nil {
		claims["impersonated_by"] = *c.ImpersonatedBy
	}
	return claims
}

func signRetiredEnvelope(t *testing.T, priv ed25519.PrivateKey, kid string, claims jwt.MapClaims) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = kid
	signed, err := token.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// The refusal cells mint the envelope with retiredEnvelope, which carries no tier or licensed_features. A token of the
// full v1 schema, both claims included, gets the same generic 401 on every plane: the minter moves no refused answer.
func TestTheRetiredEnvelopeMinterKeepsTheFullSchemaAnswer(t *testing.T) {
	quietStdLog(t)
	priv := iaKey(t)
	claims := retiredEnvelope{OrgID: ecOrg.String(), Role: "admin"}
	minted := iaEnvelope(t, priv, claims)
	full := claims.mapClaims(iaIssuer, iaAudience, "user-1", time.Now().Add(time.Hour))
	full["tier"] = "enterprise"
	full["licensed_features"] = []string{"synthetic_feature"}
	legacy := signRetiredEnvelope(t, priv, iaKID, full)

	m := newAccessMinter(t)
	stack := newAccessStack(t, newAccessStore(), testAccess(m.keys, nil, accessTestNow))
	for _, target := range []struct{ listener, method, path string }{
		{"query", http.MethodPost, "/query"},
		{"internal", http.MethodPost, "/query"},
		{"internal", http.MethodPost, "/query/run-operation"},
		{"query", http.MethodGet, "/buildinfo"},
	} {
		t.Run(target.listener+target.path, func(t *testing.T) {
			want := stack.send(target.listener, target.method, target.path, "", legacy)
			if want != (answer{http.StatusUnauthorized, queryRefusal}) {
				t.Fatalf("full-schema envelope: got %+v, want 401 %q", want, queryRefusal)
			}
			if got := stack.send(target.listener, target.method, target.path, "", minted); got != want {
				t.Fatalf("minted envelope: got %+v, want the full-schema envelope's %+v", got, want)
			}
		})
	}
	t.Run("rest", func(t *testing.T) {
		g := newGatedREST(t, pdp.ModeOff, "", "", true)
		want := g.do(http.MethodGet, legacy)
		if want != (answer{http.StatusUnauthorized, restRefusal}) {
			t.Fatalf("full-schema envelope: got %+v, want 401 %s", want, restRefusal)
		}
		if got := g.do(http.MethodGet, minted); got != want {
			t.Fatalf("minted envelope: got %+v, want the full-schema envelope's %+v", got, want)
		}
	})
}
