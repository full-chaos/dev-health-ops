package venueoracle

import "github.com/full-chaos/dev-health-ops/internal/testsupport/jsonraw"

// EqualJSONTokens is jsonraw.EqualJSONTokens.
func EqualJSONTokens(a, b []byte) (bool, string) { return jsonraw.EqualJSONTokens(a, b) }

// RawSubtree is jsonraw.RawSubtree.
func RawSubtree(body []byte, path []string) ([]byte, bool) { return jsonraw.RawSubtree(body, path) }

// RemoveMembers is jsonraw.RemoveMembers.
func RemoveMembers(body []byte, paths [][]string) ([]byte, error) {
	return jsonraw.RemoveMembers(body, paths)
}
