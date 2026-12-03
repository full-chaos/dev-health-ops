package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// The run Boundary matches a twice-encoded value before the JSON handler decodes the
// text, so no decoded fragment of it is left for the registry pass to miss.
func TestRunBoundaryCoversATwiceEncodedValueBeforeDecode(t *testing.T) {
	boundary := secrets.NewBoundaryWith("", secrets.TrimmedSpellings("syn/token+abc")...)
	var buffer bytes.Buffer
	logger := slog.New(WithValueRedaction(NewJSON(&buffer, slog.LevelInfo).Handler(), boundary.RedactText))
	logger.Info("provider echo twice syn%252Ftoken%252Babc", "detail", "syn%252Ftoken%252Babc")
	if out := buffer.String(); strings.Contains(out, "syn/") || strings.Contains(out, "abc") || strings.Count(out, "[REDACTED]") != 2 {
		t.Errorf("log line keeps part of the value: %s", out)
	}
}
