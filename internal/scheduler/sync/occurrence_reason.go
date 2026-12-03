package sync

import (
	"regexp"
)

// occurrenceDetailMaxRunes is the width of scheduled_sync_occurrences.reconcile_error_detail.
const occurrenceDetailMaxRunes = 256

// invalidPlanClassText is stored when an invalid plan carries no allow-listed reason: other
// ErrInvalidPlan wraps name source, unit or run ids, or carry a driver's error text.
const invalidPlanClassText = "invalid scheduled sync plan"

// planCapReason is the one invalid-plan text stored as given: counts and a cap, no ids. It is
// anchored on the whole error text, so a wrap that adds anything around it falls back to the class text.
var planCapReason = regexp.MustCompile(`^invalid scheduled sync plan: (plan has [0-9]+ units over cap [0-9]+)$`)

func invalidPlanReason(err error) string {
	if err != nil {
		if match := planCapReason.FindStringSubmatch(err.Error()); match != nil {
			return truncateRunes(match[1], occurrenceDetailMaxRunes)
		}
	}
	return invalidPlanClassText
}

// occurrenceClassText is the fixed reason stored with a retryable or exhausted code. It never
// carries the planner's error text, which can hold ids or connection details.
func occurrenceClassText(code string) string {
	switch code {
	case OccurrenceErrorIneligible:
		return "occurrence not eligible"
	case OccurrenceErrorRetryExhausted:
		return "retry attempts exhausted"
	case OccurrenceErrorInvalidPlan:
		return invalidPlanClassText
	default:
		return "planner error"
	}
}

func truncateRunes(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit])
}
