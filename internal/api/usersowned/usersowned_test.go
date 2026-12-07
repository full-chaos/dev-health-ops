package usersowned

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWriteAnswers409WithTheMovedOperationReason(t *testing.T) {
	recorder := httptest.NewRecorder()
	Write(recorder)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status %d, want 409", recorder.Code)
	}
	if body := recorder.Body.String(); body != `{"detail":{"message":"`+Message+`","reason":"operation_moved"}}` {
		t.Fatalf("body %q", body)
	}
}
