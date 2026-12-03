package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestGroupWithProtectedWordAndUncleanCharStaysMaskedAfterLeafPlaceholder(t *testing.T) {
	secret, _ := syntheticKeys()
	const value = "mv482913"
	for name, build := range map[string]func(*bytes.Buffer) *slog.Logger{
		"json": func(b *bytes.Buffer) *slog.Logger { return NewJSON(b, slog.LevelInfo) },
		"stacked": func(b *bytes.Buffer) *slog.Logger {
			return slog.New(WithValueRedaction(NewJSON(b, slog.LevelInfo).Handler(), func(s string) string { return s }))
		},
	} {
		for order, emit := range map[string]func(*slog.Logger){
			"leaf-first": func(l *slog.Logger) {
				l.Info("event", secret, "x", slog.Group("password https://db.example.test", "value", value))
			},
			"group-first": func(l *slog.Logger) {
				l.Info("event", slog.Group("password https://db.example.test", "value", value), secret, "x")
			},
			"group-alone": func(l *slog.Logger) { l.Info("event", slog.Group("password https://db.example.test", "value", value)) },
			"record-nested": func(l *slog.Logger) {
				l.Info("event", slog.Group("outer", slog.Group("inner", slog.Group("password https://db.example.test", "value", value))))
			},
			"record-nested-members": func(l *slog.Logger) {
				l.Info("event", slog.Group("password https://db.example.test", slog.Group("sub", "value", value)))
			},
			"with-nested": func(l *slog.Logger) {
				l.With(slog.Group("outer", slog.Group("password https://db.example.test", "value", value))).Info("event")
			},
			"withgroup-deep": func(l *slog.Logger) {
				l.WithGroup("outer").WithGroup("inner").WithGroup("password https://db.example.test").Info("event", "value", value)
			},
			"withgroup-record": func(l *slog.Logger) {
				l.WithGroup("password https://db.example.test").Info("event", "value", value)
			},
			"withgroup-with": func(l *slog.Logger) {
				l.WithGroup("password https://db.example.test").With("value", value).Info("event")
			},
			"withgroup-nested": func(l *slog.Logger) {
				l.WithGroup("password https://db.example.test").WithGroup("sub").Info("event", "value", value)
			},
			"withgroup-leaf-first": func(l *slog.Logger) {
				l.With(secret, "x").WithGroup("password https://db.example.test").Info("event", "value", value)
			},
		} {
			t.Run(name+"/"+order, func(t *testing.T) {
				var buf bytes.Buffer
				emit(build(&buf))
				if strings.Contains(buf.String(), value) {
					t.Errorf("member of a protected group name is not masked: %q", buf.String())
				}
			})
		}
	}
}
