package oauthgrant

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/acrmint"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

type guardActor struct{}

func (*guardActor) ImpersonatingActor(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

type funcActor func()

func (funcActor) ImpersonatingActor(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

type mapActor map[string]bool

func (mapActor) ImpersonatingActor(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

type chanActor chan struct{}

func (chanActor) ImpersonatingActor(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

type sliceActor []bool

func (sliceActor) ImpersonatingActor(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

func TestNilActorsTable(t *testing.T) {
	var typedNil *guardActor
	var nilFunc funcActor
	var nilMap mapActor
	var nilChan chanActor
	var nilSlice sliceActor
	for _, tc := range []struct {
		name   string
		actors Actors
		want   bool
	}{
		{"a nil interface", nil, true},
		{"a typed nil pointer", typedNil, true},
		{"a non-nil pointer", &guardActor{}, false},
		{"a struct value", acrmint.PGImpersonation{}, false},
		{"a nil func", nilFunc, true},
		{"a func", funcActor(func() {}), false},
		{"a nil map", nilMap, true},
		{"a map", mapActor{}, false},
		{"a nil chan", nilChan, true},
		{"a chan", make(chanActor), false},
		{"a nil slice", nilSlice, true},
		{"a slice", sliceActor{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NilActors(tc.actors); got != tc.want {
				t.Fatalf("NilActors = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewRefusesATypedNilActorCheck(t *testing.T) {
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	var typedNil *guardActor
	cfg := Config{Pool: &pgxpool.Pool{}, Schema: schema, Sessions: &session.Store{}, Actors: typedNil}
	if _, err := New(cfg); err == nil {
		t.Fatal("the store built with a typed nil actor check")
	}
	cfg.Actors = &guardActor{}
	if _, err := New(cfg); err != nil {
		t.Fatalf("the store did not build with an actor check: %v", err)
	}
}
