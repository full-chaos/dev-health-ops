package oauthgrant

import "reflect"

// NilActors reports whether a holds no actor check: a nil interface, or a nil
// value of a kind that can be nil. A struct value is never nil.
func NilActors(a Actors) bool {
	if a == nil {
		return true
	}
	switch v := reflect.ValueOf(a); v.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Func, reflect.Chan, reflect.Slice:
		return v.IsNil()
	}
	return false
}
