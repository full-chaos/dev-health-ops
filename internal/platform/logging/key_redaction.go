package logging

import (
	"context"
	"log/slog"
)

// keyScrubber wraps a handler so that every attribute key and group name passes the shared key rule (KeyClean) before the
// inner handler writes it. ReplaceAttr cannot do this: it never sees a group name as a key, so a wrapper is the one place
// that covers leaf keys, group names, With attributes and WithGroup. A LogValuer is resolved once here and the resolved
// value is what the inner handler receives, so a value that changes between calls cannot reach it unscrubbed.
// level records which placeholders a With call already wrote at the current group level.
type keyScrubber struct {
	inner slog.Handler
	level placeholderLevel
	// mask is set under a WithGroup whose original name was protected and unclean: the placeholder name that replaces it
	// carries no protected word, so every later leaf value is hidden here.
	mask bool
}

// placeholderLevel tracks the reserved names claimed at one group level: any entry named RedactedKeyName (a leaf or a
// group), and whether that entry is a leaf. A leaf placeholder and a group cannot share the name in one object, so a group
// that arrives after a leaf placeholder is written as RedactedGroupName and keeps its members.
type placeholderLevel struct {
	claimed bool
	leaf    bool
	group   bool
}

func (h keyScrubber) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h keyScrubber) Handle(ctx context.Context, record slog.Record) error {
	dirty := false
	record.Attrs(func(attr slog.Attr) bool {
		dirty = dirty || attrNeedsKeyScrub(attr)
		return !dirty
	})
	if !dirty && !h.level.claimed && !h.mask {
		return h.inner.Handle(ctx, record)
	}
	attrs := make([]slog.Attr, 0, record.NumAttrs())
	record.Attrs(func(attr slog.Attr) bool {
		attrs = append(attrs, attr)
		return true
	})
	scrubbed := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	out, _ := scrubAttrKeys(attrs, h.level)
	if h.mask {
		out = maskGroupMembers(out)
	}
	scrubbed.AddAttrs(out...)
	return h.inner.Handle(ctx, scrubbed)
}

func (h keyScrubber) WithAttrs(attrs []slog.Attr) slog.Handler {
	scrubbed, level := scrubAttrKeys(attrs, h.level)
	if h.mask {
		scrubbed = maskGroupMembers(scrubbed)
	}
	return keyScrubber{inner: h.inner.WithAttrs(scrubbed), level: level, mask: h.mask}
}

func (h keyScrubber) WithGroup(name string) slog.Handler {
	mask := h.mask
	if !KeyClean(name) {
		mask = mask || protectedKeyCached(name)
		name = RedactedKeyName
		if h.level.leaf {
			name = RedactedGroupName
		}
	}
	return keyScrubber{inner: h.inner.WithGroup(name), mask: mask}
}

func attrNeedsKeyScrub(attr slog.Attr) bool {
	if !KeyClean(attr.Key) {
		return true
	}
	switch attr.Value.Kind() {
	case slog.KindLogValuer:
		return true
	case slog.KindGroup:
		for _, member := range attr.Value.Group() {
			if attrNeedsKeyScrub(member) {
				return true
			}
		}
	}
	return false
}

// scrubAttrKeys returns attrs with every unclean key (leaf or group name, at any depth) replaced by RedactedKeyName and
// every LogValuer resolved. A leaf under a replaced key has its value hidden. Placeholders at one level collapse to the
// first; level is what the level already holds. A reserved-name group after a leaf placeholder is renamed RedactedGroupName
// (one per level), so the object has no duplicate key and the group's members are kept. The level after the attrs is returned.
func scrubAttrKeys(attrs []slog.Attr, level placeholderLevel) ([]slog.Attr, placeholderLevel) {
	attrs = flattenInlineGroups(attrs)
	out := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		next := scrubAttrKey(attr)
		isGroup := next.Value.Kind() == slog.KindGroup
		switch {
		case next.Key == RedactedKeyName && isGroup && level.leaf:
			if level.group {
				continue
			}
			next.Key = RedactedGroupName
			level.group = true
		case next.Key == RedactedKeyName:
			if level.claimed {
				continue
			}
			level.claimed = true
			level.leaf = !isGroup
		}
		out = append(out, next)
	}
	return out, level
}

// maskGroupMembers hides every leaf value under a group whose original name was protected: the placeholder name that
// replaces it carries no protected word, so the handler's group-name check can no longer hide them.
func maskGroupMembers(members []slog.Attr) []slog.Attr {
	out := make([]slog.Attr, 0, len(members))
	for _, member := range members {
		if member.Value.Kind() == slog.KindGroup {
			out = append(out, slog.Attr{Key: member.Key, Value: slog.GroupValue(maskGroupMembers(member.Value.Group())...)})
			continue
		}
		out = append(out, slog.String(member.Key, redacted))
	}
	return out
}

func scrubAttrKey(attr slog.Attr) slog.Attr {
	clean := KeyClean(attr.Key)
	value := attr.Value.Resolve()
	if value.Kind() == slog.KindGroup {
		members, _ := scrubAttrKeys(value.Group(), placeholderLevel{})
		key := attr.Key
		if !clean {
			key = RedactedKeyName
			if protectedKeyCached(attr.Key) {
				members = maskGroupMembers(members)
			}
		}
		return slog.Attr{Key: key, Value: slog.GroupValue(members...)}
	}
	if clean {
		return slog.Attr{Key: attr.Key, Value: value}
	}
	return slog.String(RedactedKeyName, redacted)
}

// flattenInlineGroups replaces every empty-name group by its members, resolving LogValuers on the way: the handlers write
// such a group into the enclosing level, so placeholder collapsing has to count it there.
func flattenInlineGroups(attrs []slog.Attr) []slog.Attr {
	out := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		value := attr.Value.Resolve()
		if value.Kind() == slog.KindGroup && attr.Key == "" {
			out = append(out, flattenInlineGroups(value.Group())...)
			continue
		}
		out = append(out, slog.Attr{Key: attr.Key, Value: value})
	}
	return out
}
