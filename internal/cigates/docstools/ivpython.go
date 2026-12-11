package docstools

// Python 3.14 semantics the validate-inventory-review port relies on: pathlib path strings, UTF-8 decoding errors
// and OSError lines.

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// a1Exception is an uncaught Python exception: the verb prints "Kind: msg" (the last part of the traceback) and exits 1.
// ivStricter is a refusal where Python went on (documented in testdata/README.md).
func ivStricter(msg string) a1Exception {
	return a1Exception{"cigate", "refused (stricter than the Python checker): " + msg}
}

func strp(s string) *string { return &s }

// ---- pathlib ----

// ivPath is str(PurePosixPath(p)).
func ivPath(p string) string {
	root := ""
	switch {
	case strings.HasPrefix(p, "//") && !strings.HasPrefix(p, "///"):
		root = "//"
	case strings.HasPrefix(p, "/"):
		root = "/"
	}
	var parts []string
	for _, s := range strings.Split(p, "/") {
		if s != "" && s != "." {
			parts = append(parts, s)
		}
	}
	if len(parts) == 0 {
		if root != "" {
			return root
		}
		return "."
	}
	return root + strings.Join(parts, "/")
}

// ivJoin is str(Path(dir) / name) for a plain name.
func ivJoin(dir, name string) string {
	d := ivPath(dir)
	switch {
	case d == ".":
		return name
	case strings.HasSuffix(d, "/"):
		return d + name
	}
	return d + "/" + name
}

func ivSplitName(p string) (dir, name string) {
	s := ivPath(p)
	if s == "." || strings.Trim(s, "/") == "" {
		return s, ""
	}
	if i := strings.LastIndex(s, "/"); i >= 0 {
		return s[:i+1], s[i+1:]
	}
	return "", s
}

func ivEmptyName(p string) a1Exception {
	return a1Exception{"ValueError", "PosixPath(" + pythonparity.StrRepr(ivPath(p)) + ") has an empty name"}
}

// ivWithSuffix is str(Path(p).with_suffix(suffix)) on Python 3.14: the suffix is os.path.splitext's (a trailing "."
// counts; leading dots do not).
func ivWithSuffix(p, suffix string) (string, error) {
	dir, name := ivSplitName(p)
	if name == "" {
		return "", ivEmptyName(p)
	}
	if i := strings.LastIndex(name, "."); strings.Trim(name[:max(i, 0)], ".") != "" {
		name = name[:i]
	}
	return dir + name + suffix, nil
}

// ivWithName is str(Path(p).with_name(name)).
func ivWithName(p, name string) (string, error) {
	dir, old := ivSplitName(p)
	if old == "" {
		return "", ivEmptyName(p)
	}
	return dir + name, nil
}

// ---- I/O errors ----

// ivOSError is the exception an open/read/write failure raises.
func ivOSError(err error) a1Exception {
	var pe *fs.PathError
	if !errors.As(err, &pe) {
		return a1Exception{"OSError", err.Error()}
	}
	at := ": " + pythonparity.StrRepr(pe.Path)
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return a1Exception{"OSError", err.Error()}
	}
	kinds := map[syscall.Errno]string{
		syscall.ENOENT: "FileNotFoundError", syscall.EISDIR: "IsADirectoryError", syscall.EACCES: "PermissionError",
		syscall.EPERM: "PermissionError", syscall.ENOTDIR: "NotADirectoryError",
	}
	kind, ok := kinds[errno]
	if !ok {
		kind = "OSError"
	}
	msg := errno.Error()
	if msg != "" {
		msg = strings.ToUpper(msg[:1]) + msg[1:]
	}
	return a1Exception{kind, fmt.Sprintf("[Errno %d] %s%s", int(errno), msg, at)}
}

// ivDecodeUTF8 is bytes.decode("utf-8") (strict): the UnicodeDecodeError CPython raises for the first bad sequence.
func ivDecodeUTF8(raw []byte) (string, error) {
	if utf8.Valid(raw) {
		return string(raw), nil
	}
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < 0x80 {
			i++
			continue
		}
		var n int
		lo, hi := byte(0x80), byte(0xbf)
		switch {
		case b >= 0xc2 && b <= 0xdf:
			n = 1
		case b == 0xe0:
			n, lo = 2, 0xa0
		case b >= 0xe1 && b <= 0xec, b == 0xee, b == 0xef:
			n = 2
		case b == 0xed:
			n, hi = 2, 0x9f
		case b == 0xf0:
			n, lo = 3, 0x90
		case b >= 0xf1 && b <= 0xf3:
			n = 3
		case b == 0xf4:
			n, hi = 3, 0x8f
		default:
			return "", ivUnicodeDecode(raw, i, i+1, "invalid start byte")
		}
		for k := 1; k <= n; k++ {
			if i+k >= len(raw) {
				return "", ivUnicodeDecode(raw, i, len(raw), "unexpected end of data")
			}
			c := raw[i+k]
			if k == 1 && (c < lo || c > hi) || k > 1 && (c < 0x80 || c > 0xbf) {
				return "", ivUnicodeDecode(raw, i, i+k, "invalid continuation byte")
			}
		}
		i += n + 1
	}
	return "", a1Exception{"UnicodeDecodeError", "'utf-8' codec can't decode"}
}

func ivUnicodeDecode(raw []byte, start, end int, reason string) a1Exception {
	if end-start == 1 {
		return a1Exception{"UnicodeDecodeError", fmt.Sprintf("'utf-8' codec can't decode byte 0x%02x in position %d: %s", raw[start], start, reason)}
	}
	return a1Exception{"UnicodeDecodeError", fmt.Sprintf("'utf-8' codec can't decode bytes in position %d-%d: %s", start, end-1, reason)}
}
