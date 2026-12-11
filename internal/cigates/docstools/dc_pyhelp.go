package docstools

import (
	_ "embed"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall"

)

// Helpers shared by the ported docs candidate checks. Each one is a Python standard-library call the former scripts
// made (urllib.parse, html.unescape, str.lower, pathlib, posixpath.realpath, csv.writer, repr) and where Python and Go
// differ it either follows Python or refuses (D6129). Python 3.14.7 is the reference; the cases
// under testdata/ were recorded from it.

func dcHexVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// dcPathSuffix is PurePath.suffix of the last component of path (3.14: leading dots are skipped, then the last dot starts
// the suffix, so "a." has the suffix ".").
func dcPathSuffix(p string) string {
	parts := a1PathParts(p)
	if len(parts) == 0 || parts[len(parts)-1] == "/" {
		return ""
	}
	name := strings.TrimLeft(parts[len(parts)-1], ".")
	if i := strings.LastIndex(name, "."); i != -1 {
		return name[i:]
	}
	return ""
}

// dcJoin is Path / child for the str forms the scripts use: an absolute child replaces the parent, "." and empty
// components drop out (a1PathStr).
func dcJoin(parent, child string) string {
	if strings.HasPrefix(child, "/") || parent == "" {
		return a1PathStr(child)
	}
	if strings.HasSuffix(parent, "/") {
		return a1PathStr(parent + child)
	}
	return a1PathStr(parent + "/" + child)
}

// dcGetwd is os.getcwd(): the physical working directory from the getcwd system call. os.Getwd would give the logical $PWD
// a shell left after a cd through a symlink, and Path.resolve() would then differ from Python's.
func dcGetwd() (string, error) { return syscall.Getwd() }

// dcRealpath is posixpath.realpath(strict=False) of Python 3.14: the path made absolute, symlinks resolved, ".." taken
// from the resolved prefix, a symlink loop left as the link path. A path with a NUL is the ValueError of os.lstat.
func dcRealpath(filename string) (string, error) {
	if strings.IndexByte(filename, 0) >= 0 {
		return "", a1Exception{"ValueError", "lstat: embedded null character in path"}
	}
	rest := strings.Split(filename, "/")
	for i, j := 0, len(rest)-1; i < j; i, j = i+1, j-1 {
		rest[i], rest[j] = rest[j], rest[i]
	}
	const resolvedMarker = "\x00marker"
	partCount := len(rest)
	path := "/"
	if !strings.HasPrefix(filename, "/") {
		cwd, err := dcGetwd()
		if err != nil {
			return "", err
		}
		path = cwd
	}
	seen := map[string]*string{}
	for partCount > 0 {
		name := rest[len(rest)-1]
		rest = rest[:len(rest)-1]
		if name == resolvedMarker {
			link := rest[len(rest)-1]
			rest = rest[:len(rest)-1]
			resolved := path
			seen[link] = &resolved
			continue
		}
		partCount--
		if name == "" || name == "." {
			continue
		}
		if name == ".." {
			if i := strings.LastIndex(path, "/"); i > 0 {
				path = path[:i]
			} else {
				path = "/"
			}
			continue
		}
		newpath := path + "/" + name
		if path == "/" {
			newpath = path + name
		}
		st, err := os.Lstat(newpath)
		if err != nil || st.Mode()&os.ModeSymlink == 0 {
			path = newpath
			continue
		}
		if prev, ok := seen[newpath]; ok {
			if prev != nil {
				path = *prev
				continue
			}
			path = newpath
			continue
		}
		target, err := os.Readlink(newpath)
		if err != nil {
			path = newpath
			continue
		}
		if strings.HasPrefix(target, "/") {
			path = "/"
		}
		seen[newpath] = nil
		rest = append(rest, newpath, resolvedMarker)
		parts := strings.Split(target, "/")
		for i := len(parts) - 1; i >= 0; i-- {
			rest = append(rest, parts[i])
		}
		partCount += len(parts)
	}
	return path, nil
}

// dcResolve is Path.resolve() (3.14).
func dcResolve(p string) (string, error) { return dcRealpath(p) }

// dcRglob lists the entries under root whose name ends in suffix, as Path.rglob("*"+suffix) does (3.14): any kind of
// entry, directories reached through real directories only. The names are relative, "/"-separated, in Path order.
func dcRglob(root, suffix string) []string {
	var out []string
	var walk func(dir, rel string)
	walk = func(dir, rel string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range entries {
			name := rel + e.Name()
			if strings.HasSuffix(e.Name(), suffix) {
				out = append(out, name)
			}
			if e.Type().IsDir() {
				// the path stays as written (pathlib keeps ".."): the kernel resolves "link/../x" through the link, a lexical clean would not
				walk(dir+"/"+e.Name(), name+"/")
			}
		}
	}
	walk(root, "")
	sortPathsPy(out)
	return out
}

func sortPathsPy(paths []string) {
	sort.Slice(paths, func(i, j int) bool { return a1PartsLess(paths[i], paths[j]) })
}

// dcCSVRow is csv.writer(delimiter="\t").writerow: QUOTE_MINIMAL, "\r\n" line end.
func dcCSVRow(fields []string) string {
	parts := make([]string, len(fields))
	for i, f := range fields {
		if strings.ContainsAny(f, "\t\"\r\n") || (f == "" && len(fields) == 1) {
			f = `"` + strings.ReplaceAll(f, `"`, `""`) + `"`
		}
		parts[i] = f
	}
	return strings.Join(parts, "\t") + "\r\n"
}

// dcPyFloatRepr is repr(float).
func dcPyFloatRepr(f float64) string {
	switch {
	case math.IsNaN(f):
		return "nan"
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	case f == 0:
		if math.Signbit(f) {
			return "-0.0"
		}
		return "0.0"
	}
	e := strconv.FormatFloat(f, 'e', -1, 64)
	sign := ""
	if e[0] == '-' {
		sign, e = "-", e[1:]
	}
	mant, exp, _ := strings.Cut(e, "e")
	digits := strings.Replace(mant, ".", "", 1)
	x, _ := strconv.Atoi(exp)
	decpt := x + 1
	if decpt > -4 && decpt <= 16 {
		switch {
		case decpt <= 0:
			return sign + "0." + strings.Repeat("0", -decpt) + digits
		case decpt >= len(digits):
			return sign + digits + strings.Repeat("0", decpt-len(digits)) + ".0"
		default:
			return sign + digits[:decpt] + "." + digits[decpt:]
		}
	}
	out := digits[:1]
	if len(digits) > 1 {
		out += "." + digits[1:]
	}
	es := fmt.Sprintf("%+03d", decpt-1)
	return sign + out + "e" + es
}
