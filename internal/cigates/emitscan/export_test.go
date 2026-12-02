package emitscan

import (
	"go/parser"
	"go/token"
)

// SetWorkBudget lets a test shrink the work budget; the returned function restores it.
func SetWorkBudget(base, perNode int) func() {
	oldBase, oldPerNode := workBase, workPerNode
	workBase, workPerNode = base, perNode
	return func() { workBase, workPerNode = oldBase, oldPerNode }
}

// ScanSteps scans one source file as a package and returns the work the scan charged to its budget, and whether the budget ran out.
func ScanSteps(source string) (steps int, over bool, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "sample.go", source, 0)
	if err != nil {
		return 0, false, err
	}
	info := packageInfo([]parsedFile{{rel: "sample.go", fset: fset, file: file, imports: importNames(file)}})
	scanFile(parsedFile{rel: "sample.go", fset: fset, file: file, imports: importNames(file)}, info)
	return info.budget.used, info.budget.over, nil
}
