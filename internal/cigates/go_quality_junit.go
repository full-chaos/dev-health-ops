package cigates

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

// GoQualityJUnit audits the final testcase outcomes in a merged report when the Go quality legs passed.
func GoQualityJUnit(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("go-quality-junit", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	path := flags.String("report", "", "merged JUnit report")
	legsPassed := flags.String("legs-passed", "", "whether the Go quality legs passed")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *path == "" || (*legsPassed != "true" && *legsPassed != "false") {
		fmt.Fprintln(stderr, "usage: cigate go-quality-junit --report FILE --legs-passed=true|false")
		return 2
	}
	if *legsPassed == "false" {
		return 0
	}

	failures, err := goQualityJUnitFailures(*path)
	if err != nil {
		fmt.Fprintln(stdout, "::warning::Go quality JUnit audit could not read a well-formed merged report")
		return 0
	}
	if len(failures) == 0 {
		return 0
	}
	fmt.Fprintf(stdout, "FAIL go-quality-junit: count=%d cases=", len(failures))
	_ = json.NewEncoder(stdout).Encode(failures)
	return 1
}

func goQualityJUnitFailures(path string) ([][2]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var report struct {
		Suites []struct {
			Name  string `xml:"name,attr"`
			Cases []struct {
				Classname string    `xml:"classname,attr"`
				Name      string    `xml:"name,attr"`
				Failure   *struct{} `xml:"failure"`
				Error     *struct{} `xml:"error"`
			} `xml:"testcase"`
		} `xml:"testsuite"`
	}
	decoder := xml.NewDecoder(file)
	seenRoot := false
	invalidReport := errors.New("expected one testsuites root")
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			if seenRoot || token.Name.Local != "testsuites" {
				return nil, invalidReport
			}
			if err := decoder.DecodeElement(&report, &token); err != nil {
				return nil, err
			}
			seenRoot = true
		case xml.CharData:
			if strings.Trim(string(token), " \t\n\r") != "" {
				return nil, invalidReport
			}
		}
	}
	if !seenRoot {
		return nil, invalidReport
	}

	var failures [][2]string
	for _, suite := range report.Suites {
		// Each suite occurrence has its own attempt order, even when suite names match.
		finalFailures := make(map[[2]string]bool)
		for _, testcase := range suite.Cases {
			pkg := testcase.Classname
			if pkg == "" {
				pkg = suite.Name
			}
			key := [2]string{pkg, testcase.Name}
			finalFailures[key] = testcase.Failure != nil || testcase.Error != nil
		}
		for key, failed := range finalFailures {
			if failed {
				failures = append(failures, key)
			}
		}
	}
	sort.Slice(failures, func(i, j int) bool {
		if failures[i][0] != failures[j][0] {
			return failures[i][0] < failures[j][0]
		}
		return failures[i][1] < failures[j][1]
	})
	return failures, nil
}
