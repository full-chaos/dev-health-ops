package affected

import (
	"strings"
	"testing"
)

func flagNames(names ...string) map[string]bool {
	set := map[string]bool{}
	for _, n := range names {
		set[n] = true
	}
	return set
}

func TestPlanReadsFlagRefusal(t *testing.T) {
	cases := []struct {
		name string
		set  map[string]bool
		want string
	}{
		{"budget_alone", flagNames("root", "reach-budget-mib"), "--reach-budget-mib is skipped without --reach-store-out or --reach-assert"},
		{"budget_with_print_tables", flagNames("root", "print-tables", "reach-budget-mib"), "--reach-budget-mib is skipped by --print-tables"},
		{"budget_with_print_reach_key", flagNames("root", "print-reach-key", "reach-budget-mib"), "--reach-budget-mib is skipped by --print-reach-key"},
		{"budget_with_list_spreads", flagNames("root", "list-unresolved-spreads", "reach-budget-mib"), "--reach-budget-mib is skipped by --list-unresolved-spreads"},
		{"tables_and_key", flagNames("root", "print-tables", "print-reach-key"), "--print-tables and --print-reach-key are both diagnostics"},
		{"tables_and_spreads", flagNames("root", "print-tables", "list-unresolved-spreads"), "--print-tables and --list-unresolved-spreads are both diagnostics"},
		{"key_and_spreads", flagNames("root", "print-reach-key", "list-unresolved-spreads"), "--print-reach-key and --list-unresolved-spreads are both diagnostics"},
		{"all_three", flagNames("root", "print-tables", "print-reach-key", "list-unresolved-spreads"), "--print-tables and --print-reach-key and --list-unresolved-spreads are both diagnostics"},
		{"tables_dir_with_key", flagNames("root", "tables", "print-reach-key"), "--tables is skipped by --print-reach-key"},
		{"tables_dir_with_spreads", flagNames("root", "tables", "list-unresolved-spreads"), "--tables is skipped by --list-unresolved-spreads"},
		{"store_sha_alone", flagNames("root", "reach-store-sha"), "--reach-store-sha is skipped without --reach-assert"},
		{"golist_alone", flagNames("root", "golist"), "--golist is skipped without --reach-assert"},
		{"golist_integration_alone", flagNames("root", "golist-integration"), "--golist-integration is skipped without --reach-assert"},
		{"merge_base_with_store_out", flagNames("root", "reach-store-out", "merge-base"), "--merge-base is skipped without --reach-assert"},
		{"merge_base_with_diagnostic", flagNames("root", "print-tables", "merge-base"), "--merge-base is skipped without --reach-assert"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := planReadsFlagRefusal(c.set); !strings.Contains(got, c.want) {
				t.Errorf("planReadsFlagRefusal = %q, want it to contain %q", got, c.want)
			}
		})
	}
}

func TestPlanReadsFlagRefusalKeepsInTreeForms(t *testing.T) {
	cases := []struct {
		name string
		set  map[string]bool
	}{
		{"plain_guard", flagNames("root")},
		{"plain_guard_with_tables_dir", flagNames("root", "tables")},
		{"print_tables", flagNames("root", "print-tables")},
		{"print_tables_with_tables_dir", flagNames("root", "print-tables", "tables")},
		{"print_reach_key", flagNames("root", "print-reach-key")},
		{"list_unresolved_spreads", flagNames("root", "list-unresolved-spreads")},
		{"store_out", flagNames("root", "reach-store-out")},
		{"store_out_with_budget", flagNames("root", "reach-store-out", "reach-budget-mib")},
		{"assert_full_form", flagNames("root", "reach-assert", "reach-store-sha", "merge-base", "golist", "golist-integration")},
		{"assert_with_budget", flagNames("root", "reach-assert", "reach-store-sha", "golist", "reach-budget-mib")},
		{"store_out_and_assert", flagNames("root", "reach-store-out", "reach-assert", "reach-store-sha", "golist")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := planReadsFlagRefusal(c.set); got != "" {
				t.Errorf("planReadsFlagRefusal = %q, want no refusal", got)
			}
		})
	}
}
