package config

import "testing"

func TestListFallsBackForBlankEntries(t *testing.T) {
	t.Setenv("STREAMFORGE_TEST_LIST", " , , ")

	got := List("STREAMFORGE_TEST_LIST", []string{"default"})
	if len(got) != 1 || got[0] != "default" {
		t.Fatalf("List() = %v, want [default]", got)
	}
}
