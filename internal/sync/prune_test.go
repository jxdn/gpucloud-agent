package sync

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanPrune(t *testing.T) {
	d := func(n string) objRef { return objRef{Kind: "Deployment", Namespace: ns, Name: n} }
	s := func(n string) objRef { return objRef{Kind: "Service", Namespace: ns, Name: n} }
	tests := []struct {
		name              string
		existing, desired []objRef
		want              []objRef
	}{
		{name: "nothing exists", desired: []objRef{d("inf-a"), s("inf-a")}},
		{name: "nothing desired prunes all", existing: []objRef{s("inf-b"), d("inf-a"), s("inf-a")}, want: []objRef{d("inf-a"), s("inf-a"), s("inf-b")}},
		{name: "in sync", existing: []objRef{d("inf-a"), s("inf-a")}, desired: []objRef{s("inf-a"), d("inf-a")}},
		{name: "removed endpoint", existing: []objRef{d("inf-a"), s("inf-a"), d("inf-b"), s("inf-b")}, desired: []objRef{d("inf-a"), s("inf-a")}, want: []objRef{d("inf-b"), s("inf-b")}},
		{name: "kind matters, not just the name", existing: []objRef{d("inf-a"), s("inf-a")}, desired: []objRef{d("inf-a")}, want: []objRef{s("inf-a")}},
		{name: "desired but missing is not pruned", existing: []objRef{d("inf-c")}, desired: []objRef{d("inf-a")}, want: []objRef{d("inf-c")}},
		{name: "duplicates listed once", existing: []objRef{d("inf-z"), d("inf-z")}, want: []objRef{d("inf-z")}},
		{name: "sorted by kind then name", existing: []objRef{s("b"), d("b"), s("a"), d("a")}, want: []objRef{d("a"), d("b"), s("a"), s("b")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, planPrune(tt.existing, tt.desired))
		})
	}
}
