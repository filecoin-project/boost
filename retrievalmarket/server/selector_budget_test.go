package server

import (
	"testing"

	selectorparse "github.com/ipld/go-ipld-prime/traversal/selector/parse"
)

func TestValidateSelectorComplexity(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		wantErr bool
	}{
		{
			name: "common match point",
			json: `{".":{}}`,
		},
		{
			name: "common match children",
			json: `{"a":{">":{".":{}}}}`,
		},
		{
			name: "common explore all recursively",
			json: `{"R":{"l":{"none":{}},":>":{"a":{">":{"@":{}}}}}}`,
		},
		{
			name: "finite single-edge recursion",
			json: `{"R":{"l":{"depth":30},":>":{"a":{">":{"@":{}}}}}}`,
		},
		{
			name: "explore fields and union",
			json: `{"f":{"f>":{"Links":{"a":{">":{".":{}}}},"Size":{".":{}}}}}`,
		},
		{
			name: "small finite two-edge recursion within budget",
			json: `{"R":{"l":{"depth":4},":>":{"a":{">":{"|":[{"@":{}},{"i":{"i":0,">":{"@":{}}}}]}}}}}`,
		},
		{
			name: "large depth with single edge",
			json: `{"R":{"l":{"depth":1000},":>":{"a":{">":{"@":{}}}}}}`,
		},
		{
			name: "shallow depth with duplicate edges",
			json: `{"R":{"l":{"depth":1},":>":{"a":{">":{"|":[{"@":{}},{"@":{}}]}}}}}`,
		},
		{
			name: "recursive selector matching union",
			json: `{"R":{"l":{"none":{}},":>":{"|":[{".":{}},{"a":{">":{"@":{}}}}]}}}`,
		},
		{
			name: "duplicate union members without recursion",
			json: `{"|":[{".":{}},{".":{}}]}`,
		},
		{
			name: "recursive edges in separate fields",
			json: `{"R":{"l":{"none":{}},":>":{"f":{"f>":{"Links":{"a":{">":{"@":{}}}},"Data":{"a":{">":{"@":{}}}}}}}}}`,
		},
		{
			name: "two-edge recursion at depth budget boundary",
			json: `{"R":{"l":{"depth":16},":>":{"a":{">":{"|":[{"@":{}},{"i":{"i":0,">":{"@":{}}}}]}}}}}`,
		},
		{
			name:    "unlimited recursion with duplicate edges",
			json:    `{"R":{"l":{"none":{}},":>":{"a":{">":{"|":[{"@":{}},{"@":{}}]}}}}}`,
			wantErr: true,
		},
		{
			name:    "unlimited recursion with distinct-matching edges",
			json:    `{"R":{"l":{"none":{}},":>":{"|":[{"@":{}},{"a":{">":{"@":{}}}}]}}}`,
			wantErr: true,
		},
		{
			name:    "finite depth two-edge recursion over budget",
			json:    `{"R":{"l":{"depth":30},":>":{"a":{">":{"|":[{"@":{}},{"i":{"i":0,">":{"@":{}}}}]}}}}}`,
			wantErr: true,
		},
		{
			name:    "two-edge recursion just over depth budget",
			json:    `{"R":{"l":{"depth":17},":>":{"a":{">":{"|":[{"@":{}},{"i":{"i":0,">":{"@":{}}}}]}}}}}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node, err := selectorparse.ParseJSONSelector(tc.json)
			if err != nil {
				t.Fatalf("parse selector: %v", err)
			}
			err = validateSelectorComplexity(node)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
