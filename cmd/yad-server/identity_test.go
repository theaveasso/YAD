package main

import "testing"

func TestNodeIDFromHostname(t *testing.T) {
	cases := []struct {
		hostname string
		wantID   int
		wantErr  bool
	}{
		{hostname: "yad-0", wantID: 0},
		{hostname: "yad-2", wantID: 2},
		{hostname: "my-db-yad-12", wantID: 12},
		{hostname: "yad", wantErr: true},
		{hostname: "yad-", wantErr: true},
		{hostname: "yad-x", wantErr: true},
		{hostname: "yad-2a", wantErr: true},
	}
	for _, testCase := range cases {
		id, err := nodeIDFromHostname(testCase.hostname)
		if testCase.wantErr {
			if err == nil {
				t.Errorf("nodeIDFromHostname(%q) = %d, want an error", testCase.hostname, id)
			}
			continue
		}
		if err != nil || id != testCase.wantID {
			t.Errorf("nodeIDFromHostname(%q) = %d, %v; want %d, nil", testCase.hostname, id, err, testCase.wantID)
		}
	}
}
