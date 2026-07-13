package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFilterGtidToServedDomains(t *testing.T) {
	tests := []struct {
		name      string
		pos       string
		servedPos string
		expected  string
		wantErr   bool
	}{
		{
			// The 1236 repro: replica carries a prior primary's domain (1) and its own (2); the new
			// primary serves only domain 0. Keep the replica's own domain-0 position, drop 1 and 2.
			name:      "sheds foreign domains, keeps replica's own served-domain position",
			pos:       "0-10-15,1-20-62,2-30-7388",
			servedPos: "0-10-67",
			expected:  "0-10-15",
		},
		{
			name:      "keeps multiple served domains",
			pos:       "0-10-15,1-20-62,2-30-7388",
			servedPos: "0-10-67,1-20-100",
			expected:  "0-10-15,1-20-62",
		},
		{
			name:      "all domains foreign yields empty",
			pos:       "2-30-7388",
			servedPos: "0-10-67",
			expected:  "",
		},
		{
			name:      "empty replica position stays empty",
			pos:       "",
			servedPos: "0-10-67",
			expected:  "",
		},
		{
			name:      "empty served position sheds everything",
			pos:       "0-10-15,1-20-62",
			servedPos: "",
			expected:  "",
		},
		{
			name:      "both empty",
			pos:       "",
			servedPos: "",
			expected:  "",
		},
		{
			name:      "invalid replica position",
			pos:       "0-10-15,2-211-18359-extra",
			servedPos: "0-10-67",
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := filterGtidToServedDomains(tt.pos, tt.servedPos)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}
