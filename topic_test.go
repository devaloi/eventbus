package eventbus

import (
	"testing"
)

func TestTopicMatch(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		topic   string
		want    bool
	}{
		// Exact matches
		{"exact match", "user.created", "user.created", true},
		{"exact no match", "user.created", "user.updated", false},
		{"exact single segment", "user", "user", true},
		{"exact single no match", "user", "order", false},

		// Single wildcard (*)
		{"wildcard single segment", "user.*", "user.created", true},
		{"wildcard single segment alt", "user.*", "user.updated", true},
		{"wildcard no match multi-segment", "user.*", "user.profile.updated", false},
		{"wildcard middle", "user.*.email", "user.john.email", true},
		{"wildcard middle no match", "user.*.email", "user.john.phone", false},
		{"wildcard at start", "*.created", "user.created", true},
		{"wildcard at start no match", "*.created", "user.updated", false},

		// Multi-segment wildcard (#)
		{"hash matches rest", "user.#", "user.created", true},
		{"hash matches multi-segment", "user.#", "user.profile.updated", true},
		{"hash matches many segments", "user.#", "user.a.b.c.d", true},
		{"hash at end single", "user.#", "user.x", true},
		{"hash no match different prefix", "order.#", "user.created", false},
		{"hash only", "#", "user.created", true},
		{"hash only single", "#", "anything", true},
		{"hash only multi", "#", "a.b.c.d.e", true},

		// Edge cases
		{"empty pattern vs empty topic", "", "", true},
		{"pattern longer", "user.created.extra", "user.created", false},
		{"topic longer", "user", "user.created", false},
		{"wildcard exact length", "*", "user", true},
		{"wildcard single vs multi", "*", "user.created", false},
		{"hash after segments", "a.b.#", "a.b.c.d", true},
		{"mixed wildcard and hash", "user.*.#", "user.john.email.verified", true},
		{"mixed wildcard and hash short", "user.*.#", "user.john.email", true},
		{"mixed wildcard and hash min", "user.*.#", "user.john", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TopicMatch(tt.pattern, tt.topic)
			if got != tt.want {
				t.Errorf("TopicMatch(%q, %q) = %v, want %v", tt.pattern, tt.topic, got, tt.want)
			}
		})
	}
}
