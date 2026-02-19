package eventbus

import "strings"

// TopicMatch checks whether a subscription pattern matches a given topic.
// Patterns support exact matching, single-segment wildcard (*), and
// multi-segment wildcard (#).
func TopicMatch(pattern, topic string) bool {
	if pattern == topic {
		return true
	}
	patParts := strings.Split(pattern, ".")
	topParts := strings.Split(topic, ".")
	return matchSegments(patParts, topParts)
}

func matchSegments(pattern, topic []string) bool {
	pi, ti := 0, 0
	for pi < len(pattern) && ti < len(topic) {
		switch pattern[pi] {
		case "#":
			if pi == len(pattern)-1 {
				return true
			}
			for t := ti; t <= len(topic); t++ {
				if matchSegments(pattern[pi+1:], topic[t:]) {
					return true
				}
			}
			return false
		case "*":
			pi++
			ti++
		default:
			if pattern[pi] != topic[ti] {
				return false
			}
			pi++
			ti++
		}
	}
	// Remaining pattern segments must all be # to match
	for pi < len(pattern) {
		if pattern[pi] != "#" {
			return false
		}
		pi++
	}
	return pi == len(pattern) && ti == len(topic)
}
