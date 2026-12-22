package domain

import "strings"

// ReservedTopicPrefix is the topic namespace owned by the platform
// (invocations, results, dead letters, audit). Functions can neither
// declare nor publish to topics inside it.
const ReservedTopicPrefix = "cs."

// IsReservedTopic reports whether topic, or a manifest topic pattern,
// belongs to the platform namespace.
func IsReservedTopic(topic string) bool {
	return strings.HasPrefix(strings.TrimSpace(topic), ReservedTopicPrefix)
}
