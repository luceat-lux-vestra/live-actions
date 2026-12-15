package models

import "unicode/utf8"

// NativeStateFilterLimit bounds native check/status filters by Unicode code points.
const NativeStateFilterLimit = 128

// ValidNativeStateFilter preserves unknown provider values and rejects malformed UTF-8.
func ValidNativeStateFilter(value string) bool {
	return len(value) <= NativeStateFilterLimit*utf8.UTFMax &&
		utf8.ValidString(value) && utf8.RuneCountInString(value) <= NativeStateFilterLimit
}
