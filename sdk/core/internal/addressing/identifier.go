package addressing

import "unicode"

// NonBlank is the one definition of "non-empty" for a required string identifier in core: the value has at least one rune that is not Unicode white space.
// Accepted values are never trimmed or normalized. A UID is not an identifier in this sense: an empty UID means "absent", and a UID of white space is a present UID compared literally.
func NonBlank(s string) bool {
	for _, r := range s {
		if !unicode.IsSpace(r) {
			return true
		}
	}
	return false
}
