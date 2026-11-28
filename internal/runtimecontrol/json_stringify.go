package runtimecontrol

import "bytes"

var separatorEscapes = map[string]string{"\\u2028": "\u2028", "\\u2029": "\u2029"}

var storedFormEscapes = map[string]string{"\\u2028": "\u2028", "\\u2029": "\u2029", "\\u003c": "<", "\\u003e": ">", "\\u0026": "&"}

func RestoreJSONStringifySeparatorEscapes(encoded []byte) []byte {
	return restoreEncoderEscapes(encoded, separatorEscapes)
}

func restoreEncoderEscapes(encoded []byte, escapes map[string]string) []byte {
	result := make([]byte, 0, len(encoded))
	for offset := 0; offset < len(encoded); {
		next := bytes.IndexByte(encoded[offset:], '\\')
		if next < 0 {
			result = append(result, encoded[offset:]...)
			break
		}
		result = append(result, encoded[offset:offset+next]...)
		offset += next
		if offset+6 <= len(encoded) {
			if literal, ok := escapes[string(encoded[offset:offset+6])]; ok {
				precedingSlashes := 0
				for index := offset - 1; index >= 0 && encoded[index] == '\\'; index-- {
					precedingSlashes++
				}
				if precedingSlashes%2 == 0 {
					result = append(result, literal...)
					offset += 6
					continue
				}
			}
		}
		result = append(result, encoded[offset])
		offset++
	}
	return result
}
