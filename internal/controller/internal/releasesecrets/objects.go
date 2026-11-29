package releasesecrets

import "strings"

func mapSlice(value any) []map[string]any {
	switch typed := value.(type) {
	case []map[string]any:
		return typed
	case []any:
		out := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			if mapped, ok := item.(map[string]any); ok {
				out = append(out, mapped)
			}
		}
		return out
	default:
		return nil
	}
}

func objectStringField(obj map[string]any, key string) string {
	value, _ := obj[key].(string)
	return strings.TrimSpace(value)
}

func objectMapField(obj map[string]any, key string) map[string]any {
	value, _ := obj[key].(map[string]any)
	return value
}

func nestedObjectValue(root map[string]any, path ...string) any {
	var current any = root
	for _, part := range path {
		values, ok := current.(map[string]any)
		if !ok || values == nil {
			return nil
		}
		current = values[part]
	}
	return current
}

func objectStringMapValue(raw any) map[string]string {
	switch values := raw.(type) {
	case map[string]string:
		return values
	case map[string]any:
		out := make(map[string]string, len(values))
		for key, value := range values {
			if text, ok := value.(string); ok {
				out[key] = text
			}
		}
		return out
	default:
		return nil
	}
}
