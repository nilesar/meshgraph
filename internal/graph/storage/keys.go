package storage

import "bytes"

// Pebble key namespaces (0x00 delimiter is forbidden inside IDs/labels/properties):
//   V\x00{vertexID}                        -> JSON-encoded model.Vertex
//   E\x00{edgeID}                          -> JSON-encoded model.Edge
//   O\x00{sourceID}\x00{edgeID}            -> empty (forward adjacency index)
//   I\x00{targetID}\x00{edgeID}            -> empty (reverse adjacency index)
//   L\x00{label}\x00{vertexID}             -> empty (label secondary index)
//   P\x00{key}\x00{value}\x00{vertexID}    -> empty (property secondary index)
//   M\x00version                           -> 8-byte BigEndian uint64 graph version

func vertexKey(id string) []byte {
	return buildKey('V', id)
}

func edgeKey(id string) []byte {
	return buildKey('E', id)
}

func outAdjPrefix(sourceID string) []byte {
	return buildPrefix('O', sourceID)
}

func outAdjKey(sourceID, edgeID string) []byte {
	return buildCompositeKey('O', sourceID, edgeID)
}

func inAdjPrefix(targetID string) []byte {
	return buildPrefix('I', targetID)
}

func inAdjKey(targetID, edgeID string) []byte {
	return buildCompositeKey('I', targetID, edgeID)
}

func labelPrefix(label string) []byte {
	return buildPrefix('L', label)
}

func labelKey(label, vertexID string) []byte {
	return buildCompositeKey('L', label, vertexID)
}

func propPrefix(key, value string) []byte {
	buf := make([]byte, 0, 4+len(key)+len(value))
	buf = append(buf, 'P', 0x00)
	buf = append(buf, key...)
	buf = append(buf, 0x00)
	buf = append(buf, value...)
	buf = append(buf, 0x00)
	return buf
}

func propKey(key, value, vertexID string) []byte {
	buf := make([]byte, 0, 4+len(key)+len(value)+len(vertexID))
	buf = append(buf, 'P', 0x00)
	buf = append(buf, key...)
	buf = append(buf, 0x00)
	buf = append(buf, value...)
	buf = append(buf, 0x00)
	buf = append(buf, vertexID...)
	return buf
}

func metaVersionKey() []byte {
	return []byte("M\x00version")
}

func buildKey(ns byte, id string) []byte {
	buf := make([]byte, 0, 2+len(id))
	buf = append(buf, ns, 0x00)
	buf = append(buf, id...)
	return buf
}

func buildPrefix(ns byte, id string) []byte {
	buf := make([]byte, 0, 3+len(id))
	buf = append(buf, ns, 0x00)
	buf = append(buf, id...)
	buf = append(buf, 0x00)
	return buf
}

func buildCompositeKey(ns byte, part1, part2 string) []byte {
	buf := make([]byte, 0, 3+len(part1)+len(part2))
	buf = append(buf, ns, 0x00)
	buf = append(buf, part1...)
	buf = append(buf, 0x00)
	buf = append(buf, part2...)
	return buf
}

// extractTrailingID copies the suffix after prefix into an immutable string so it
// stays valid after iter.Next() overwrites Pebble's internal key buffer.
func extractTrailingID(fullKey, prefix []byte) string {
	return string(bytes.TrimPrefix(fullKey, prefix))
}

// prefixUpperBound returns the exclusive upper bound for a Pebble prefix scan
// by incrementing the rightmost byte less than 0xff.
func prefixUpperBound(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
