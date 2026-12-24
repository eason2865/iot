package readmodel

import (
	"encoding/json"
	"errors"
)

// Leave room below gRPC's default 4 MiB ceiling for the response and cursor.
// Budget both the original bytes carried by protobuf and the escaped HTTP
// representation. In particular, a single '&' expands to six JSON bytes.
const MaxListResponseBytes = 2 << 20
const ListContentBytes = MaxListResponseBytes - 4096

var ErrListItemTooLarge = errors.New("stored record exceeds the list response budget; operator repair is required")

type PageBudget struct{ used int }

func (b *PageBudget) Accept(bytes, count, limit int) (bool, error) {
	if count >= limit {
		return false, nil
	}
	if bytes > ListContentBytes-b.used {
		if count == 0 {
			return false, ErrListItemTooLarge
		}
		return false, nil
	}
	b.used += bytes
	return true, nil
}

func ListBytes(item any, stored int) int {
	encoded, err := json.Marshal(item)
	if err != nil {
		return MaxListResponseBytes
	}
	return max(len(encoded), stored) + 512
}
