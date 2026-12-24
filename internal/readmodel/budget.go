package readmodel

import "errors"

// Leave room below gRPC's default 4 MiB ceiling for the response and cursor.
// Budget both the original bytes carried by protobuf and the escaped HTTP
// representation. In particular, a single '&' expands to six JSON bytes.
const MaxListResponseBytes = 2 << 20
const ListContentBytes = MaxListResponseBytes - 4096

var ErrListItemTooLarge = errors.New("stored record exceeds the list response budget; operator repair is required")
