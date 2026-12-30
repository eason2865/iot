package console

import (
	"errors"
	"io"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const protoRequestLimit = 32 << 10

func protoBody(w http.ResponseWriter, r *http.Request, m proto.Message) bool {
	return decodeProtoBody(w, r, m, protoRequestLimit)
}
func decodeProtoBody(w http.ResponseWriter, r *http.Request, m proto.Message, limit int64) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		http.Error(w, "请求体过大，请减少单次提交的数据量", http.StatusRequestEntityTooLarge)
		return false
	}
	if err != nil || protojson.Unmarshal(data, m) != nil {
		invalidTenantRequest(w)
		return false
	}
	return true
}
func protoResult(w http.ResponseWriter, m proto.Message, err error) {
	if err != nil {
		// These endpoints expose Core's business validation messages as 422.
		code := status.Code(err)
		if code == codes.Aborted {
			http.Error(w, status.Convert(err).Message(), http.StatusConflict)
			return
		}
		if code == codes.FailedPrecondition || code == codes.InvalidArgument || code == codes.Unavailable {
			httpCode := http.StatusUnprocessableEntity
			if code == codes.Unavailable {
				httpCode = http.StatusServiceUnavailable
			}
			http.Error(w, status.Convert(err).Message(), httpCode)
			return
		}
		tenantRPCError(w, err)
		return
	}
	if m == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	data, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(m)
	if err != nil {
		http.Error(w, "响应编码失败", 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
