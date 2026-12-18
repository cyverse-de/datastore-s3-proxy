package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"log/slog"
	"net/http"

	"github.com/cyverse-de/datastore-s3-proxy/internal/auth"
	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

// apiError is an S3 error response.
type apiError struct {
	Status  int
	Code    string
	Message string
}

func (e *apiError) Error() string { return e.Code + ": " + e.Message }

func newError(status int, code, message string) *apiError {
	return &apiError{Status: status, Code: code, Message: message}
}

func errNotImplemented(what string) *apiError {
	return newError(http.StatusNotImplemented, "NotImplemented", what+" is not supported by this proxy")
}

func errInvalidArgument(message string) *apiError {
	return newError(http.StatusBadRequest, "InvalidArgument", message)
}

func errNoSuchBucket(bucket string) *apiError {
	return newError(http.StatusNotFound, "NoSuchBucket", "bucket "+bucket+" is not available to this agent")
}

func errNoSuchKey() *apiError {
	return newError(http.StatusNotFound, "NoSuchKey", "the specified key does not exist")
}

func errNoSuchUpload() *apiError {
	return newError(http.StatusNotFound, "NoSuchUpload", "the specified multipart upload does not exist")
}

func errMalformedXML(err error) *apiError {
	return newError(http.StatusBadRequest, "MalformedXML", "the request body is not valid XML: "+err.Error())
}

type errorBody struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource,omitempty"`
	RequestID string   `xml:"RequestId"`
}

// toAPIError maps an error from any layer to the S3 error the client sees.
// Unexpected errors become a generic InternalError; the details are logged
// rather than returned.
func toAPIError(ctx context.Context, err error) *apiError {
	if apiErr, ok := errors.AsType[*apiError](err); ok {
		return apiErr
	}
	if authErr, ok := errors.AsType[*auth.Error](err); ok {
		return newError(http.StatusForbidden, "AccessDenied", authErr.Reason)
	}
	if _, ok := errors.AsType[*store.NotFoundError](err); ok {
		return errNoSuchKey()
	}
	if _, ok := errors.AsType[*store.WrongTypeError](err); ok {
		return errNoSuchKey()
	}
	if _, ok := errors.AsType[*store.AccessDeniedError](err); ok {
		return newError(http.StatusForbidden, "AccessDenied", "the Data Store denied access for this user")
	}
	if _, ok := errors.AsType[*store.LockedError](err); ok {
		slog.WarnContext(ctx, "iRODS refused to open a data object for writing; another write or a replication probably still holds it, so the client was told to retry",
			"request_id", requestIDFrom(ctx), "error", err)
		return newError(http.StatusServiceUnavailable, "SlowDown", "the object is busy with another operation; retry the request")
	}
	if _, ok := errors.AsType[*store.BusyError](err); ok {
		return newError(http.StatusServiceUnavailable, "SlowDown", "too many concurrent requests; reduce the request rate")
	}
	if errors.Is(err, context.Canceled) {
		return newError(499, "RequestCanceled", "the client closed the request")
	}

	slog.ErrorContext(ctx, "request failed with an unexpected error; this is usually an iRODS connection or server problem",
		"request_id", requestIDFrom(ctx), "error", err)
	return newError(http.StatusInternalServerError, "InternalError", "an internal error occurred; see the proxy log for request "+requestIDFrom(ctx))
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	apiErr := toAPIError(r.Context(), err)
	infoFrom(r.Context()).errCode = apiErr.Code

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(apiErr.Status)
	if r.Method == http.MethodHead {
		return
	}
	writeXMLBody(w, errorBody{
		Code:      apiErr.Code,
		Message:   apiErr.Message,
		Resource:  r.URL.Path,
		RequestID: requestIDFrom(r.Context()),
	})
}
