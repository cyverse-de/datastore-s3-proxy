package store

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cyverse/go-irodsclient/irods/common"
	"github.com/cyverse/go-irodsclient/irods/types"
)

func TestMapError(t *testing.T) {
	wrapped := func(code common.ErrorCode) error {
		return fmt.Errorf("received delete collection error: %w", types.NewIRODSError(code))
	}
	other := errors.New("connection reset")

	tests := []struct {
		name string
		err  error
		want error
	}{
		{"nil", nil, nil},
		{"file not found", types.NewFileNotFoundError("/z/a"), &NotFoundError{}},
		{"unknown collection", wrapped(common.CAT_UNKNOWN_COLLECTION), &NotFoundError{}},
		{"unknown file", wrapped(common.CAT_UNKNOWN_FILE), &NotFoundError{}},
		{"collection already deleted", wrapped(common.USER_FILE_DOES_NOT_EXIST), &NotFoundError{}},
		{"no permission", wrapped(common.CAT_NO_ACCESS_PERMISSION), &AccessDeniedError{}},
		{"no api privilege", wrapped(common.SYS_NO_API_PRIV), &AccessDeniedError{}},
		{"locked", wrapped(common.HIERARCHY_ERROR), &LockedError{}},
		{"not empty", wrapped(common.CAT_COLLECTION_NOT_EMPTY), &NotEmptyError{}},
		{"other", other, other},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapError("/z/a", tt.err)
			if fmt.Sprintf("%T", got) != fmt.Sprintf("%T", tt.want) {
				t.Fatalf("got %T (%v), want %T", got, got, tt.want)
			}
		})
	}
}
