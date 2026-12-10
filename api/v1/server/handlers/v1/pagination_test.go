package v1

import "testing"

// TestNormalizePagination 用表驱动钉住分页参数的归一规则：limit 不大于 0 当作没传
// （返回 nil），offset 小于 0 当作 0，其它值原样返回。wantLimit、wantOffset 为 nil 表示
// 期望返回的也是 nil。
func TestNormalizePagination(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		limit      *int64
		offset     *int64
		wantLimit  *int64
		wantOffset *int64
	}{
		{
			name:       "both absent",
			wantLimit:  nil,
			wantOffset: nil,
		},
		{
			name:       "negative limit is treated as absent",
			limit:      int64Ptr(-1),
			wantLimit:  nil,
			wantOffset: nil,
		},
		{
			name:       "zero limit is treated as absent",
			limit:      int64Ptr(0),
			wantLimit:  nil,
			wantOffset: nil,
		},
		{
			name:       "negative offset is treated as zero",
			offset:     int64Ptr(-1),
			wantLimit:  nil,
			wantOffset: int64Ptr(0),
		},
		{
			name:       "positive limit and offset are kept",
			limit:      int64Ptr(5),
			offset:     int64Ptr(3),
			wantLimit:  int64Ptr(5),
			wantOffset: int64Ptr(3),
		},
		{
			name:       "zero offset is kept",
			offset:     int64Ptr(0),
			wantLimit:  nil,
			wantOffset: int64Ptr(0),
		},
		{
			name:       "zero limit and negative offset",
			limit:      int64Ptr(0),
			offset:     int64Ptr(-1),
			wantLimit:  nil,
			wantOffset: int64Ptr(0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotLimit, gotOffset := NormalizePagination(tt.limit, tt.offset)

			assertSameInt64Ptr(t, "limit", gotLimit, tt.wantLimit)
			assertSameInt64Ptr(t, "offset", gotOffset, tt.wantOffset)
		})
	}
}

// assertSameInt64Ptr 断言 got 和 want 要么都是 nil，要么都非 nil 且指向同一个值。
func assertSameInt64Ptr(t *testing.T, name string, got, want *int64) {
	t.Helper()

	switch {
	case want == nil && got != nil:
		t.Fatalf("%s: want nil, got %d", name, *got)
	case want != nil && got == nil:
		t.Fatalf("%s: want %d, got nil", name, *want)
	case want != nil && *got != *want:
		t.Fatalf("%s: want %d, got %d", name, *want, *got)
	}
}

func int64Ptr(v int64) *int64 {
	return &v
}
