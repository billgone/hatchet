package v1

// NormalizePagination 把查询里的 limit/offset 整理成可以直接交给查询层的值：
// limit 不大于 0 当作没传（返回 nil），offset 小于 0 当作 0（返回指向 0 的指针），
// 其它值原样返回。
//
// limit/offset 最终会进 SQL 的 LIMIT/OFFSET，PostgreSQL 不接受负数，负数原样传过去请求
// 会变成 500。「没传 limit」在各个路由上含义不同（有的路由是全部行，有的是 0 行），
// 所以这里只把不合法的 limit 归成没传，没传的含义留给调用方决定。
//
// limit 等于 0 也当作没传，和仓内其它分页接口的约定一致（limit 不大于 0 就用默认值）。
func NormalizePagination(limit, offset *int64) (*int64, *int64) {
	if limit != nil && *limit <= 0 {
		limit = nil
	}

	if offset != nil && *offset < 0 {
		var zero int64
		offset = &zero
	}

	return limit, offset
}
