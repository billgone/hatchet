package tasks

import (
	"github.com/labstack/echo/v4"

	v1handlers "github.com/hatchet-dev/hatchet/api/v1/server/handlers/v1"
	"github.com/hatchet-dev/hatchet/api/v1/server/oas/gen"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"

	transformers "github.com/hatchet-dev/hatchet/api/v1/server/oas/transformers/v1"
)

func (t *TasksService) V1TaskEventList(ctx echo.Context, request gen.V1TaskEventListRequestObject) (gen.V1TaskEventListResponseObject, error) {
	tenant := ctx.Get("tenant").(*sqlcv1.Tenant)
	tenantId := tenant.ID
	task := ctx.Get("task").(*sqlcv1.V1TasksOlap)

	limit, offset := v1handlers.NormalizePagination(request.Params.Limit, request.Params.Offset)

	// 查询层把 nil 的 limit 当作「不限行数」，那是 run task-events 路由对 task 形态 run
	// 要的语义（那条路由不带分页参数时返回全部行）。本路由不带分页参数时返回 0 行，所以
	// 把没传的 limit、offset 都换成 0 再交给查询层。
	var zero int64

	if limit == nil {
		limit = &zero
	}

	if offset == nil {
		offset = &zero
	}

	taskRunEvents, err := t.config.V1.OLAP().ListTaskRunEvents(ctx.Request().Context(), tenantId, task.ID, task.InsertedAt, limit, offset)

	if err != nil {
		return nil, err
	}

	result := transformers.ToTaskRunEventMany(taskRunEvents)

	return gen.V1TaskEventList200JSONResponse(
		result,
	), nil
}
