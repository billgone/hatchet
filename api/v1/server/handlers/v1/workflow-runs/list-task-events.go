package workflowruns

import (
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/labstack/echo/v4"

	"github.com/hatchet-dev/hatchet/api/v1/server/authz"
	v1handlers "github.com/hatchet-dev/hatchet/api/v1/server/handlers/v1"
	"github.com/hatchet-dev/hatchet/api/v1/server/oas/gen"
	v1 "github.com/hatchet-dev/hatchet/pkg/repository"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"

	transformers "github.com/hatchet-dev/hatchet/api/v1/server/oas/transformers/v1"
)

// includeOrchestratorEventsParam 解析 run 详情与 run task-events 路由共用的
// includeOrchestratorEvents 查询参数。缺省（nil）或 false 都返回 false；「默认不含
// 编排器事件」这个默认值由查询层 SQL 的 COALESCE(..., FALSE) 决定，与调用方传不传参
// 数无关。
func includeOrchestratorEventsParam(param *bool) bool {
	return param != nil && *param
}

func (t *V1WorkflowRunsService) V1WorkflowRunTaskEventsList(ctx echo.Context, request gen.V1WorkflowRunTaskEventsListRequestObject) (gen.V1WorkflowRunTaskEventsListResponseObject, error) {
	tenant := ctx.Get("tenant").(*sqlcv1.Tenant)
	tenantId := tenant.ID
	rawWorkflowRun := ctx.Get("v1-workflow-run").(*v1.V1WorkflowRunPopulator)

	workflowRun := rawWorkflowRun.WorkflowRun

	// 不带 includeOrchestratorEvents、或者传 false 时，响应里没有编排器（DAG 自己那个 task）
	// 的事件。
	includeOrchestratorEvents := includeOrchestratorEventsParam(request.Params.IncludeOrchestratorEvents)

	// nil 分页 = 全部（dashboard 不带参数读取，靠 LIMIT/OFFSET 为 NULL 返回全部行）。
	// 不合法的分页先归一：limit 不大于 0 当作没传，offset 小于 0 当作 0。
	limit, offset := v1handlers.NormalizePagination(request.Params.Limit, request.Params.Offset)

	var (
		taskRunEvents []*v1.TaskEventWithPayloads
		err           error
	)

	switch workflowRun.Kind {
	case sqlcv1.V1RunKindTASK:
		// task 形态 run：lookup 行挂的是 task 本身（dag_id 为 NULL），DAG 查询只走
		// v1_dag_to_task_olap，对这种 run 永远返回空——必须走 task 级查询。
		// task_metadata 是「每个事件一个条目」的聚合（ReadWorkflowRunByExternalId 的
		// JSON_AGG 不去重），条目数是事件数不是任务数；但 kind=TASK 时所有条目的
		// (task_id, task_inserted_at) 按查询构造必然相同（都是 run 自己那个 task），
		// 取第一条即该 run 的唯一 task 身份。metadata 为 NULL = run 还没有任何事件，
		// 与 DAG 分支的空结果同语义：taskRunEvents 保持 nil 走文件末尾的统一出口。
		if len(rawWorkflowRun.TaskMetadata) > 0 {
			task := rawWorkflowRun.TaskMetadata[0]

			taskRunEvents, err = t.config.V1.OLAP().ListTaskRunEventsByTaskId(
				ctx.Request().Context(),
				tenantId,
				task.TaskID,
				pgtype.Timestamptz{Time: task.TaskInsertedAt, Valid: true},
				limit,
				offset,
			)

			if err != nil {
				return nil, err
			}
		}
	case sqlcv1.V1RunKindDAG:
		taskRunEvents, err = t.config.V1.OLAP().ListTaskRunEventsByWorkflowRunId(
			ctx.Request().Context(),
			tenantId,
			workflowRun.ExternalID,
			includeOrchestratorEvents,
			limit,
			offset,
		)

		if err != nil {
			return nil, err
		}
	default:
		// kind 是非空枚举，现在只有 TASK 和 DAG 两种，这个分支目前到不了。留着是为了
		// 将来枚举加了新值时在这里显式报错，而不是悄悄返回一个空列表。
		return nil, fmt.Errorf("unsupported workflow run kind %q for task events listing", workflowRun.Kind)
	}

	// 两种 run 形态共用同一响应转换路径：output 是否带出，由 CanViewPayloads 决定。
	result := transformers.ToWorkflowRunTaskRunEventsMany(taskRunEvents, transformers.WithPayloads(authz.CanViewPayloads(ctx)))

	return gen.V1WorkflowRunTaskEventsList200JSONResponse(
		result,
	), nil
}
