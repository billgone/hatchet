//go:build e2e

package apie2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/hatchet/pkg/client/rest"
)

// 旧 run task-events 路由（GET /api/v1/stable/workflow-runs/{runId}/task-events）的三条契约：
//  1. 单任务（task 形态）run 也能看到事件行——OLAP 里 task 形态的 lookup 行 dag_id 为 NULL，
//     只走 v1_dag_to_task_olap 的查询对它永远返回空；
//  2. DAG operator 的编排器（orchestrator）事件默认隐藏、includeOrchestratorEvents=true 时可见
//     （eviction 事件挂在编排器上，编排器的 self-mapping 行 task_id == dag_id）；
//  3. offset/limit 分页真实生效（spec 声明了参数，服务端必须消费）。
//
// 响应按 JSON 契约解码（对齐 gen.V1TaskEventList 的字段名），不依赖生成类型。

// taskEventRow 对齐 gen.V1TaskEvent 的 JSON 标签，只取测试要断言的字段。
// 两条 task-events 路由共用这个结构做逐字段对比（output 除外：tasks 路由的响应行
// 没有 payload 读取路径，不携带 output 字段）。
type taskEventRow struct {
	Id              int     `json:"id"`
	EventType       string  `json:"eventType"`
	TaskId          string  `json:"taskId"`
	Output          *string `json:"output,omitempty"`
	ErrorMessage    *string `json:"errorMessage,omitempty"`
	Message         string  `json:"message"`
	Timestamp       string  `json:"timestamp"`
	WorkerId        *string `json:"workerId,omitempty"`
	RetryCount      *int    `json:"retryCount,omitempty"`
	Attempt         *int    `json:"attempt,omitempty"`
	TaskDisplayName *string `json:"taskDisplayName,omitempty"`
}

// withoutOutput 返回去掉 output 字段的行副本，用于两条路由的行对比（run 路由带
// output、tasks 路由不带，这个差异是两条路由的既有契约，不参与一致性断言）。
func (r taskEventRow) withoutOutput() taskEventRow {
	r.Output = nil
	return r
}

// taskEventList 对齐 gen.V1TaskEventList。rows 为 null（响应 rows 字段缺失/null）时
// 解码为空切片——契约上这是「空列表」，不是解码错误。
type taskEventList struct {
	Rows []taskEventRow `json:"rows"`
}

// decodeTaskEventList 解析 task-events 响应体。对象包装缺失或非法 JSON 直接报错，
// 不允许悄悄解成空列表掩盖契约漂移。
func decodeTaskEventList(body []byte) (taskEventList, error) {
	var list taskEventList

	if err := json.Unmarshal(body, &list); err != nil {
		return taskEventList{}, fmt.Errorf("decoding task event list: %w", err)
	}

	return list, nil
}

// fetchTaskEvents 打 run task-events 路由（GET /api/v1/stable/workflow-runs/{runId}/task-events）。
// query 为空串时不带查询参数。
func fetchTaskEvents(t *testing.T, ctx context.Context, runID string, token string, query string) (int, taskEventList, []byte) {
	t.Helper()

	return getTaskEventList(t, ctx, fmt.Sprintf("/api/v1/stable/workflow-runs/%s/task-events", runID), token, query)
}

// fetchTaskListEvents 打 tasks 路由（GET /api/v1/stable/tasks/{task}/task-events），
// 响应与 run task-events 路由是同一个结构。query 为空串时不带查询参数。
func fetchTaskListEvents(t *testing.T, ctx context.Context, taskID string, token string, query string) (int, taskEventList, []byte) {
	t.Helper()

	return getTaskEventList(t, ctx, fmt.Sprintf("/api/v1/stable/tasks/%s/task-events", taskID), token, query)
}

// getTaskEventList 打一条返回事件列表的路由：query 为空串时不带查询参数。状态码不是 200
// 时直接失败并带上响应体——分页参数没被正确处理时服务端会报 500，这里必须让它显形。
func getTaskEventList(t *testing.T, ctx context.Context, path string, token string, query string) (int, taskEventList, []byte) {
	t.Helper()

	if query != "" {
		path += "?" + query
	}

	status, body := apiGet(t, ctx, path, token)
	require.Equal(t, http.StatusOK, status, "task events must respond 200 (path %s), body: %s", path, body)

	list, err := decodeTaskEventList(body)
	require.NoError(t, err)

	return status, list, body
}

// fetchStable 在「事件行没有新增」的一段时间里，用 read 依次读全量、queries 里的每个查询、
// 再读一次全量，返回全量列表和与 queries 一一对应的各个结果。read("") 读全量。
//
// 事件行是异步落库的，排序又是新的在前，所以任意两次请求之间只要有新行写入，按位置
// 对齐的两个列表就会错位。前后两次全量的行 id 序列一致，说明期间没有新行，这次读到的
// 各个结果才可比；不一致就重来，直到 ctx 超时。
//
// minRows 是全量至少要有多少行：行数不够（还没落完）同样重来。调用方按要比较的页数
// 给出这个下限，就不用在调它之前自己再轮询一遍。
func fetchStable(t *testing.T, ctx context.Context, read func(query string) taskEventList, minRows int, queries ...string) (taskEventList, []taskEventList) {
	t.Helper()

	var full taskEventList
	var results []taskEventList

	pollUntil(t, ctx, func() (bool, error) {
		before := read("")

		if len(before.Rows) < minRows {
			return false, fmt.Errorf("only %d event rows so far, need at least %d", len(before.Rows), minRows)
		}

		readResults := make([]taskEventList, 0, len(queries))
		for _, query := range queries {
			readResults = append(readResults, read(query))
		}

		after := read("")

		if !sameEventIDs(before, after) {
			return false, fmt.Errorf("event rows changed while reading (before: %d rows, after: %d rows)",
				len(before.Rows), len(after.Rows))
		}

		full = before
		results = readResults
		return true, nil
	})

	return full, results
}

// sameEventIDs 判断两个列表的行 id 序列是否完全一致。
func sameEventIDs(a, b taskEventList) bool {
	if len(a.Rows) != len(b.Rows) {
		return false
	}

	for i := range a.Rows {
		if a.Rows[i].Id != b.Rows[i].Id {
			return false
		}
	}

	return true
}

// eventIDs 返回列表里各行 id 的顺序序列，用于断言两个列表按位置对齐。
func eventIDs(list taskEventList) []int {
	ids := make([]int, 0, len(list.Rows))
	for _, row := range list.Rows {
		ids = append(ids, row.Id)
	}

	return ids
}

// TestTaskEventsSingleTask 契约 1：单任务（task 形态）run 的事件行必须可见。
// fixture 是单个 durable task、无 parent 的 workflow（与 TestWaitRegistrationSingleTask
// 同款），run 的 kind 为 TASK。这种 run 在 OLAP 的 lookup 表里 dag_id 为 NULL，只能按
// task 自己的主键查事件，路由必须走对这一支才能返回行。
func TestTaskEventsSingleTask(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	// run 完成：等登记 → 发 K → 输出精确等于 K（排除 sleep 分支假绿）。
	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	// task 形态 run 与它唯一的 task 是同一个 external id（lookup 表的 external_id 直接取
	// task 的 external_id）。handler 的 TASK 分支按 task 的内部主键查事件，响应行里的
	// taskId 用 run 的 external id 填，所以两者必须相等，行里的 taskId 才是 task 自己的。
	require.Equal(t, fixture.RunID, fixture.TaskID,
		"single-task run id must equal the task external id")

	// 事件行分批异步落库，所以等下面要断言的东西都出现再取整份列表：QUEUED 行、带输出
	// 的 FINISHED 行。只等到 QUEUED 就取列表的话，FINISHED（和它的输出）可能还没落库。
	// durable task 的 OLAP 事件集没有 CREATED（实测为 QUEUED / REQUEUED_NO_WORKER /
	// ASSIGNED / SENT_TO_WORKER / STARTED / FINISHED），QUEUED 是最早的可靠锚点。
	var rows []taskEventRow
	pollUntil(t, ctx, func() (bool, error) {
		_, list, body := fetchTaskEvents(t, ctx, fixture.RunID, token, "")

		hasQueued, hasFinishedWithOutput := false, false
		for _, row := range list.Rows {
			switch {
			case row.EventType == "QUEUED":
				hasQueued = true
			case row.EventType == "FINISHED" && row.Output != nil:
				hasFinishedWithOutput = true
			}
		}
		if hasQueued && hasFinishedWithOutput {
			rows = list.Rows
			return true, nil
		}

		return false, fmt.Errorf("events not fully visible yet (QUEUED: %v, FINISHED with output: %v), body: %s",
			hasQueued, hasFinishedWithOutput, body)
	})

	eventTypes := make(map[string]int, len(rows))
	for _, row := range rows {
		eventTypes[row.EventType]++
		require.Equal(t, fixture.TaskID, row.TaskId,
			"every event row must carry the task's own external id as taskId")
	}

	require.Contains(t, eventTypes, "QUEUED", "task events must include QUEUED")

	// FINISHED 行必须带 step 输出（payload 走 v1_payloads_olap 读取路径，
	// 事件行 output 列只是 "{}" 占位；丢了输出说明 payload 读取没接上）。
	finishedIdx := -1
	for i, row := range rows {
		if row.EventType == "FINISHED" {
			finishedIdx = i
			break
		}
	}
	require.GreaterOrEqual(t, finishedIdx, 0, "task events must include FINISHED")

	var finishedOutput struct {
		ResumedBy string `json:"resumed_by"`
	}
	require.NotNil(t, rows[finishedIdx].Output, "FINISHED event must carry the task output")
	require.NoError(t, json.Unmarshal([]byte(*rows[finishedIdx].Output), &finishedOutput))
	require.Equal(t, fixture.EventKey, finishedOutput.ResumedBy,
		"FINISHED output must be the real step output, not a placeholder")

	// 同一个 task 的同一批事件行，从两条路由读出来必须逐字段一致（output 除外：tasks
	// 路由的响应行没有 payload 读取路径，不携带 output——见 taskEventRow.withoutOutput）。
	// run 路由的 TASK 分支读 ListTaskEvents 后转成 DAG 查询行形状再走
	// ToWorkflowRunTaskRunEventsMany，tasks 路由直接用 ListTaskEvents 行走
	// ToTaskRunEventMany——两条转换路径任何一侧丢字段、填错列都会在这里显形。
	// 两条路由的 ORDER BY 相同，行序一致，按位置对齐即可。
	_, tasksRoute, _ := fetchTaskListEvents(t, ctx, fixture.TaskID, token, "limit=1000&offset=0")

	require.Equal(t, eventIDs(taskEventList{Rows: rows}), eventIDs(tasksRoute),
		"both routes must list the same event rows in the same order")

	for i := range rows {
		require.Equal(t, tasksRoute.Rows[i], rows[i].withoutOutput(),
			"row %d (id %d) must be identical across the run and tasks routes", i, rows[i].Id)
	}
}

// TestTaskEventsOrchestrator 契约 2：DAG operator run 的编排器事件默认隐藏，
// includeOrchestratorEvents=true 时必须能看到编排器的 DURABLE_EVICTED。
// fixture 与 TestWaitRegistrationDAGOperator 同款：声明式 Or(60s sleep, USER_EVENT K)
// 的 durable child 挂在 dag_setup 之后，等待登记写在编排器（external id == run id）上；
// 编排器因等待 durable 事件被逐出时，DURABLE_EVICTED 事件就落在编排器自己的 task 行上。
func TestTaskEventsOrchestrator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	fixture := startDagOperatorWaitFixture(t, ctx, "task-events", "taskeventsdag")

	token := fixture.Token
	eventKey := fixture.EventKey
	sdk := fixture.SDK
	ref := fixture.Ref
	orchestratorID := fixture.RunID

	// 等待登记出现在编排器的事件日志上（先登记才可能因等待被逐出）。
	entry := waitForRegistration(t, ctx, orchestratorID, token, eventKey)
	require.Equal(t, orchestratorID, entry.TaskExternalID)

	// 默认响应：child 的事件可见。child 的事件行是异步落库的，排序又是新的在前，全量和
	// 两页如果先后各读一次，中间一旦有新行落库，按位置对齐的 id 就会错位。fetchStable 把
	// 全量、两页、再一次全量放在同一段「没有新行」的时间里读，至少三行才开始比较。
	// 读到的结果：
	// ① 钉 DAG 分支的分页契约——offset 必须真的跳过行，limit=1 的两页返回不同的 event id，
	//    且两页分别对齐全量的第一、第二条；
	// ② 钉默认隐藏契约——编排器（external id == run id）的事件行默认不可见。
	read := func(query string) taskEventList {
		_, list, _ := fetchTaskEvents(t, ctx, orchestratorID, token, query)
		return list
	}

	defaultList, pages := fetchStable(t, ctx, read, 3, "limit=1&offset=0", "limit=1&offset=1")
	dagPage0, dagPage1 := pages[0], pages[1]

	require.Len(t, dagPage0.Rows, 1, "DAG branch limit=1 must return exactly one row")
	require.Len(t, dagPage1.Rows, 1, "DAG branch second page must contain exactly one row")
	require.NotEqual(t, dagPage0.Rows[0].Id, dagPage1.Rows[0].Id,
		"DAG branch offset=1 must skip the first event: pages must return different event ids")
	require.Equal(t, defaultList.Rows[0].Id, dagPage0.Rows[0].Id,
		"DAG branch first page must be the first row of the full list")
	require.Equal(t, defaultList.Rows[1].Id, dagPage1.Rows[0].Id,
		"DAG branch second page must be the second row of the full list")

	for _, row := range defaultList.Rows {
		require.NotEqual(t, orchestratorID, row.TaskId,
			"orchestrator events must be hidden by default, rows: %v", eventIDs(defaultList))
	}

	// 逐出由引擎在编排器等待 durable 事件后自动触发；带 includeOrchestratorEvents=true
	// 轮询到 DURABLE_EVICTED 出现为止——这个参数为 true 时，编排器自己的事件行必须可见。
	pollUntil(t, ctx, func() (bool, error) {
		_, list, body := fetchTaskEvents(t, ctx, orchestratorID, token, "includeOrchestratorEvents=true")
		for _, row := range list.Rows {
			if row.EventType == "DURABLE_EVICTED" && row.TaskId == orchestratorID {
				return true, nil
			}
		}
		return false, fmt.Errorf("orchestrator DURABLE_EVICTED not visible yet with includeOrchestratorEvents=true, body: %s", body)
	})

	// 逐出确认后再验一次默认隐藏：编排器的 DURABLE_EVICTED 此刻确定存在，默认响应
	// 里仍然不能出现它；带 includeOrchestratorEvents=true 则必须能看到。这一段只看单次
	// 响应里有没有编排器的行，不和别的读取按位置对齐，所以直接读。
	_, hiddenList, hiddenBody := fetchTaskEvents(t, ctx, orchestratorID, token, "")
	require.NotEmpty(t, hiddenList.Rows,
		"default response must still list the child task events, body: %s", hiddenBody)
	for _, row := range hiddenList.Rows {
		require.NotEqual(t, orchestratorID, row.TaskId,
			"orchestrator events must be hidden by default after eviction, body: %s", hiddenBody)
	}

	_, includeList, _ := fetchTaskEvents(t, ctx, orchestratorID, token, "includeOrchestratorEvents=true")
	found := false
	for _, row := range includeList.Rows {
		if row.EventType == "DURABLE_EVICTED" && row.TaskId == orchestratorID {
			found = true
			break
		}
	}
	require.True(t, found,
		"includeOrchestratorEvents=true must reveal the orchestrator's DURABLE_EVICTED")

	// 收尾：发 K 让 run 走完，不把等待中的 run 留到 ctx 取消；并等它真的结束——推完
	// 就返回的话，用例的 Cleanup 会立刻关掉 operator 会话，child 可能还没被会话执行。
	require.NoError(t, sdk.Events().Push(ctx, eventKey, map[string]any{"approved": true}))

	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, sdk, ref.RunId)
		if err != nil {
			return false, err
		}
		if details.Status != rest.V1TaskStatusCOMPLETED {
			return false, fmt.Errorf("run status %s after pushing %q, want COMPLETED", details.Status, eventKey)
		}

		return true, nil
	})
}

// TestTaskEventsPagination 契约 3：offset/limit 真实生效。同一 run 至少三条事件，
// limit=1&offset=0 与 limit=1&offset=1 返回不同的 event id，且第二页确实只有一条。
// 不带参数时返回全量（dashboard 依赖这个语义）。
func TestTaskEventsPagination(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	// 事件行是异步落库的，排序又是新的在前：全量和各页如果是先后各读一次，两次读取之间
	// 一旦有新行落库，按位置对齐的 id 就会错位。fetchStable 把全量、三页、再一次全量
	// 放在同一段「没有新行」的时间里读，前后两次全量不一致就重来；至少三行才开始比较。
	read := func(query string) taskEventList {
		_, list, _ := fetchTaskEvents(t, ctx, fixture.RunID, token, query)
		return list
	}

	full, pages := fetchStable(t, ctx, read, 3, "limit=1&offset=0", "limit=1&offset=1", "limit=1&offset=2")
	page0, page1, page2 := pages[0], pages[1], pages[2]

	// 第一页：limit=1&offset=0，恰一条，id 与全量第一条一致。
	require.Len(t, page0.Rows, 1, "limit=1 must return exactly one row")
	require.Equal(t, full.Rows[0].Id, page0.Rows[0].Id,
		"first page must hold the first event of the full ordering")

	// 第二页：limit=1&offset=1，恰一条，id 与第一页不同（offset 必须真的跳过第一行）。
	require.Len(t, page1.Rows, 1, "second page must contain exactly one row")
	require.NotEqual(t, page0.Rows[0].Id, page1.Rows[0].Id,
		"offset=1 must skip the first event: pages must return different event ids")
	require.Equal(t, full.Rows[1].Id, page1.Rows[0].Id,
		"second page must hold the second event of the full ordering")

	// 顺序敏感性：offset 前进必须沿全量顺序推进（再取第三页对齐全量第三条）。
	require.Len(t, page2.Rows, 1)
	require.Equal(t, full.Rows[2].Id, page2.Rows[0].Id,
		"third page must hold the third event of the full ordering")
}

// TestTaskEventsTasksRouteDefaultPagination 钉住 tasks 路由
// （GET /api/v1/stable/tasks/{task}/task-events）不带分页参数时的行为：200 且 rows 为空。
//
// 这条路由和 run task-events 路由共用查询层的 ListTaskRunEvents，查询层的 limit/offset
// 是可空指针，传 nil 表示不限行数。可空分页是给 run task-events 路由的 task 形态 run 用的
// （那条路由不带参数要返回全部行）；这条路由不带参数时保持 0 行，所以它自己把「没传」
// 换成 0 再交给查询层。
//
// 先轮询到「带 limit/offset 能读到事件行」，再断言「不带参数读不到」——事件行是异步落库的，
// 不先确认行已经存在，「不带参数为空」就可能只是行还没落库。
func TestTaskEventsTasksRouteDefaultPagination(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	path := fmt.Sprintf("/api/v1/stable/tasks/%s/task-events", fixture.TaskID)

	// task 行和事件行都是异步落库的，404（task 还读不到）或 200 但 rows 为空都继续等。
	var paged taskEventList
	pollUntil(t, ctx, func() (bool, error) {
		status, body := apiGet(t, ctx, path+"?limit=1000&offset=0", token)
		if status != http.StatusOK {
			return false, fmt.Errorf("status %d with limit=1000&offset=0, body: %s", status, body)
		}

		list, err := decodeTaskEventList(body)
		if err != nil {
			return false, err
		}
		if len(list.Rows) == 0 {
			return false, fmt.Errorf("no event rows yet with limit=1000&offset=0, body: %s", body)
		}

		paged = list
		return true, nil
	})

	// 同一个 task、同一个时刻：带分页参数有行，不带参数必须是空。
	status, body := apiGet(t, ctx, path, token)
	require.Equal(t, http.StatusOK, status, "body: %s", body)

	withoutParams, err := decodeTaskEventList(body)
	require.NoError(t, err)
	require.Empty(t, withoutParams.Rows,
		"the tasks route must return no rows without limit/offset (got %d rows with limit=1000&offset=0), body: %s",
		len(paged.Rows), body)
}

// TestTaskEventsNonPositivePagination 钉住两条 task-events 路由对不合法分页参数的处理：
// limit 不大于 0 当作没传，offset 小于 0 当作 0，都返回 200。
//
// limit/offset 最终会进 SQL 的 LIMIT/OFFSET，PostgreSQL 不接受负数，负数原样传过去请求会
// 变成 500。「没传 limit」在两条路由上含义不同：run task-events 路由是全部行，tasks 路由
// 是 0 行，所以 limit 不大于 0 的结果也各不相同。
func TestTaskEventsNonPositivePagination(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	runRead := func(query string) taskEventList {
		_, list, _ := fetchTaskEvents(t, ctx, fixture.RunID, token, query)
		return list
	}
	// fixture 的 run 是单个 task，tasks 路由按它的 task external id 查同一批事件。
	// 这条路由不带 limit 时是 0 行，读全量要显式给一个足够大的 limit。
	listRead := func(query string) taskEventList {
		if query == "" {
			query = "limit=1000&offset=0"
		}

		_, list, _ := fetchTaskListEvents(t, ctx, fixture.TaskID, token, query)
		return list
	}

	// 状态码：每一种不合法的组合在两条路由上都必须是 200。
	// tasks 路由的 task 行异步落库，读到 404 说明行还没到，继续等。
	statusOK := func(path string, query string) {
		t.Helper()

		status, body := apiGet(t, ctx, path+"?"+query, token)
		require.Equal(t, http.StatusOK, status, "GET %s?%s must respond 200, body: %s", path, query, body)
	}

	runPath := fmt.Sprintf("/api/v1/stable/workflow-runs/%s/task-events", fixture.RunID)
	taskPath := fmt.Sprintf("/api/v1/stable/tasks/%s/task-events", fixture.TaskID)

	invalidQueries := []string{"limit=0", "limit=-1", "offset=-1", "limit=-1&offset=-1", "limit=0&offset=-1"}

	for _, query := range invalidQueries {
		statusOK(runPath, query)
	}

	pollUntil(t, ctx, func() (bool, error) {
		status, body := apiGet(t, ctx, taskPath+"?limit=1000&offset=0", token)
		if status != http.StatusOK {
			return false, fmt.Errorf("task row not readable yet (status %d), body: %s", status, body)
		}
		return true, nil
	})

	for _, query := range invalidQueries {
		statusOK(taskPath, query)
	}

	// 归一结果的七次读取，顺序与下面的 queries 一一对应。
	type paginationReads struct {
		limit0     taskEventList
		limitNeg   taskEventList
		offsetNeg  taskEventList
		offset0    taskEventList
		bothNeg    taskEventList
		zeroAndNeg taskEventList
		// fullByExplicitLimit 是显式 limit=1000&offset=0 的读取，「全部行」的独立锚点：
		// 它和不带参数的读取走不同的参数路径（显式大 limit vs 归一成 NULL 分页），
		// 实现正确时两边必然一致；「不带参数」一侧若被暗藏的默认上限截断，只在
		// limit=0/limit=-1 之间互比发现不了，这一条会红。
		fullByExplicitLimit taskEventList
	}

	queries := []string{"limit=0", "limit=-1", "limit=2&offset=-1", "limit=2&offset=0", "limit=-1&offset=-1", "limit=0&offset=-1", "limit=1000&offset=0"}

	asReads := func(results []taskEventList) paginationReads {
		return paginationReads{results[0], results[1], results[2], results[3], results[4], results[5], results[6]}
	}

	// run task-events 路由的归一结果：limit 不大于 0 等价于不带参数（全部行），
	// offset=-1 等价于 offset=0。
	runFull, runResults := fetchStable(t, ctx, runRead, 2, queries...)
	run := asReads(runResults)

	require.NotEmpty(t, runFull.Rows, "fixture run must have events to compare against")

	require.Equal(t, eventIDs(runFull), eventIDs(run.limit0),
		"run route: limit=0 must behave like no limit (all rows)")
	require.Equal(t, eventIDs(runFull), eventIDs(run.limitNeg),
		"run route: limit=-1 must behave like no limit")
	require.Len(t, run.offsetNeg.Rows, 2, "run route: limit=2 with a negative offset must still honor the limit")
	require.Equal(t, eventIDs(run.offset0), eventIDs(run.offsetNeg),
		"run route: offset=-1 must behave like offset=0")
	require.Equal(t, eventIDs(runFull), eventIDs(run.bothNeg),
		"run route: limit=-1&offset=-1 must behave like no params")
	require.Equal(t, eventIDs(runFull), eventIDs(run.zeroAndNeg),
		"run route: limit=0&offset=-1 must behave like no params")
	require.Equal(t, eventIDs(runFull), eventIDs(run.fullByExplicitLimit),
		"run route: the unparameterized read must match an explicit limit=1000 (both mean all rows)")

	// tasks 路由的归一结果：limit 不大于 0 等价于不带参数（0 行），offset=-1 等价于 offset=0。
	_, listResults := fetchStable(t, ctx, listRead, 2, queries...)
	list := asReads(listResults)

	require.Empty(t, list.limit0.Rows,
		"tasks route: limit=0 must behave like no limit (no rows)")
	require.Empty(t, list.limitNeg.Rows,
		"tasks route: limit=-1 must behave like no limit (no rows)")
	require.Len(t, list.offsetNeg.Rows, 2, "tasks route: limit=2 with a negative offset must still honor the limit")
	require.Equal(t, eventIDs(list.offset0), eventIDs(list.offsetNeg),
		"tasks route: offset=-1 must behave like offset=0")
	require.Empty(t, list.bothNeg.Rows,
		"tasks route: limit=-1&offset=-1 must behave like no params (no rows)")
	require.Empty(t, list.zeroAndNeg.Rows,
		"tasks route: limit=0&offset=-1 must behave like no params (no rows)")
}

// TestTaskEventsTenantIsolation 钉住两条 task-events 路由的租户隔离。fixture 的 run 与
// task 都归默认租户（下称租户 A）所有；createTenant 造出的第二租户（租户 B）与它们没有
// 任何归属关系。这两条路由是本批改了行为的路由，鉴权行为此前没有用例守着：
//
//	run task-events 路由  owner（租户 A 的 Bearer）=> 200 且有事件行
//	                     他租户 Bearer / 无凭证   => 403（authn 层），响应不含事件数据
//	tasks 路由           owner（租户 A 的 Bearer）=> 200 且有事件行
//	                     他租户 Bearer / 无凭证   => 403（authn 层），响应不含事件数据
//
// 拒绝层的实测文案（overlay 探针）：{"message":"Please provide valid credentials"}。
// 这两条路由的 URL 没有租户段，context 租户由 populator 按资源归属回填，他租户 JWT
// 与无凭证都在 authn 层被拒。
func TestTaskEventsTenantIsolation(t *testing.T) {
	ctx := waitFixtureContext(t)
	tenantA := defaultTenantID(t)
	tokenA := tenantToken(t, tenantA)

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})

	// 就绪前提：等待登记可见说明 task 行已对外可见（OLAP 落库完成），owner 读事件列表
	// 必然有行，错配行也不会把「行还没落库」误判成鉴权行为。
	waitForRegistration(t, ctx, fixture.TaskID, tokenA, fixture.EventKey)

	tenantB := createTenant(t)
	tokenB := tenantToken(t, tenantB.ID)

	runPath := fmt.Sprintf("/api/v1/stable/workflow-runs/%s/task-events", fixture.RunID)
	taskPath := fmt.Sprintf("/api/v1/stable/tasks/%s/task-events?limit=50", fixture.TaskID)

	// owner 两条路由都必须读到事件行（隔离是「该拒的拒、该见的见」）。
	for _, route := range []struct{ name, path string }{
		{"run route owner sees rows", runPath},
		{"tasks route owner sees rows", taskPath},
	} {
		pollUntil(t, ctx, func() (bool, error) {
			status, body := apiGet(t, ctx, route.path, tokenA)
			if status != http.StatusOK {
				return false, fmt.Errorf("owner got status %d on %s, body: %s", status, route.name, body)
			}

			list, err := decodeTaskEventList(body)
			if err != nil {
				return false, err
			}

			if len(list.Rows) == 0 {
				return false, fmt.Errorf("owner sees no rows yet on %s, body: %s", route.name, body)
			}

			return true, nil
		})
	}

	// 错配组合：两条路由 × {他租户 Bearer, 无凭证}，全部在 authn 层 403 拒绝，
	// 响应体不得泄露任何事件数据（task id、事件 key、事件类型值）。
	rejected := []struct {
		name  string
		path  string
		token string
	}{
		{"run route rejects bearer of tenant B", runPath, tokenB},
		{"run route rejects anonymous", runPath, ""},
		{"tasks route rejects bearer of tenant B", taskPath, tokenB},
		{"tasks route rejects anonymous", taskPath, ""},
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			status, body := apiGet(t, ctx, tc.path, tc.token)
			require.Equal(t, http.StatusForbidden, status, "body: %s", body)
			require.Contains(t, string(body), "Please provide valid credentials",
				"the rejection must come from the authn layer, body: %s", body)
			require.NotContains(t, string(body), fixture.TaskID,
				"rejected response must not leak the task id")
			require.NotContains(t, string(body), fixture.EventKey,
				"rejected response must not leak the event key")
			require.NotContains(t, string(body), "SENT_TO_WORKER",
				"rejected response must not leak event rows")
		})
	}

	// 收尾：上面的请求全是被拒绝或只读的，run 还在等待。推 K 让它正常结束，
	// 不把等待中的 run 留到 ctx 取消。
	require.NoError(t, sdkClient(t).Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// runDetailTaskEvents 解码 run 详情 REST 响应（GET /api/v1/stable/workflow-runs/{run}）
// 里的事件列表。字段形状对齐 gen.V1WorkflowRunDetails.TaskEvents（V1TaskEvent 数组，
// 与 task-events 路由的行同构）。
type runDetailTaskEvents struct {
	TaskEvents []taskEventRow `json:"taskEvents"`
}

// fetchRunDetailEvents 读 run 详情的事件列表。query 为空串时不带查询参数。
func fetchRunDetailEvents(t *testing.T, ctx context.Context, runID string, token string, query string) []taskEventRow {
	t.Helper()

	path := fmt.Sprintf("/api/v1/stable/workflow-runs/%s", runID)
	if query != "" {
		path += "?" + query
	}

	status, body := apiGet(t, ctx, path, token)
	require.Equal(t, http.StatusOK, status, "run detail must respond 200, body: %s", body)

	var detail runDetailTaskEvents
	require.NoError(t, json.Unmarshal(body, &detail))

	return detail.TaskEvents
}

// TestTaskEventsRunDetailUnpaginated 钉住 run 详情的事件列表不分页：get.go 的
// getWorkflowRunDetails 给 ListTaskRunEventsByWorkflowRunId 传 NULL 的 limit/offset
// （不限行数），run 详情的事件必须与 task-events 路由不带参数的读取（同样全部行）
// 完全一致——两处是同一个查询的两种包装，只应有一种结果。fixture 用 DAG 形态的 run
// （task 形态 run 的 run 详情本来就没有事件行，观察不到截断）。
func TestTaskEventsRunDetailUnpaginated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	fixture := startDagOperatorWaitFixture(t, ctx, "run-detail", "rundetail")
	token := fixture.Token
	orchestratorID := fixture.RunID

	// 就绪前提：等待登记可见说明 run 已经在等事件，child 的事件行已落库；再等「连续
	// 两次读取 id 序列一致」，确保断言时没有新行正在落库。
	var stableIDs []int

	pollUntil(t, ctx, func() (bool, error) {
		first := fetchRunDetailEvents(t, ctx, orchestratorID, token, "")
		if len(first) < 3 {
			return false, fmt.Errorf("run detail taskEvents has %d rows, need at least 3", len(first))
		}

		second := fetchRunDetailEvents(t, ctx, orchestratorID, token, "")
		if !slices.Equal(eventIDs(taskEventList{Rows: first}), eventIDs(taskEventList{Rows: second})) {
			return false, fmt.Errorf("run detail taskEvents still changing (%d then %d rows)", len(first), len(second))
		}

		stableIDs = eventIDs(taskEventList{Rows: second})
		return true, nil
	})

	// 默认（不含编排器事件）：run 详情与 task-events 路由读到的行 id 序列一致。
	_, routeDefault, _ := fetchTaskEvents(t, ctx, orchestratorID, token, "")
	require.Equal(t, stableIDs, eventIDs(routeDefault),
		"run detail must list the same events as the task-events route (both unpaginated)")

	// includeOrchestratorEvents=true：两条读取也必须一致，且行数比默认多（编排器的
	// 事件行在 run 详情这条路径同样受这个参数控制）。
	detailIncluded := fetchRunDetailEvents(t, ctx, orchestratorID, token, "includeOrchestratorEvents=true")
	_, routeIncluded, _ := fetchTaskEvents(t, ctx, orchestratorID, token, "includeOrchestratorEvents=true")
	require.Equal(t, eventIDs(taskEventList{Rows: detailIncluded}), eventIDs(routeIncluded),
		"run detail with includeOrchestratorEvents=true must match the task-events route")
	require.Greater(t, len(detailIncluded), len(stableIDs),
		"including orchestrator events must expose more rows than the default read")

	// 收尾：推 K 让 run 走完，不把等待中的 run 留到 ctx 取消。
	require.NoError(t, fixture.SDK.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))

	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, fixture.SDK, fixture.RunID)
		if err != nil {
			return false, err
		}
		if details.Status != rest.V1TaskStatusCOMPLETED {
			return false, fmt.Errorf("run status %s after pushing %q, want COMPLETED", details.Status, fixture.EventKey)
		}

		return true, nil
	})
}
