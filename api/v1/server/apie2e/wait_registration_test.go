//go:build e2e

package apie2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	dispatchercontracts "github.com/hatchet-dev/hatchet/internal/services/dispatcher/contracts"
	v1contracts "github.com/hatchet-dev/hatchet/internal/services/shared/proto/v1"
	"github.com/hatchet-dev/hatchet/pkg/client"
	"github.com/hatchet-dev/hatchet/pkg/client/operatorclient"
	"github.com/hatchet-dev/hatchet/pkg/client/rest"
	"github.com/hatchet-dev/hatchet/pkg/repository"
	hatchet "github.com/hatchet-dev/hatchet/sdks/go"
)

// TestWaitRegistrationThenEventWakesRun 验证核心契约：真实引擎上，
// durable task 的等待先在事件日志里登记（registeredAt 非空），登记之后发出的
// K 必须由该登记接住并把 run 从等待中唤醒——run 输出的 resumed_by 精确等于 K。
// 若是 60 秒 sleep 分支唤醒，resumed_by 会是 sleep 条件的 key（"sleep:1m0s"），
// 与 K 不相等，所以这个断言能区分「K 唤醒」和「sleep 到期」两条分支。
func TestWaitRegistrationThenEventWakesRun(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})

	entry := waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	// registeredAt 是登记事务的开始时刻（PostgreSQL NOW()），insertedAt 是条目追加事务的
	// 开始时刻；登记事务在追加事务提交之后才开始（ingestBuffer.submit 同步等待返回后才
	// 认领条目），所以 registeredAt 必然不早于 insertedAt，反向说明时间戳语义被改坏。
	require.False(t, entry.RegisteredAt.Before(entry.InsertedAt),
		"registeredAt (registration tx start) must not be earlier than insertedAt (append tx start)")

	entryJSON, err := json.Marshal(entry)
	require.NoError(t, err)
	t.Logf("event log entry before pushing %s: %s", fixture.EventKey, entryJSON)

	require.NoError(t, sdkClient(t).Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))

	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// ---------------------------------------------------------------------------
// wait fixture：真实引擎上的 durable task + Or(sleep 60s, USER_EVENT K)
// ---------------------------------------------------------------------------

// waitFixtureOptions 配置 startWaitFixture 的 fixture 行为。
type waitFixtureOptions struct {
	// evictionTTL 是 durable task 的 eviction TTL；零值 = 15 分钟（与
	// hatchet.DefaultDurableTaskEvictionPolicy 的默认 TTL 一致），即测试全程不发生
	// eviction。禁止用短 TTL 的 eviction 代替「registeredAt 后发 K」的正常流程。
	evictionTTL time.Duration

	// sleepDuration 是 Or 条件里 sleep 分支的时长；零值 = 60 秒。sleep 是兜底分支，
	// 必须远长于发 K 的等待时间，才能让「resumed_by == K」的断言有区分力。
	sleepDuration time.Duration

	// waits 是任务函数里顺序 WaitFor 的次数：1（默认）= 等一次 EventKey；
	// 2 = 先等 EventKey 并发送，再等 EventKey2——第二次等待必须挂在新日志节点上。
	waits int
}

// waitFixtureResult 是 startWaitFixture 交还给测试用例的全部句柄。
type waitFixtureResult struct {
	// RunID 是 workflow run 的 id（trigger 返回值）。
	RunID string
	// EventKey 是第一个等待条件的事件 key。
	EventKey string
	// EventKey2 是第二次等待条件的事件 key；waits < 2 时为空串。
	EventKey2 string
	// TaskID 是 or_wait_step 的 task external id（事件日志接口用它查询）。
	TaskID string
	// Ref 是 run 的引用，用于等待结果并读 step 输出。
	Ref *hatchet.WorkflowRunRef
}

// waitFixtureInput 是 fixture workflow 的空输入。
type waitFixtureInput struct{}

// waitFixtureContext 给每个用例一个 2 分钟 deadline 的独立 ctx，t.Cleanup 取消。
// waitForRegistration 依赖调用方 ctx 带 deadline：登记永不出现时靠它超时报错，
// 而不是卡到包级 go test -timeout 兜底。
func waitFixtureContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	return ctx
}

// startWaitFixture 注册一个带 durable task（or_wait_step）的 workflow 并启动专属
// worker，触发一次 run，返回 run id、事件 key、task external id 与 run 引用。
//
// fixture 的等待条件固定为 Or(sleep, USER_EVENT K)：sleep 分支默认 60 秒做兜底，
// USER_EVENT 分支挂本次 fixture 独有的随机 key——用例之间零共享状态，可单独 -run。
// durable task 的 eviction TTL 默认 15 分钟，测试全程不会发生 eviction。
//
// worker.Start() 成功后立即注册 t.Cleanup，停止失败用 t.Errorf 记录，不静默丢弃。
func startWaitFixture(t *testing.T, ctx context.Context, opts waitFixtureOptions) waitFixtureResult {
	t.Helper()

	if opts.sleepDuration <= 0 {
		opts.sleepDuration = 60 * time.Second
	}
	if opts.evictionTTL <= 0 {
		opts.evictionTTL = 15 * time.Minute
	}
	if opts.waits < 1 {
		opts.waits = 1
	}

	suffix := uuid.NewString()[:8]
	eventKey := fmt.Sprintf("wait-reg:event-%s-1", suffix)
	eventKey2 := fmt.Sprintf("wait-reg:event-%s-2", suffix)
	workflowName := fmt.Sprintf("wait-reg-%s", suffix)

	cli := sdkClient(t)

	runFn := func(taskCtx hatchet.DurableContext, input waitFixtureInput) (map[string]any, error) {
		if opts.waits >= 2 {
			// 两次顺序等待：第二次必须等在新的日志节点上，输出编码第二次的唤醒分支。
			first, err := taskCtx.WaitFor(hatchet.OrCondition(
				hatchet.SleepCondition(opts.sleepDuration),
				hatchet.UserEventCondition(eventKey, ""),
			))
			if err != nil {
				return nil, err
			}
			if len(first.Keys()) == 0 || first.Keys()[0] != eventKey {
				return nil, fmt.Errorf("first wait resumed by %v, want %q", first.Keys(), eventKey)
			}

			second, err := taskCtx.WaitFor(hatchet.OrCondition(
				hatchet.SleepCondition(opts.sleepDuration),
				hatchet.UserEventCondition(eventKey2, ""),
			))
			if err != nil {
				return nil, err
			}
			if len(second.Keys()) == 0 || second.Keys()[0] != eventKey2 {
				return nil, fmt.Errorf("second wait resumed by %v, want %q", second.Keys(), eventKey2)
			}

			return map[string]any{"resumed_by": second.Keys()[0]}, nil
		}

		waitResult, err := taskCtx.WaitFor(hatchet.OrCondition(
			hatchet.SleepCondition(opts.sleepDuration),
			hatchet.UserEventCondition(eventKey, ""),
		))
		if err != nil {
			return nil, err
		}
		keys := waitResult.Keys()
		if len(keys) == 0 {
			return nil, fmt.Errorf("wait returned no condition")
		}
		return map[string]any{"resumed_by": keys[0]}, nil
	}

	workflow := cli.NewWorkflow(workflowName)
	workflow.NewDurableTask("or_wait_step", runFn, hatchet.WithEvictionPolicy(&hatchet.EvictionPolicy{
		TTL: opts.evictionTTL,
	}))

	worker, err := cli.NewWorker(fmt.Sprintf("wait-reg-worker-%s", suffix),
		hatchet.WithWorkflows(workflow),
		hatchet.WithDurableSlots(5),
	)
	require.NoError(t, err)

	stopWorker, err := worker.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := stopWorker(); err != nil {
			t.Errorf("stopping wait fixture worker: %v", err)
		}
	})

	ref, err := workflow.RunNoWait(ctx, waitFixtureInput{})
	require.NoError(t, err)

	taskID := taskExternalIDForReadableId(t, ctx, cli, ref.RunId, "or_wait_step")

	return waitFixtureResult{
		RunID:     ref.RunId,
		EventKey:  eventKey,
		EventKey2: eventKey2,
		TaskID:    taskID,
		Ref:       ref,
	}
}

// ---------------------------------------------------------------------------
// 用例（每个用例独立 fixture，可单独 -run，用例间零共享状态）
// ---------------------------------------------------------------------------

// TestWaitRegistrationSingleTask 验证事件日志查询不依赖 DAG：不带 parent 的单 task
// run，按该 task 自己的 external id 就能读到等待登记并完成同一套「登记→发 K→唤醒」流程。
func TestWaitRegistrationSingleTask(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	// 单 task workflow（无 DAG 编排器）：run 里只有 or_wait_step 一个 task，
	// fixture 轮询的 TaskID 必须就是这个 task 自己的 external id。
	details := runDetails(t, ctx, cli, fixture.RunID)
	require.Len(t, details.TaskRuns, 1, "single-task fixture run must contain exactly the or_wait_step task")
	require.Equal(t, fixture.TaskID, details.TaskRuns["or_wait_step"].ExternalId.String(),
		"fixture must poll the event log by the task's own external id")

	entry := waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	entryJSON, err := json.Marshal(entry)
	require.NoError(t, err)
	t.Logf("event log entry before pushing %s: %s", fixture.EventKey, entryJSON)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))

	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// TestWaitRegistrationDuringShortTTLEviction 是唯一允许短 TTL 的用例：登记之后先等
// worker 把等待中的 run 按 3 秒 TTL 逐出（释放 slot），再发 K——K 到达后引擎恢复
// run 并重放到等待点，输出必须精确等于 K。只等 COMPLETED 会把「sleep 到期后完成」
// 的假绿放进来，所以断言固定走 resumed_by。
func TestWaitRegistrationDuringShortTTLEviction(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{evictionTTL: 3 * time.Second})
	cli := sdkClient(t)

	entry := waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	entryJSON, err := json.Marshal(entry)
	require.NoError(t, err)
	t.Logf("event log entry before eviction and pushing %s: %s", fixture.EventKey, entryJSON)

	// 等 eviction 真的发生（run 详情里 task 带 IsEvicted 标记），证明这个用例走的是
	// 「逐出→事件到达→恢复重放」，不是常驻内存等待。
	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, cli, fixture.RunID)
		if err != nil {
			return false, err
		}
		task, ok := details.TaskRuns["or_wait_step"]
		if !ok {
			return false, fmt.Errorf("run %s has no or_wait_step task yet", fixture.RunID)
		}
		return task.IsEvicted, nil
	})

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))

	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// TestWaitRegistrationMultipleWaits 验证同一 task 的第二次等待挂在新日志节点上：
// K1 满足后任务重入并登记 K2，K2 的登记不能误用 K1 的历史条目——nodeId 必须严格
// 大于第一次，且输出编码的是第二次的唤醒分支（K2）。
func TestWaitRegistrationMultipleWaits(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{waits: 2})
	cli := sdkClient(t)

	entry1 := waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	entry1JSON, err := json.Marshal(entry1)
	require.NoError(t, err)
	t.Logf("first wait entry before pushing %s: %s", fixture.EventKey, entry1JSON)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"seq": 1}))

	// 第二次等待：helper 只认「已登记（registeredAt 非空）且未满足」的 K2 条目，
	// K1 的已满足条目 key 不同、不会干扰匹配。
	entry2 := waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey2)
	require.Greater(t, entry2.NodeID, entry1.NodeID, "second wait must be a new log node")

	entry2JSON, err := json.Marshal(entry2)
	require.NoError(t, err)
	t.Logf("second wait entry before pushing %s: %s", fixture.EventKey2, entry2JSON)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey2, map[string]any{"seq": 2}))

	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey2)
}

// TestWaitRegistrationSatisfiedEntryDoesNotSendAgain 钉住 helper 的防双发护栏：K 被消费
// （等待条目已满足）之后，再对这个 key 等登记必须被拒绝——重复的 K 会被旧登记吞掉或
// 丢失。拒绝是通过返回值交给调用方的：waitForRegistrationErr 返回一个错误，错误里说明
// 该 key 已满足；用例直接调它并断言这个错误。
func TestWaitRegistrationSatisfiedEntryDoesNotSendAgain(t *testing.T) {
	ctx := waitFixtureContext(t)
	token := tenantToken(t, defaultTenantID(t))

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})
	cli := sdkClient(t)

	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	require.NoError(t, cli.Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	// run 已完成、K 已消费：等已满足条目在事件日志里可见（拒绝的依据就是它），
	// 同时确认没有留下新的未满足登记。
	var scan registrationScan
	pollUntil(t, ctx, func() (bool, error) {
		scan = scanRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)
		if scan.satisfied == nil {
			return false, fmt.Errorf("no satisfied entry for %q yet", fixture.EventKey)
		}
		return true, nil
	})

	require.NotNil(t, scan.satisfied.SatisfiedAt, "consumed key must carry satisfiedAt")
	require.Nil(t, scan.ready,
		"a consumed key must not leave a fresh unsatisfied registration: a second K would hit it and be swallowed")

	// 再等同一个 key：必须立刻返回错误。给一个很短的 ctx——如果它没有拒绝而是一直等，
	// 5 秒后 pollUntil 会让用例在这里失败。
	refuseCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	again, err := waitForRegistrationErr(t, refuseCtx, fixture.TaskID, token, fixture.EventKey)
	require.Error(t, err, "waiting again for a consumed key must be refused")
	require.ErrorContains(t, err, fmt.Sprintf("event key %q", fixture.EventKey),
		"the refusal must name the key that was consumed")
	require.ErrorContains(t, err, "already satisfied",
		"the refusal must say the key was already satisfied")
	require.ErrorContains(t, err, "refusing to wait",
		"the refusal must say it refuses to wait")
	require.Zero(t, again, "a refused wait must not hand back an entry")
}

// ---------------------------------------------------------------------------
// 租户隔离与失败路径用例（零实现改动：只钉住现有鉴权行为，不新增任何生产代码）
// ---------------------------------------------------------------------------

// 拒绝层标志性文案。echo 默认错误处理器把 echo.NewHTTPError 携带的 message 原样
// 放进响应 JSON，所以断言文案等于把「拒绝发生在哪一层」钉进测试，而不是只看状态码：
//   - populator 的跨租户 403：URL 租户与 task 归属不符（populator.go 的
//     traverseNode，"not authorized to access this resource"）；
//   - authn 的凭证 403：无 token 或 JWT 租户与 context 租户不符
//     （authn/middleware.go 的 handleBearerAuth，"Please provide valid credentials"）；
//   - populator 的资源不存在 404：task 查不到（pgx.ErrNoRows 在 populate 里映射成
//     "not found"）。
//
// 中间件顺序是 headers → populator → authn → authz：URL 租户错配在 populator 先拒
// （此时 token 还没被验证），token 错配只有 URL 对了才轮得到 authn 拒。
const (
	populatorForbiddenPhrase = "not authorized to access this resource"
	populatorNotFoundPhrase  = "not found"
	authnForbiddenPhrase     = "Please provide valid credentials"
)

// assertRejectedEventLogResponse 断言一次针对等待中 task 的事件日志请求被正确拒绝：
// 状态码正确、响应体带期望拒绝层的标志性文案，且不含该 task 的任何等待数据
// （事件 key、WAIT_FOR 条目、run id）。错配的请求若返回 200 或泄露数据，就是越权
// bug——这里直接失败，不放宽断言。
func assertRejectedEventLogResponse(t *testing.T, fixture waitFixtureResult, status int, body []byte, wantStatus int, wantLayerPhrase string) {
	t.Helper()

	require.Equal(t, wantStatus, status, "response body: %s", body)
	require.Contains(t, string(body), wantLayerPhrase,
		"rejection must come from the expected middleware layer, body: %s", body)
	require.NotContains(t, string(body), fixture.EventKey,
		"rejected response must not leak the wait event key")
	require.NotContains(t, string(body), "WAIT_FOR",
		"rejected response must not leak wait-for entries")
	require.NotContains(t, string(body), fixture.RunID,
		"rejected response must not leak the run id")
}

// TestWaitRegistrationTenantIsolation 把 URL 租户段 / JWT 租户 / task 归属三方错配
// 矩阵逐一钉住。等待中的 task 归默认租户（下称租户 A）所有；createTenant 造出的
// 第二租户（下称租户 B）与该 task 无任何归属关系。矩阵与期望：
//
//	URL=A / JWT=A / task=A  => 200（等待条目对 owner 可见）
//	URL=B / JWT=B / task=A  => 403（populator：task 归属与 URL 租户不符）
//	URL=A / JWT=B / task=A  => 403（authn：JWT 租户与 context 租户不符）
//	URL=B / JWT=A / task=A  => 403（populator：同行 2，token 归属不影响判断）
//	随机不存在 task          => 404（populator：资源不存在，owner 也不可见）
//
// 每行独立子测试，可随父测试一起跑也可单独 -run 匹配。
func TestWaitRegistrationTenantIsolation(t *testing.T) {
	ctx := waitFixtureContext(t)
	tenantA := defaultTenantID(t)
	tokenA := tenantToken(t, tenantA)

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})

	// 矩阵第 1 行同时也是后续错配行的就绪前提：waitForRegistration 只在事件日志
	// 接口以 200 读到「已登记未满足」条目后才返回——此刻 task 行已对外可见，
	// 错配行不会因「OLAP 行异步落库未完成」的暂时 404 被误判。
	waitForRegistration(t, ctx, fixture.TaskID, tokenA, fixture.EventKey)

	tenantB := createTenant(t)
	tokenB := tenantToken(t, tenantB.ID)

	eventLogPath := func(tenantID uuid.UUID, taskID string) string {
		return fmt.Sprintf("/api/v1/stable/tenants/%s/durable-tasks/%s", tenantID, taskID)
	}

	t.Run("owner_reads_own_wait_entry", func(t *testing.T) {
		// 第 1 行的显式正向断言：owner 读自己的 task 是 200 且能看到已登记的等待
		// 条目——证明隔离是「该拒的拒、该见的见」，不是接口对谁都拒绝的假绿。
		status, body := apiGet(t, ctx, eventLogPath(tenantA, fixture.TaskID), tokenA)
		require.Equal(t, http.StatusOK, status, "response body: %s", body)

		entries, err := decodeDurableEventLog(body)
		require.NoError(t, err)

		matched := false
		for _, candidate := range entries {
			if hasUserEvent(candidate, fixture.EventKey) {
				matched = true
				require.NotNil(t, candidate.RegisteredAt)
				require.False(t, candidate.IsSatisfied)
			}
		}
		require.True(t, matched,
			"owner must see its own registered wait entry for %q, body: %s", fixture.EventKey, body)
	})

	t.Run("url_b_token_b_rejected_at_populator", func(t *testing.T) {
		// 第 2 行：URL 租户 B 与 task 归属 A 不符——populator 层先拒（此时 token
		// 合法与否根本没被检查，B/B 与 B/A 两行走同一拒绝点）。
		status, body := apiGet(t, ctx, eventLogPath(tenantB.ID, fixture.TaskID), tokenB)
		t.Logf("URL=B / JWT=B / task=A => status %d, body: %s", status, body)
		assertRejectedEventLogResponse(t, fixture, status, body, http.StatusForbidden, populatorForbiddenPhrase)
	})

	t.Run("url_a_token_b_rejected_at_authn", func(t *testing.T) {
		// 第 3 行：URL 与 task 归属一致（populator 放行），JWT 租户 B 与 context
		// 租户 A 不符——authn 层拒。
		status, body := apiGet(t, ctx, eventLogPath(tenantA, fixture.TaskID), tokenB)
		t.Logf("URL=A / JWT=B / task=A => status %d, body: %s", status, body)
		assertRejectedEventLogResponse(t, fixture, status, body, http.StatusForbidden, authnForbiddenPhrase)
	})

	t.Run("url_b_token_a_rejected_at_populator", func(t *testing.T) {
		// 第 4 行：URL 租户错配 + token 归属租户 A——同样在 populator 层拒，
		// 且不得因「token 是 owner 的」而放行。
		status, body := apiGet(t, ctx, eventLogPath(tenantB.ID, fixture.TaskID), tokenA)
		t.Logf("URL=B / JWT=A / task=A => status %d, body: %s", status, body)
		assertRejectedEventLogResponse(t, fixture, status, body, http.StatusForbidden, populatorForbiddenPhrase)
	})

	t.Run("unknown_task_rejected_with_404", func(t *testing.T) {
		// 第 5 行：owner 自己的 URL + 自己的 token，但 task id 随机不存在——
		// populator 层查无此 task，404；不泄露真实 task 的任何数据。
		status, body := apiGet(t, ctx, eventLogPath(tenantA, uuid.NewString()), tokenA)
		t.Logf("URL=A / JWT=A / task=random => status %d, body: %s", status, body)
		assertRejectedEventLogResponse(t, fixture, status, body, http.StatusNotFound, populatorNotFoundPhrase)
	})

	// 收尾：上面的请求全是被拒绝的，run 还在等待。推 K 让它正常结束，不把等待中的 run
	// 留到 ctx 取消。
	require.NoError(t, sdkClient(t).Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// TestWaitRegistrationAnonymous 钉住矩阵的无凭证行：不带 Authorization 头打 owner
// 自己的路径（URL 与 task 归属一致，populator 放行），必须在 authn 层 403，
// 且响应不泄露等待条目。
func TestWaitRegistrationAnonymous(t *testing.T) {
	ctx := waitFixtureContext(t)
	tenantID := defaultTenantID(t)
	token := tenantToken(t, tenantID)

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})

	// 就绪前提与矩阵测试相同：先等登记可见，避免把「OLAP 行还没落库的暂时 404」
	// 误当成鉴权拒绝。
	waitForRegistration(t, ctx, fixture.TaskID, token, fixture.EventKey)

	path := fmt.Sprintf("/api/v1/stable/tenants/%s/durable-tasks/%s", tenantID, fixture.TaskID)

	status, body := apiGet(t, ctx, path, "")
	t.Logf("no token / task=A => status %d, body: %s", status, body)
	assertRejectedEventLogResponse(t, fixture, status, body, http.StatusForbidden, authnForbiddenPhrase)

	// 收尾：上面的请求被拒绝，run 还在等待。推 K 让它正常结束，不把等待中的 run 留到
	// ctx 取消。
	require.NoError(t, sdkClient(t).Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)
}

// ---------------------------------------------------------------------------
// DAG operator 用例：operatorclient 声明式条件路径
// ---------------------------------------------------------------------------

// TestWaitRegistrationDAGOperator 验证 DAG operator 路径上的同一契约：workflow 由
// operatorclient 以声明式条件注册（durable child 挂同一 OrGroupId 的 60 秒 sleep 与
// USER_EVENT K，Action=QUEUE），等待登记写在 DAG 编排器（orchestrator）task 的事件
// 日志上；按编排器 external id 等 registeredAt 之后发 K，K 命中的 child（or_wait_step）
// 被 operator 会话执行。
func TestWaitRegistrationDAGOperator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	fixture := startDagOperatorWaitFixture(t, ctx, "wait-reg", "waitregdag")

	token := fixture.Token
	eventKey := fixture.EventKey
	sdk := fixture.SDK
	ref := fixture.Ref
	waitAction := fixture.WaitAction
	tenantID := defaultTenantID(t)

	// 编排器 external id = run 根 id（trigger 返回值，仓储层按它识别 IsDagOrchestrator）；
	// 不写死 uuid，也绝不拿 child 的 external id 冒充编排器。
	orchestratorID := fixture.RunID

	// 等待登记挂在编排器自己的事件日志上（DAG 编排器经 DurableTaskWaitForRequest 以
	// 编排器 external id 注册）。
	entry := waitForRegistration(t, ctx, orchestratorID, token, eventKey)

	require.Equal(t, orchestratorID, entry.TaskExternalID,
		"the WAIT_FOR entry must live on the orchestrator's own event log, not on a child")

	entryJSON, err := json.Marshal(entry)
	require.NoError(t, err)
	t.Logf("orchestrator event log entry before pushing %s: %s", eventKey, entryJSON)

	require.NoError(t, sdk.Events().Push(ctx, eventKey, map[string]any{"approved": true}))

	// K 命中后 DAG 编排器才触发 wait child：child 此刻被创建、由 operator 会话执行。
	// 断言它真的被执行（COMPLETED 且输出来自 serve 循环），而不是拿「run 完成」糊弄。
	var waitChild *client.TaskRunDetails
	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, sdk, ref.RunId)
		if err != nil {
			return false, err
		}
		wait, ok := details.TaskRuns["or_wait_step"]
		if !ok {
			return false, fmt.Errorf("wait child not visible in run %s yet (only created after the wait is satisfied)", ref.RunId)
		}
		if wait.Status != rest.V1TaskStatusCOMPLETED {
			return false, fmt.Errorf("wait child status %s, want COMPLETED", wait.Status)
		}
		waitChild = wait
		return true, nil
	})

	var waitOutput struct {
		Ran string `json:"ran"`
	}
	require.NoError(t, json.Unmarshal(waitChild.Output, &waitOutput))
	require.Equal(t, waitAction, waitOutput.Ran,
		"the K-matched child must have been executed by the operator session")

	// 确定性断言：唤醒这次等待的是事件 K，不是 60 秒 sleep 到期。只看「child 完成、输出
	// 匹配、run 完成」分不出这两种情况——事件没接住时 sleep 到期后这三项照样成立。
	// 等待条目满足后会把「哪个条件唤醒的、带了什么数据」记进结果数据，这里读出来核对。
	wakeResult := satisfiedWaitWakeResult(t, ctx, tenantID, entry)

	require.Equal(t, []string{eventKey}, wakeResult.wokeBy(),
		"the wait must be woken by the user event alone; a sleep-branch wake would carry the sleep key instead")
	eventData := wakeResult.dataFor(eventKey)
	require.Len(t, eventData, 1, "the woken entry must carry exactly the pushed event's payload")
	require.JSONEq(t, `{"approved": true}`, string(eventData[0]),
		"the woken entry must carry the payload pushed for the user event")

	// 终态断言用最后一次详情读取：setupChild 是可见性轮询时的快照，可能尚未完成，
	// 不能拿旧快照断言终态。
	details := runDetails(t, ctx, sdk, ref.RunId)
	require.Equal(t, rest.V1TaskStatusCOMPLETED, details.TaskRuns["dag_setup"].Status, "setup child must have completed")
	require.Equal(t, rest.V1TaskStatusCOMPLETED, details.TaskRuns["or_wait_step"].Status, "wait child must have completed")
	require.Equal(t, rest.V1TaskStatusCOMPLETED, details.Status, "the whole DAG run must complete after K")
}

// enableDagOperatorEntitlement 把租户的 dag_operator entitlement 置真（无则插入），并登记
// t.Cleanup 在用例结束后恢复原值：原来有这一行就改回去，原来没有这一行就删掉。
// 不恢复的话开关会一直开着，影响同一进程里后面跑的用例。
//
// Cleanup 执行时用例的 ctx 已经取消，所以恢复用自己的带超时的 context.Background()。
// 调用方要先登记连接的 Cleanup 再调它：Cleanup 后登记的先执行，恢复时连接还开着。
func enableDagOperatorEntitlement(t *testing.T, ctx context.Context, conn *pgx.Conn, tenantID uuid.UUID) {
	t.Helper()

	var original *bool

	err := conn.QueryRow(ctx, `SELECT dag_operator FROM tenant_entitlement WHERE tenant_id = $1`, tenantID).Scan(&original)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		restoreCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var restoreErr error
		if original == nil {
			_, restoreErr = conn.Exec(restoreCtx, `DELETE FROM tenant_entitlement WHERE tenant_id = $1`, tenantID)
		} else {
			_, restoreErr = conn.Exec(restoreCtx, `
				UPDATE tenant_entitlement SET dag_operator = $2, updated_at = NOW()
				WHERE tenant_id = $1
			`, tenantID, *original)
		}

		if restoreErr != nil {
			t.Errorf("restoring the dag_operator entitlement of tenant %s: %v", tenantID, restoreErr)
		}
	})

	_, err = conn.Exec(ctx, `
		INSERT INTO tenant_entitlement (tenant_id, dag_operator)
		VALUES ($1, TRUE)
		ON CONFLICT (tenant_id) DO UPDATE SET dag_operator = TRUE, updated_at = NOW()
	`, tenantID)
	require.NoError(t, err)
}

// workerActionIds 从数据库直读 worker 已挂的 action id 列表（Flush 的 ack 提交 delta，
// 但要查库才能确认 action set 已提交）。
func workerActionIds(ctx context.Context, conn *pgx.Conn, workerID string) ([]string, error) {
	rows, err := conn.Query(ctx, `
		SELECT a."actionId"
		FROM "_ActionToWorker" atw
		JOIN "Action" a ON a."id" = atw."A"
		WHERE atw."B" = $1
		ORDER BY a."actionId"
	`, uuid.MustParse(workerID))
	if err != nil {
		return nil, fmt.Errorf("querying worker actions: %w", err)
	}
	defer rows.Close()

	actions := []string{}
	for rows.Next() {
		var action string
		if err := rows.Scan(&action); err != nil {
			return nil, fmt.Errorf("scanning worker action: %w", err)
		}
		actions = append(actions, action)
	}

	return actions, rows.Err()
}

// dagWaitFixture 汇总 DAG operator 等待用例共享准备步骤（startDagOperatorWaitFixture）的结果。
type dagWaitFixture struct {
	WorkflowName string
	EventKey     string
	// RunID 是 run 根 id，也等于 DAG 编排器的 external id（仓储层按它识别编排器）。
	RunID string
	// WaitAction 是 durable child 的 action 名；serve 循环执行 child 时把它写进输出，
	// 用例拿它验证 child 真的是 operator 会话执行的。
	WaitAction string
	Token      string
	Ref        *hatchet.WorkflowRunRef
	SDK        *hatchet.Client
}

// startDagOperatorWaitFixture 建一个「dag_setup → durable Or(60s sleep, USER_EVENT K)
// child」的 DAG operator workflow 并触发 run，等 setup child 可见后返回。等待登记写在
// 编排器（external id == run 根 id）自己的事件日志上，用 fixture.EventKey 等。
//
// 准备步骤（TestWaitRegistrationDAGOperator 与 TestTaskEventsOrchestrator 共用，差异
// 只有名字前缀）：建数据库连接、开 dag_operator entitlement、拼声明式 conditions 与
// CreateWorkflowVersionRequest、连 operator 会话、PutWorkflow（返回的 actions 必须恰好
// 是两个 child action，不能带编排器 action）、Flush 后等 action 挂到 worker、起
// serveWaitRegDAGActions 的 serve 循环、触发 run、轮询到 setup child 可见且没有 child
// 冒充编排器 id。清理（连接、entitlement 还原、operator client、会话、serve goroutine）
// 全部挂 t.Cleanup。
//
// namePrefix 拼进 workflow 名/事件 key/会话名，actionPrefix 拼进两个 action 名；两者
// 都带随机后缀，避免不同用例的 action 相互命中。
func startDagOperatorWaitFixture(t *testing.T, ctx context.Context, namePrefix, actionPrefix string) dagWaitFixture {
	t.Helper()

	token := tenantToken(t, defaultTenantID(t))
	tenantID := defaultTenantID(t)

	conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(ctx); err != nil {
			t.Errorf("closing database connection: %v", err)
		}
	})

	// workflow 注册时按租户的 dag_operator entitlement 决定是否生成 DAG 编排器 step
	//（createWorkflowVersionTxs → isDagOperatorEnabled），所以必须先开开关再注册。
	enableDagOperatorEntitlement(t, ctx, conn, tenantID)

	suffix := uuid.NewString()[:8]
	setupAction := fmt.Sprintf("%s:setup-%s", actionPrefix, suffix)
	waitAction := fmt.Sprintf("%s:wait-%s", actionPrefix, suffix)
	eventKey := fmt.Sprintf("%s:event-%s-dag", namePrefix, suffix)

	// 声明式条件：同一个 OrGroupId 的 60 秒 sleep 与 USER_EVENT K，Action=QUEUE——
	// 任意一支命中都会让 DAG 编排器触发这个 durable child。
	orGroupID := uuid.NewString()
	conditions := &v1contracts.TaskConditions{
		SleepConditions: []*v1contracts.SleepMatchCondition{{
			Base: &v1contracts.BaseMatchCondition{
				ReadableDataKey: "sleep",
				Action:          v1contracts.Action_QUEUE,
				OrGroupId:       orGroupID,
			},
			SleepFor: "60s",
		}},
		UserEventConditions: []*v1contracts.UserEventMatchCondition{{
			Base: &v1contracts.BaseMatchCondition{
				ReadableDataKey: eventKey,
				Action:          v1contracts.Action_QUEUE,
				OrGroupId:       orGroupID,
			},
			UserEventKey: eventKey,
		}},
	}

	wf := &v1contracts.CreateWorkflowVersionRequest{
		Name: fmt.Sprintf("%s-dag-%s", namePrefix, suffix),
		Tasks: []*v1contracts.CreateTaskOpts{
			{
				ReadableId: "dag_setup",
				Action:     setupAction,
				Timeout:    "60s",
			},
			{
				ReadableId: "or_wait_step",
				Action:     waitAction,
				Timeout:    "5m",
				Parents:    []string{"dag_setup"},
				IsDurable:  true,
				Conditions: conditions,
			},
		},
	}

	// operator 会话：注册 workflow、挂上两个 action、跑一个把 START_STEP_RUN 完成掉
	// 的 serve 循环（child 的真实执行者就是这条会话）。durable child 需要 durable slot
	// 才会被指派（与 operatore2e 的 durable 会话同款配置）。
	v0, err := client.New()
	require.NoError(t, err)
	closeOperatorClientOnCleanup(t, v0)

	session, err := v0.Operator().Connect(ctx, &operatorclient.ConnectRequest{
		Name:       fmt.Sprintf("%s-dag-operator-%s", namePrefix, suffix),
		SlotConfig: map[string]int32{"default": 10, "durable": 10},
	})
	require.NoError(t, err)

	resp, actions, err := session.PutWorkflow(ctx, wf)
	require.NoError(t, err)
	require.NotEmpty(t, resp.GetId())
	require.ElementsMatch(t, []string{setupAction, waitAction}, actions,
		"PutWorkflow must return exactly the two task actions, not an orchestrator action")

	session.AddActions(actions...)
	require.NoError(t, session.Flush(ctx))

	// Flush 的 ack 只保证 delta 落库。触发 workflow 之前轮询到两个 action 都已经挂在
	// 这个 worker 上（直接查库确认），避免 run 起来时 worker 还没有可用的 action。
	workerID := session.Registration().WorkerId
	pollUntil(t, ctx, func() (bool, error) {
		linked, err := workerActionIds(ctx, conn, workerID)
		if err != nil {
			return false, err
		}
		for _, action := range actions {
			if !slices.Contains(linked, action) {
				return false, nil
			}
		}
		return true, nil
	})

	// serve 循环的 goroutine 要等会话关闭（action/error 通道关闭）才退出；清理顺序
	// 固定为「先关会话、再等 goroutine 齐」——顺序颠倒 wg.Wait 会一直等到 ctx 到期。
	waitServe := serveWaitRegDAGActions(t, ctx, session)
	t.Cleanup(func() {
		if err := session.Close(); err != nil {
			t.Errorf("closing operator session: %v", err)
		}
		waitServe()
	})

	sdk := sdkClient(t)
	ref, err := sdk.RunNoWait(ctx, wf.Name, map[string]any{})
	require.NoError(t, err)

	// 通过 run details 确认 run 已成 DAG 形态：setup child 可见，且没有任何 child 冒充
	// 编排器 id（仓储层 GetWorkflowRunResultDetails 刻意不把编排器放进 TaskRuns，只回
	// children）。durable wait child 在条件满足前不会被触发，TaskRuns 里还没有它，等它
	// 只会白等到 sleep 分支兜底。
	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, sdk, ref.RunId)
		if err != nil {
			return false, err
		}
		if _, hasSetup := details.TaskRuns["dag_setup"]; !hasSetup {
			ids := make([]string, 0, len(details.TaskRuns))
			for id := range details.TaskRuns {
				ids = append(ids, id)
			}
			return false, fmt.Errorf("run %s setup child not visible yet (visible tasks: %v)", ref.RunId, ids)
		}
		for _, task := range details.TaskRuns {
			require.NotEqual(t, task.ExternalId.String(), ref.RunId,
				"run details must not expose a child as the DAG orchestrator id")
		}

		return true, nil
	})

	return dagWaitFixture{
		WorkflowName: wf.Name,
		EventKey:     eventKey,
		RunID:        ref.RunId,
		WaitAction:   waitAction,
		Token:        token,
		Ref:          ref,
		SDK:          sdk,
	}
}

// serveWaitRegDAGActions 把会话收到的每个 START_STEP_RUN 以 STARTED+COMPLETED 完成掉，
// 输出编码被执行的 action id（{"ran": <actionId>}），供用例断言 child 真的被执行。
// 返回等齐内部 goroutine 的函数——调用方负责先关会话（让 action/error 通道关闭）再调它。
func serveWaitRegDAGActions(t *testing.T, ctx context.Context, session operatorclient.Session) func() {
	t.Helper()

	actions, errCh, err := session.Actions(ctx)
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for action := range actions {
			if action.ActionType != dispatchercontracts.ActionType_START_STEP_RUN {
				continue
			}
			wg.Add(1)
			go func(action *dispatchercontracts.AssignedAction) {
				defer wg.Done()
				if _, err := session.SendStepActionEvent(ctx, dagStepActionEvent(action,
					dispatchercontracts.StepActionEventType_STEP_EVENT_TYPE_STARTED, "")); err != nil {
					t.Logf("could not send started event: %v", err)
					return
				}
				output, _ := json.Marshal(map[string]string{"ran": action.ActionId})
				if _, err := session.SendStepActionEvent(ctx, dagStepActionEvent(action,
					dispatchercontracts.StepActionEventType_STEP_EVENT_TYPE_COMPLETED, string(output))); err != nil {
					t.Logf("could not send completed event: %v", err)
				}
			}(action)
		}
	}()

	go func() {
		defer wg.Done()
		for err := range errCh {
			t.Logf("operator listener error: %v", err)
		}
	}()

	return wg.Wait
}

// dagStepActionEvent 用 action 自带的标识构造一条 step action 事件。
func dagStepActionEvent(action *dispatchercontracts.AssignedAction, eventType dispatchercontracts.StepActionEventType, payload string) *dispatchercontracts.StepActionEvent {
	retryCount := action.RetryCount

	return &dispatchercontracts.StepActionEvent{
		JobId:             action.JobId,
		JobRunId:          action.JobRunId,
		TaskId:            action.TaskId,
		TaskRunExternalId: action.TaskRunExternalId,
		ActionId:          action.ActionId,
		EventTimestamp:    timestamppb.Now(),
		EventType:         eventType,
		EventPayload:      payload,
		RetryCount:        &retryCount,
	}
}

// waitWakeResult 是一条 WAIT_FOR 条目满足后记下的结果数据的形状：
// {动作: {条件的 readable key: [命中时带的数据]}}。只有已满足的条件才会出现在里面，
// Or 组里谁先命中就只有谁：事件命中时只有事件 key，sleep 到期时只有 sleep 的 key。
type waitWakeResult map[string]map[string][]json.RawMessage

// wokeBy 返回结果数据里出现的全部 readable key（已排序）。
func (w waitWakeResult) wokeBy() []string {
	keys := make([]string, 0)

	for _, byKey := range w {
		for key := range byKey {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	return keys
}

// dataFor 返回 readable key 为 key 的条件命中时带的数据；没有这个 key 时为 nil。
func (w waitWakeResult) dataFor(key string) []json.RawMessage {
	for _, byKey := range w {
		if data, ok := byKey[key]; ok {
			return data
		}
	}

	return nil
}

// satisfiedWaitWakeResult 读 entry（一条 WAIT_FOR 条目）满足后记下的结果数据：哪个条件
// 把它唤醒的、带了什么数据。引擎唤醒编排器、给它回放等待结果时读的就是这份数据
// （GetSatisfiedDurableEvents）。
//
// 条目还没满足时直接失败，所以调用方必须在等待已经被唤醒之后才调它。
func satisfiedWaitWakeResult(t *testing.T, ctx context.Context, tenantID uuid.UUID, entry durableEventLogEntry) waitWakeResult {
	t.Helper()

	taskExternalID := uuid.MustParse(entry.TaskExternalID)

	task, err := serverConfig(t).V1.Tasks().GetTaskByExternalId(ctx, tenantID, taskExternalID, true)
	require.NoError(t, err)

	satisfied, err := serverConfig(t).V1.DurableEvents().GetSatisfiedDurableEvents(
		ctx,
		tenantID,
		[]repository.TaskExternalIdNodeIdBranchId{{
			TaskExternalId: taskExternalID,
			NodeId:         entry.NodeID,
			BranchId:       entry.BranchID,
		}},
		repository.TaskInsertedAtRange{Min: task.InsertedAt, Max: task.InsertedAt},
	)
	require.NoError(t, err)
	require.Len(t, satisfied, 1,
		"the WAIT_FOR entry (node %d) on task %s must be satisfied", entry.NodeID, entry.TaskExternalID)

	var result waitWakeResult
	require.NoError(t, json.Unmarshal(satisfied[0].Result, &result))

	return result
}

func strPtr(s string) *string {
	return &s
}

func TestHasUserEventIncludesOrGroups(t *testing.T) {
	entry := durableEventLogEntry{
		Kind: "WAIT_FOR",
		WaitData: []durableWaitItem{{
			Or: []durableCondition{
				{Kind: "SLEEP"},
				{Kind: "USER_EVENT", EventKey: strPtr("approval:run-123")},
			},
		}},
	}
	require.True(t, hasUserEvent(entry, "approval:run-123"))
	require.False(t, hasUserEvent(entry, "approval:other"))
}

// TestHasUserEventTable 用表驱动把 hasUserEvent 的匹配规则逐条钉住：
// 只有 kind=WAIT_FOR 的条目、且顶层挂着同名 USER_EVENT 才算命中（Or 组内的匹配由
// TestHasUserEventIncludesOrGroups 覆盖）。
func TestHasUserEventTable(t *testing.T) {
	sleepKind := "SLEEP"
	userKind := "USER_EVENT"

	tests := []struct {
		name     string
		entry    durableEventLogEntry
		eventKey string
		want     bool
	}{
		{
			name: "top level user event match",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     true,
		},
		{
			name: "top level user event different key",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:2",
			want:     false,
		},
		{
			// 条目本身不是 WAIT_FOR（比如 RUN/MEMO 日志）时，
			// 即使 key 相同也不能当成等待条件命中。
			name: "non wait for kind never matches",
			entry: durableEventLogEntry{
				Kind: "RUN",
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			// sleep 条件没有 eventKey，不该被误判成命中。
			name: "sleep only wait never matches",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					Kind:            &sleepKind,
					SleepDurationMs: int64Ptr(1000),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			// kind 缺失（解码半残数据）时不能命中。
			name: "nil condition kind never matches",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			// 条件 kind 存在但 eventKey 缺失时不能命中。
			name: "nil event key never matches",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					Kind: &userKind,
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			// 空等待数据（比如非等待类条目）不命中。
			name:     "no wait data never matches",
			entry:    durableEventLogEntry{Kind: "WAIT_FOR"},
			eventKey: "k:1",
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, hasUserEvent(tt.entry, tt.eventKey))
		})
	}
}

// TestDecodeDurableEventLogTable 钉住解码契约：响应是 JSON 数组（不是对象包装），
// 字段名与 OpenAPI 生成类型（gen.V1DurableEventLogEntry）的 JSON 标签一一对应。
func TestDecodeDurableEventLogTable(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantCount int
		check     func(t *testing.T, entries []durableEventLogEntry)
		wantErr   bool
	}{
		{
			name: "wait for entry with registration and or group",
			body: `[
				{
					"taskExternalId": "01990aa6-9d7f-7f38-b6d8-c1e48fd7b9cc",
					"nodeId": 3,
					"branchId": 1,
					"kind": "WAIT_FOR",
					"insertedAt": "2026-12-10T08:00:00Z",
					"registeredAt": "2026-12-10T08:00:01Z",
					"isSatisfied": false,
					"waitData": [
						{
							"kind": "SLEEP",
							"sleepDurationMs": 60000
						},
						{
							"or": [
								{"kind": "SLEEP", "sleepDurationMs": 60000},
								{"kind": "USER_EVENT", "eventKey": "k:1"}
							]
						}
					]
				}
			]`,
			wantCount: 1,
			check: func(t *testing.T, entries []durableEventLogEntry) {
				e := entries[0]
				require.Equal(t, "01990aa6-9d7f-7f38-b6d8-c1e48fd7b9cc", e.TaskExternalID)
				require.Equal(t, int64(3), e.NodeID)
				require.Equal(t, int64(1), e.BranchID)
				require.Equal(t, "WAIT_FOR", e.Kind)
				require.NotNil(t, e.RegisteredAt)
				require.False(t, e.IsSatisfied)
				require.Nil(t, e.SatisfiedAt)
				require.Len(t, e.WaitData, 2)

				require.NotNil(t, e.WaitData[0].Kind)
				require.Equal(t, "SLEEP", *e.WaitData[0].Kind)
				require.NotNil(t, e.WaitData[0].SleepDurationMs)
				require.Equal(t, int64(60000), *e.WaitData[0].SleepDurationMs)

				require.Len(t, e.WaitData[1].Or, 2)
				require.Equal(t, "USER_EVENT", e.WaitData[1].Or[1].Kind)
				require.NotNil(t, e.WaitData[1].Or[1].EventKey)
				require.Equal(t, "k:1", *e.WaitData[1].Or[1].EventKey)
			},
		},
		{
			name: "empty array",
			body: `[]`,
			// 空日志是合法响应：任务刚创建、还没有任何事件日志条目。
			wantCount: 0,
		},
		{
			name: "satisfied entry carries satisfiedAt",
			body: `[
				{
					"taskExternalId": "01990aa6-9d7f-7f38-b6d8-c1e48fd7b9cc",
					"nodeId": 1,
					"branchId": 1,
					"kind": "WAIT_FOR",
					"insertedAt": "2026-12-10T08:00:00Z",
					"registeredAt": "2026-12-10T08:00:01Z",
					"isSatisfied": true,
					"satisfiedAt": "2026-12-10T08:00:05Z",
					"waitData": [{"kind": "USER_EVENT", "eventKey": "k:1"}]
				}
			]`,
			wantCount: 1,
			check: func(t *testing.T, entries []durableEventLogEntry) {
				require.True(t, entries[0].IsSatisfied)
				require.NotNil(t, entries[0].SatisfiedAt)
			},
		},
		{
			// 契约防线：接口返回的是 JSON 数组。如果将来改成对象包装
			// （如 {"rows": [...]}），这里必须炸出来提醒，而不是悄悄解出空切片。
			name:      "object wrapper is an error not an empty list",
			body:      `{"rows": []}`,
			wantErr:   true,
			wantCount: 0,
		},
		{
			name:      "garbage body is an error",
			body:      `not-json`,
			wantErr:   true,
			wantCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entries, err := decodeDurableEventLog([]byte(tt.body))

			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Len(t, entries, tt.wantCount)
			if tt.check != nil {
				tt.check(t, entries)
			}
		})
	}
}

// TestIsRegisteredWaitTable 用表驱动钉住「等待已登记、可以接收事件」的判定，四个条件
// 缺一不可：条目是 WAIT_FOR、挂着该 key 的 USER_EVENT 条件、registeredAt 非空、尚未满足。
func TestIsRegisteredWaitTable(t *testing.T) {
	userKind := "USER_EVENT"
	sleepKind := "SLEEP"
	registeredAt := time.Date(2026, 12, 10, 8, 0, 1, 0, time.UTC)

	tests := []struct {
		name     string
		entry    durableEventLogEntry
		eventKey string
		want     bool
	}{
		{
			name: "registered unsatisfied wait is ready",
			entry: durableEventLogEntry{
				Kind:         "WAIT_FOR",
				RegisteredAt: &registeredAt,
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     true,
		},
		{
			// registeredAt 为空说明 match 注册还没提交，这时发的事件接不住，不算已登记。
			name: "empty registeredAt is not registered",
			entry: durableEventLogEntry{
				Kind: "WAIT_FOR",
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			name: "satisfied wait is not ready",
			entry: durableEventLogEntry{
				Kind:         "WAIT_FOR",
				RegisteredAt: &registeredAt,
				IsSatisfied:  true,
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
		{
			name: "different key is not ready",
			entry: durableEventLogEntry{
				Kind:         "WAIT_FOR",
				RegisteredAt: &registeredAt,
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:other",
			want:     false,
		},
		{
			name: "key inside or group is ready",
			entry: durableEventLogEntry{
				Kind:         "WAIT_FOR",
				RegisteredAt: &registeredAt,
				WaitData: []durableWaitItem{{
					Or: []durableCondition{
						{Kind: sleepKind},
						{Kind: userKind, EventKey: strPtr("k:1")},
					},
				}},
			},
			eventKey: "k:1",
			want:     true,
		},
		{
			// 条目不是 WAIT_FOR（比如 RUN 日志）时，key 相同也不算等待登记。
			name: "non wait for entry is not ready",
			entry: durableEventLogEntry{
				Kind:         "RUN",
				RegisteredAt: &registeredAt,
				WaitData: []durableWaitItem{{
					Kind:     &userKind,
					EventKey: strPtr("k:1"),
				}},
			},
			eventKey: "k:1",
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, isRegisteredWait(tt.entry, tt.eventKey))
		})
	}
}

// TestClassifyWaitRegistrationTable 钉住 classifyWaitRegistration 的分支规则。真实引擎里
// 触发「同一 key 出现在两个分支」需要任务超时/取消后分支重放，e2e 无法廉价构造，这里用
// 表驱动把每条规则钉死：只有当前分支（挂 key 条目里 branchId 最大的分支）的条目参与
// ready/satisfied 判断，旧分支的条目一条都不算数。
func TestClassifyWaitRegistrationTable(t *testing.T) {
	userKind := "USER_EVENT"
	registeredAt := time.Date(2026, 12, 10, 8, 0, 1, 0, time.UTC)

	// waitEntry 造一条挂指定 key 的 WAIT_FOR 条目，三态由参数决定。
	waitEntry := func(branchID, nodeID int64, registered bool, satisfied bool) durableEventLogEntry {
		entry := durableEventLogEntry{
			Kind:     "WAIT_FOR",
			NodeID:   nodeID,
			BranchID: branchID,
			WaitData: []durableWaitItem{{
				Kind:     &userKind,
				EventKey: strPtr("k:1"),
			}},
		}
		if registered {
			entry.RegisteredAt = &registeredAt
		}
		entry.IsSatisfied = satisfied
		return entry
	}

	tests := []struct {
		name          string
		entries       []durableEventLogEntry
		eventKey      string
		wantReady     bool
		wantReadyNode int64
		wantSatisfied bool
	}{
		{
			name:      "single branch registered unsatisfied wait is ready",
			entries:   []durableEventLogEntry{waitEntry(1, 3, true, false)},
			eventKey:  "k:1",
			wantReady: true, wantReadyNode: 3,
		},
		{
			name:          "single branch satisfied wait refuses",
			entries:       []durableEventLogEntry{waitEntry(1, 3, true, true)},
			eventKey:      "k:1",
			wantSatisfied: true,
		},
		{
			name:     "single branch unregistered wait keeps polling",
			entries:  []durableEventLogEntry{waitEntry(1, 3, false, false)},
			eventKey: "k:1",
		},
		{
			// 分支重放后：旧分支的已满足条目属于放弃的执行路径，新分支（branchId 更大）
			// 已登记未满足的等待才是「现在」——同一个 key 要再发一次。
			name: "old branch satisfied plus new branch registered is ready",
			entries: []durableEventLogEntry{
				waitEntry(1, 5, true, true),
				waitEntry(2, 1, true, false),
			},
			eventKey: "k:1", wantReady: true, wantReadyNode: 1,
		},
		{
			// 旧分支的已登记未满足条目不能当 ready（发了 K 只会命中旧 match，唤不醒
			// 新分支的等待），新分支还没登记——继续轮询。
			name: "old branch registered plus new branch unregistered keeps polling",
			entries: []durableEventLogEntry{
				waitEntry(1, 5, true, false),
				waitEntry(2, 1, false, false),
			},
			eventKey: "k:1",
		},
		{
			// 当前分支已满足时拒绝再发：旧分支那条已登记未满足的条目也不参与。
			name: "current branch satisfied plus old branch registered refuses",
			entries: []durableEventLogEntry{
				waitEntry(1, 5, true, false),
				waitEntry(2, 1, true, true),
			},
			eventKey: "k:1", wantSatisfied: true,
		},
		{
			// 同一分支上多步等待各登记一次：ready 取 NodeID 最大的那个（最新的等待）。
			name: "same branch multiple registered waits picks largest node",
			entries: []durableEventLogEntry{
				waitEntry(1, 2, true, false),
				waitEntry(1, 7, true, false),
			},
			eventKey: "k:1", wantReady: true, wantReadyNode: 7,
		},
		{
			// 不挂该 key 的条目（别的 key、别的 kind）完全不参与分类。
			name: "entries for other keys and kinds are ignored",
			entries: []durableEventLogEntry{
				{
					Kind: "WAIT_FOR", NodeID: 3, BranchID: 1, RegisteredAt: &registeredAt,
					WaitData: []durableWaitItem{{Kind: &userKind, EventKey: strPtr("k:other")}},
				},
				{Kind: "RUN", NodeID: 3, BranchID: 1, RegisteredAt: &registeredAt},
			},
			eventKey: "k:1",
		},
		{
			name:     "empty log keeps polling",
			entries:  nil,
			eventKey: "k:1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scan := classifyWaitRegistration(tt.entries, tt.eventKey)

			if !tt.wantReady {
				require.Nil(t, scan.ready, "ready must stay nil")
			} else {
				require.NotNil(t, scan.ready, "ready must be set")
				require.Equal(t, tt.wantReadyNode, scan.ready.NodeID, "ready must pick the expected entry")
			}

			if !tt.wantSatisfied {
				require.Nil(t, scan.satisfied, "satisfied must stay nil")
			} else {
				require.NotNil(t, scan.satisfied, "satisfied must be set")
			}
		})
	}
}

func int64Ptr(n int64) *int64 {
	return &n
}

// ---------------------------------------------------------------------------
// 类型与 helper 实现
// ---------------------------------------------------------------------------

// durableEventLogEntry 对齐 OpenAPI 生成类型 gen.V1DurableEventLogEntry 的 JSON 标签
// （响应是 JSON 数组，条目字段名与生成契约一致）。测试 helper 用本地轻量结构解码，
// 不直接依赖生成类型，保证测试只盯 JSON 契约本身。
type durableEventLogEntry struct {
	TaskExternalID string            `json:"taskExternalId"`
	NodeID         int64             `json:"nodeId"`
	BranchID       int64             `json:"branchId"`
	Kind           string            `json:"kind"`
	InsertedAt     time.Time         `json:"insertedAt"`
	RegisteredAt   *time.Time        `json:"registeredAt"`
	IsSatisfied    bool              `json:"isSatisfied"`
	SatisfiedAt    *time.Time        `json:"satisfiedAt"`
	WaitData       []durableWaitItem `json:"waitData"`
}

// durableWaitItem 对齐 gen.V1WaitItem。顶层条件 kind/eventKey 可空；
// Or 组在 API 序列化里是顶层数组的一个成员，组内条件见 durableCondition。
type durableWaitItem struct {
	Kind            *string            `json:"kind"`
	EventKey        *string            `json:"eventKey"`
	SleepDurationMs *int64             `json:"sleepDurationMs"`
	WorkflowName    *string            `json:"workflowName"`
	Or              []durableCondition `json:"or"`
}

// durableCondition 对齐 gen.V1DurableWaitCondition（Or 组内的单个条件）。
type durableCondition struct {
	Kind            string  `json:"kind"`
	EventKey        *string `json:"eventKey"`
	SleepDurationMs *int64  `json:"sleepDurationMs"`
	WorkflowName    *string `json:"workflowName"`
}

// durableEventLogPageSize 单页条数。事件日志接口支持 limit/offset 分页，
// 100 条一页足够 fixtures 的日志量；超过一页时循环翻页读全量。
const durableEventLogPageSize = 100

// decodeDurableEventLog 解析 GET durable-tasks/{task} 的响应体。
// 契约：响应是 JSON 数组（gen.V1DurableEventLogList = []gen.V1DurableEventLogEntry），
// 不是对象包装——将来若契约漂移成对象包装，这里必须报错，
// 不能悄悄解出空列表让调用方误以为「没有日志」。
func decodeDurableEventLog(body []byte) ([]durableEventLogEntry, error) {
	var entries []durableEventLogEntry

	if err := json.Unmarshal(body, &entries); err != nil {
		return nil, fmt.Errorf("decoding durable event log: %w", err)
	}

	return entries, nil
}

// hasUserEvent 判断一条事件日志是否为「挂在 eventKey 上的 USER_EVENT 等待条件」：
// 只有 kind=WAIT_FOR 的条目才参与匹配（枚举的 JSON 值是带下划线的 WAIT_FOR，
// 不是 Go 常量名 WAITFOR）；条件可能在 waitData 顶层，也可能在 Or 组内。
func hasUserEvent(entry durableEventLogEntry, eventKey string) bool {
	if entry.Kind != "WAIT_FOR" {
		return false
	}

	for _, item := range entry.WaitData {
		if item.Kind != nil && *item.Kind == "USER_EVENT" && item.EventKey != nil && *item.EventKey == eventKey {
			return true
		}
		for _, condition := range item.Or {
			if condition.Kind == "USER_EVENT" && condition.EventKey != nil && *condition.EventKey == eventKey {
				return true
			}
		}
	}

	return false
}

// isRegisteredWait 判断一条事件日志条目是不是「已经登记、可以接收事件」的等待，四个条件
// 缺一不可：条目是 WAIT_FOR、挂着 eventKey 的 USER_EVENT 条件（见 hasUserEvent）、
// registeredAt 非空、尚未满足。
//
// registeredAt 的值是登记事务的开始时刻（PostgreSQL NOW()）；条目带着它可见，就说明
// 那个事务已经提交。它为空说明登记事务还没提交，这时发出去的事件接不住，所以不能算
// 已登记。
func isRegisteredWait(entry durableEventLogEntry, eventKey string) bool {
	return hasUserEvent(entry, eventKey) && entry.RegisteredAt != nil && !entry.IsSatisfied
}

// waitForRegistration 轮询 durable task 的事件日志，直到 eventKey 对应的等待条件
// 「登记完成」并返回那个条目。没等到就绪（ctx 到期，或该 key 已被消费）时直接让用例失败。
//
// 行为细节见 waitForRegistrationErr。调用方 ctx 必须带 deadline：如果登记永不出现
// （引擎缺陷或 fixture 配错 key），轮询靠这个 deadline 在用例内超时报错，否则只能靠
// 包级 go test -timeout 兜底，失败现场会丢在整体超时里、指不清是哪个用例等不到登记。
//
// 查询固定走默认租户（fixtures 都在种子租户里跑；跨租户拒绝矩阵测试直接用 apiGet 打）。
func waitForRegistration(t *testing.T, ctx context.Context, taskID string, token string, eventKey string) durableEventLogEntry {
	t.Helper()

	entry, err := waitForRegistrationErr(t, ctx, taskID, token, eventKey)
	if err != nil {
		t.Fatalf("waiting for registration of key %q on task %s: %v", eventKey, taskID, err)
	}

	return entry
}

// waitForRegistrationErr 轮询 durable task 的事件日志，直到 eventKey 对应的等待条件
// 「登记完成」（见 isRegisteredWait），返回那个条目。两种结局：
//   - 就绪：返回 (条目, nil)；
//   - 该 key 已被消费（事件日志里有它的已满足条目）：立即返回 (零值, 错误)，不再等。
//
// 已被消费的 K 不能再等：再发一次会被旧登记吞掉或丢失，所以直接拒绝，错误里说明是该
// key 已满足；即便同时存在新的未满足登记也不放行（宁可误报不可双发）。
//
// 其它行为约定：
//   - 每一轮轮询都从 offset=0 重新分页读全量日志（条目可能在两次轮询之间新增）；
//   - 404 / 200-未就绪：继续轮询（404 表示 task 行还没对外可见）；
//   - 403 / 500：永久性错误，立即失败不重试——重试只会掩盖鉴权/服务端问题；
//   - ctx 到期仍没就绪：由 pollUntil 直接让用例失败（所以调用方 ctx 必须带 deadline）。
//
// 查询固定走默认租户（fixtures 都在种子租户里跑）。
func waitForRegistrationErr(t *testing.T, ctx context.Context, taskID string, token string, eventKey string) (durableEventLogEntry, error) {
	t.Helper()

	var matched durableEventLogEntry
	var refused error

	pollUntil(t, ctx, func() (bool, error) {
		scan := scanRegistration(t, ctx, taskID, token, eventKey)

		if scan.satisfied != nil {
			refused = fmt.Errorf("event key %q on task %s was already satisfied at %s (node %d); refusing to wait for it again",
				eventKey, taskID, scan.satisfied.SatisfiedAt, scan.satisfied.NodeID)
			return true, nil
		}

		if scan.ready != nil {
			matched = *scan.ready
			return true, nil
		}

		return false, fmt.Errorf("no registered wait for key %q on task %s yet", eventKey, taskID)
	})

	if refused != nil {
		return durableEventLogEntry{}, refused
	}

	return matched, nil
}

// registrationScan 是对「eventKey 的等待登记」一次全量扫描的分类结果：
// ready 是已登记（registeredAt 非空）且尚未满足的最新条目，satisfied 是该 key 的
// 已满足条目——两者都为空说明登记还没出现。
type registrationScan struct {
	ready     *durableEventLogEntry
	satisfied *durableEventLogEntry
}

// scanRegistration 从头分页读全量事件日志，把 eventKey 的等待条目按
// classifyWaitRegistration 的规则分类。403/500 与解码失败直接 fatal（重试只会掩盖
// 鉴权/服务端问题），404 返回空扫描（task 行还没对外可见，由调用方决定继续轮询）。
// waitForRegistration 和「已满足 K 不再发第二次」用例共用这个扫描，不各自复制分页逻辑。
func scanRegistration(t *testing.T, ctx context.Context, taskID string, token string, eventKey string) registrationScan {
	t.Helper()

	tenantID := defaultTenantID(t).String()
	pathPrefix := fmt.Sprintf("/api/v1/stable/tenants/%s/durable-tasks/%s", tenantID, taskID)

	var allEntries []durableEventLogEntry

	// 从头分页读全量；某页少于 pageSize 说明读到末尾。
	for offset := 0; ; offset += durableEventLogPageSize {
		status, body := apiGet(t, ctx, fmt.Sprintf(
			"%s?limit=%d&offset=%d", pathPrefix, durableEventLogPageSize, offset,
		), token)

		switch status {
		case http.StatusOK, http.StatusNotFound:
			// 404：task 还没可见，200：正常读页——都是「继续等」的合法状态。
		case http.StatusForbidden, http.StatusInternalServerError:
			t.Fatalf("permanent error %d polling durable event log (task %s, key %s): %s",
				status, taskID, eventKey, body)
		default:
			t.Fatalf("unexpected status %d polling durable event log (task %s, key %s): %s",
				status, taskID, eventKey, body)
		}

		if status == http.StatusNotFound {
			return registrationScan{}
		}

		entries, err := decodeDurableEventLog(body)
		if err != nil {
			t.Fatalf("decode durable event log (task %s, key %s): %v", taskID, eventKey, err)
		}

		allEntries = append(allEntries, entries...)

		if len(entries) < durableEventLogPageSize {
			break
		}
	}

	return classifyWaitRegistration(allEntries, eventKey)
}

// classifyWaitRegistration 把全量事件日志条目里挂着 eventKey 的等待条目分类成
// 「当前分支的已登记未满足条目」（ready）与「当前分支的已满足条目」（satisfied），
// 两者都为空说明登记还没出现。当前分支 = 挂该 key 的条目里 branchId 最大的分支：
// 分支重放（引擎 handleBranch）只新建分支号更大的分支、把 node 归零，不删旧分支的
// 条目也不动旧分支的 match——旧分支的条目属于已经放弃的执行路径，一条都不能算数。
// 只看 NodeID 不看分支时，旧分支上未满足的已登记条目会被当成「可以发 K」，K 命中
// 旧 match、唤不醒新分支刚追加还没登记的等待；反过来旧分支的已满足条目也不算数，
// 重放后新分支对同一个 key 要再发一次。真实的分支重放要等任务超时/取消后再重跑，
// e2e 里无法廉价触发，这套分支规则由 TestClassifyWaitRegistrationTable 钉住。
func classifyWaitRegistration(entries []durableEventLogEntry, eventKey string) registrationScan {
	var scan registrationScan

	currentBranch := int64(-1)

	for i := range entries {
		if hasUserEvent(entries[i], eventKey) && entries[i].BranchID > currentBranch {
			currentBranch = entries[i].BranchID
		}
	}

	for i := range entries {
		entry := entries[i]

		if !hasUserEvent(entry, eventKey) || entry.BranchID != currentBranch {
			continue
		}

		if entry.IsSatisfied {
			scan.satisfied = &entries[i]
			continue
		}

		if isRegisteredWait(entry, eventKey) && (scan.ready == nil || entry.NodeID > scan.ready.NodeID) {
			scan.ready = &entries[i]
		}
	}

	return scan
}
