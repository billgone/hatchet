//go:build e2e

// Package apie2e 在进程内引擎之上直接打 REST 接口，验证 API 层的鉴权与路由契约。
// 引擎由 testing/harness 拉起（postgres 容器 + 迁移 + 种子数据 + 引擎）；
// 当 TESTING_API_PORT 有值时 harness 还会在同进程里起一个 REST API server（见 harness/engine.go），
// 本包的 TestMain 负责把这个端口选好并写进环境变量。
package apie2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/hatchet/pkg/client"
	"github.com/hatchet-dev/hatchet/pkg/config/server"
	"github.com/hatchet-dev/hatchet/pkg/repository"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
	"github.com/hatchet-dev/hatchet/pkg/testing/harness"
	hatchet "github.com/hatchet-dev/hatchet/sdks/go"
)

func TestMain(m *testing.M) {
	// 先给 REST API 选一个空闲端口。harness 看到 TESTING_API_PORT 有值才会起 API server，
	// SDK client 也从 HATCHET_CLIENT_SERVER_URL 知道 REST 地址，两处用同一个端口。
	apiPort, err := freePort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to find a free port for the API server: %v\n", err)
		os.Exit(1)
	}

	os.Setenv("TESTING_API_PORT", strconv.Itoa(apiPort))
	os.Setenv("HATCHET_CLIENT_SERVER_URL", fmt.Sprintf("http://127.0.0.1:%d", apiPort))

	// DAG operator 用例要经 operatorclient 会话注册 workflow，需要引擎起 operator gRPC
	// 服务（与 pkg/client/operatore2e 同款开关）。DAG 编排器本身由引擎租约（claimer）
	// 进程内运行，不受这个开关影响。
	os.Setenv("SERVER_GRPC_OPERATORS_ENABLED", "true")

	harness.RunTestWithEngine(m)
}

func freePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:gosec
	if err != nil {
		return 0, err
	}

	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	return port, nil
}

// apiBase 返回进程内 REST API 的根地址（TestMain 里写入的环境变量）。
func apiBase() string {
	return os.Getenv("HATCHET_CLIENT_SERVER_URL")
}

// serverConfig 拿 harness 为 REST API server 建的那份 server 配置（JWT 铸造、repository
// 操作都直接复用它）。测试一律不自建 server 配置：harness 的 RunTestWithEngine 以
// os.Exit 收尾，自建的那份没人收尾，会泄漏后台 goroutine。
func serverConfig(t *testing.T) *server.ServerConfig {
	t.Helper()

	srv := harness.APIServerConfig()
	require.NotNil(t, srv, "harness must have started the API server (TESTING_API_PORT set)")

	return srv
}

// defaultTenantID 读取种子数据的默认租户 id（harness 在起引擎时解析好）。
func defaultTenantID(t *testing.T) uuid.UUID {
	t.Helper()

	tenantId := harness.DefaultTenantID()
	require.NotEqual(t, uuid.Nil, tenantId, "harness must have seeded the default tenant")

	return tenantId
}

// tenantToken 给任意租户铸一枚租户级 JWT（与 harness setAPIToken 同款铸造方式）。
func tenantToken(t *testing.T, tenantId uuid.UUID) string {
	t.Helper()

	expiresAt := time.Now().Add(24 * time.Hour)

	tok, err := serverConfig(t).Auth.JWTManager.GenerateTenantToken(
		context.Background(),
		tenantId,
		"apie2e",
		false,
		&expiresAt,
	)
	require.NoError(t, err)

	return tok.Token
}

// createTenant 直接经 repository 造一个新租户，用于跨租户拒绝的测试。
// 命名用结构化前缀（AGENTS.md：测试里不得出现客户/租户名）。
func createTenant(t *testing.T) *sqlcv1.Tenant {
	t.Helper()

	suffix := uuid.New().String()[:8]

	tenant, err := serverConfig(t).V1.Tenant().CreateTenant(context.Background(), &repository.CreateTenantOpts{
		Name: fmt.Sprintf("apie2e-secondary-%s", suffix),
		Slug: fmt.Sprintf("apie2e-secondary-%s", suffix),
	})
	require.NoError(t, err)

	return tenant
}

// apiGet 发一个 GET 并返回状态码与响应体。token 为空时不带 Authorization 头。
// 请求挂 ctx（调用方用 ctx 控制取消/超时）；client 另有 5 秒兜底超时，
// 防止服务端挂起时测试卡死在单次请求上。
func apiGet(t *testing.T, ctx context.Context, path string, token string) (int, []byte) {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiBase()+path, nil)
	require.NoError(t, err)

	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, body
}

// sdkClient 建一个读环境变量配置的 hatchet SDK client（token / TLS / 地址都由 harness 与 TestMain 写好）。
// client 登记在 t.Cleanup 里关闭：用例结束时用带超时的 context.Background() 调 Close
// （此时用例的 ctx 已经取消，不能用它），关闭出错用 t.Errorf 记录。
// 说明：SDK 的 Close（sdks/go/client.go）只在嵌入式模式做事（关进程内引擎），这里建
// 的 client 连的是远端 gRPC、非嵌入式，所以这次调用现在不会关掉它内部的 gRPC 连接，
// SDK 也没有公开单独关闭连接的途径；仍然登记它是为了用 SDK 的公开收尾接口，将来
// Close 补上连接清理时这里自动受益。
func sdkClient(t *testing.T) *hatchet.Client {
	t.Helper()

	cli, err := hatchet.NewClient()
	require.NoError(t, err)

	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := cli.Close(closeCtx); err != nil {
			t.Errorf("closing SDK client: %v", err)
		}
	})

	return cli
}

// closeOperatorClientOnCleanup 把 operator client（client.New 建的那个）登记到 t.Cleanup，
// 用例结束时关闭它的 gRPC 连接，关闭出错用 t.Errorf 记录。
//
// Cleanup 是后登记的先执行，而建在它上面的 operator session 要先关：所以调用方必须在
// 登记 session 的 Cleanup 之前调用它，client 才会在 session 之后关闭。
func closeOperatorClientOnCleanup(t *testing.T, cli client.Client) {
	t.Helper()

	t.Cleanup(func() {
		if err := cli.Close(); err != nil {
			t.Errorf("closing operator client: %v", err)
		}
	})
}

// pollUntil 每 200ms 轮询一次 fn，返回 true 即成功；ctx 超时则报错并打印最后一次的失败原因。
func pollUntil(t *testing.T, ctx context.Context, fn func() (bool, error)) {
	t.Helper()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error

	for {
		select {
		case <-ctx.Done():
			if lastErr != nil {
				t.Fatalf("timed out waiting for condition, last error: %v", lastErr)
			}
			t.Fatalf("timed out waiting for condition")
		case <-ticker.C:
			done, err := fn()
			if err == nil && done {
				return
			}
			lastErr = err
		}
	}
}

// ---------------------------------------------------------------------------
// run details / task output 共享 helper（fixtures 从这里取，不各自拼装）
// ---------------------------------------------------------------------------

// tryRunDetails 读 run 详情的非 fatal 版本：run 刚触发还没落库时 GetDetails 会报
// NotFound，轮询循环里用这个变体重试，不直接打断测试。
func tryRunDetails(ctx context.Context, cli *hatchet.Client, runID string) (*client.RunDetails, error) {
	return cli.Runs().GetDetails(ctx, uuid.MustParse(runID))
}

// runDetails 读 run 详情（SDK gRPC 端点）；读取失败直接 fatal——调用方确定 run
// 此时必然可见（例如 run 已完成后查 child 输出）时用这个。
func runDetails(t *testing.T, ctx context.Context, cli *hatchet.Client, runID string) *client.RunDetails {
	t.Helper()

	details, err := tryRunDetails(ctx, cli, runID)
	require.NoError(t, err)

	return details
}

// taskExternalIDForReadableId 轮询 run 详情，直到出现指定 readable id 的 task run，
// 返回其 external id。run 刚触发时 task 行可能还没对外可见，所以必须轮询；
// 按 readable id 选而不是取「第一条」，多 task 的 run（如 DAG）才不会拿错 child。
func taskExternalIDForReadableId(t *testing.T, ctx context.Context, cli *hatchet.Client, runID string, readableID string) string {
	t.Helper()

	var externalID string

	pollUntil(t, ctx, func() (bool, error) {
		details, err := tryRunDetails(ctx, cli, runID)
		if err != nil {
			return false, err
		}

		task, ok := details.TaskRuns[readableID]
		if !ok {
			ids := make([]string, 0, len(details.TaskRuns))
			for id := range details.TaskRuns {
				ids = append(ids, id)
			}
			return false, fmt.Errorf("run %s has no task with readable id %q (visible tasks: %v)", runID, readableID, ids)
		}

		externalID = task.ExternalId.String()

		return true, nil
	})

	return externalID
}

// assertRunOutput 等 run 完成，读取指定 step 的输出并断言 resumed_by 精确等于 eventKey。
// resumed_by 编码的是唤醒分支的命中条件的 key：K 命中时是事件 key 本身，sleep 分支
// 到期时是 "sleep:<duration>" 这类 key——所以「输出等于 K」证明 run 是被 K 唤醒的，
// 不是 sleep 到期后的假绿；只断言 COMPLETED 区分不了这两条分支。
//
// ref.Result() 自己没有超时，所以放到 goroutine 里跑，这里等 ctx：ctx 到期 run 还没
// 结束就让用例失败，并说明是哪个 run 没在期限内结束。
func assertRunOutput(t *testing.T, ctx context.Context, ref *hatchet.WorkflowRunRef, stepName string, eventKey string) {
	t.Helper()

	type runResult struct {
		result *hatchet.WorkflowResult
		err    error
	}

	// channel 带缓冲：ctx 先到期时 goroutine 仍然能把结果写进来然后退出，不会卡在发送上。
	resultCh := make(chan runResult, 1)

	go func() {
		result, err := ref.Result()
		resultCh <- runResult{result: result, err: err}
	}()

	var res runResult

	select {
	case res = <-resultCh:
	case <-ctx.Done():
		t.Fatalf("run %s did not finish before the context deadline (%v); expected step %q to be resumed by %q",
			ref.RunId, ctx.Err(), stepName, eventKey)
	}

	var output struct {
		ResumedBy string `json:"resumed_by"`
	}

	require.NoError(t, res.err)
	require.NoError(t, res.result.TaskOutput(stepName).Into(&output))
	require.Equal(t, eventKey, output.ResumedBy,
		"step %s must be resumed by the user event %q (a sleep-branch wake would carry the sleep key instead)", stepName, eventKey)
}
