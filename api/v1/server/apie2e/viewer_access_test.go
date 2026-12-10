//go:build e2e

package apie2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/hatchet/pkg/repository"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

// TestViewerCookieEventLogAccess 走完整的 cookie VIEWER 访问流程：
// 真实创建用户与 VIEWER member（CanViewPayloads=false），用服务端 SessionStore 铸造
// 真实 session cookie，请求不带任何 Authorization 头打真实接口：
//
//	① VIEWER cookie 读本租户 durable event log → 200，看到 WAIT_FOR 与 registeredAt；
//	② 对含 output 的 FINISHED 记录，CanViewPayloads=false 必须隐藏 output
//	  （对照：同一条 FINISHED 行对 Bearer owner 可见 output）——payload 隐藏只可能
//	  来自 validateUserTenantPermissions 装入的 tenant-member（authz 的 cookie 分支），
//	  这就是 cookie 登录流程走通的表现：bearer 桩身份没有
//	  tenant-member 限制（authz/payloads.go 的 CanViewPayloads 对无 member 恒真）；
//	③ 非成员 cookie（他租户 member 的 cookie）→ 401，不泄露等待数据；
//	④ cookie 打本租户不存在的 durable task（带租户段路由）→ 404；
//	⑤ cookie 打不存在的 run（无租户段路由）→ 404，响应体含 not found。
//
// ④⑤ 是同一个拒绝点：populator 中间件排在 authn 之前，它按 URL 里的 id 查资源，
// 查不到就直接返回 404，这时请求带的是 cookie 还是 Bearer 都一样。
func TestViewerCookieEventLogAccess(t *testing.T) {
	ctx := waitFixtureContext(t)
	tenantA := defaultTenantID(t)
	tokenA := tenantToken(t, tenantA)

	fixture := startWaitFixture(t, ctx, waitFixtureOptions{})

	// 就绪前提：等待登记可见（同时是 ① 断言的数据源）。
	waitForRegistration(t, ctx, fixture.TaskID, tokenA, fixture.EventKey)

	// 真实创建 VIEWER 用户与 member（CanViewPayloads=false）。
	viewerUser := createCookieUser(t, ctx)
	viewerMember := addTenantMember(t, ctx, tenantA, viewerUser.ID, false)
	require.False(t, viewerMember.CanViewPayloads,
		"fixture must create the viewer with CanViewPayloads=false")
	require.Equal(t, sqlcv1.TenantMemberRoleVIEWER, viewerMember.Role,
		"fixture member must carry the VIEWER role for validateUserTenantPermissions")

	// 对照身份：Bearer owner（租户 A 的租户级 JWT，无 tenant-member 限制）。
	// 非成员身份：真实用户 + 只属于他租户（租户 B）的 cookie。
	tenantB := createTenant(t)
	outsiderUser := createCookieUser(t, ctx)
	addTenantMember(t, ctx, tenantB.ID, outsiderUser.ID, false)

	viewerCookie := sessionCookieForUser(t, viewerUser.ID)
	outsiderCookie := sessionCookieForUser(t, outsiderUser.ID)

	eventLogPath := fmt.Sprintf("/api/v1/stable/tenants/%s/durable-tasks/%s", tenantA, fixture.TaskID)
	taskEventsPath := fmt.Sprintf("/api/v1/stable/workflow-runs/%s/task-events", fixture.RunID)

	// ① VIEWER cookie 读本租户事件日志：200 + WAIT_FOR + registeredAt。
	status, body := apiGetWithCookie(t, ctx, eventLogPath, viewerCookie)
	require.Equal(t, http.StatusOK, status,
		"cookie VIEWER must read its own tenant's event log, body: %s", body)

	entries, err := decodeDurableEventLog(body)
	require.NoError(t, err)

	matched := false
	for _, candidate := range entries {
		if hasUserEvent(candidate, fixture.EventKey) {
			matched = true
			require.NotNil(t, candidate.RegisteredAt,
				"the registered wait entry must expose registeredAt to the cookie VIEWER")
			require.False(t, candidate.IsSatisfied)
		}
	}
	require.True(t, matched,
		"cookie VIEWER must see the WAIT_FOR entry for %q, body: %s", fixture.EventKey, body)

	// ② payload 断言：run 完成（FINISHED 行必然带 output）后，
	//   - Bearer owner 对照：FINISHED 行 output 可见；
	//   - cookie VIEWER（CanViewPayloads=false）：所有行不得带 output。
	require.NoError(t, sdkClient(t).Events().Push(ctx, fixture.EventKey, map[string]any{"approved": true}))
	assertRunOutput(t, ctx, fixture.Ref, "or_wait_step", fixture.EventKey)

	// OLAP 行异步落库：先以 owner 身份轮询到 FINISHED+output 出现，作为对照锚点。
	var ownerRows []taskEventRow
	pollUntil(t, ctx, func() (bool, error) {
		_, list, body := fetchTaskEvents(t, ctx, fixture.RunID, tokenA, "")
		for _, row := range list.Rows {
			if row.EventType == "FINISHED" && row.Output != nil {
				ownerRows = list.Rows
				return true, nil
			}
		}
		return false, fmt.Errorf("no FINISHED row with output yet (owner view), body: %s", body)
	})

	finishedOutput := ""
	for _, row := range ownerRows {
		if row.EventType == "FINISHED" && row.Output != nil {
			finishedOutput = *row.Output
		}
	}
	require.Contains(t, finishedOutput, fixture.EventKey,
		"owner 对照必须看到真实 step 输出，证明 output 在此 run 上确实存在")

	// 同一条路由、同一个 run，换成 cookie VIEWER：output 必须全部隐藏。
	status, body = apiGetWithCookie(t, ctx, taskEventsPath, viewerCookie)
	require.Equal(t, http.StatusOK, status,
		"cookie VIEWER must still read the task events list, body: %s", body)

	viewerList, err := decodeTaskEventList(body)
	require.NoError(t, err)

	require.NotEmpty(t, viewerList.Rows,
		"viewer must still see the event rows themselves (payload-scoped restriction only)")

	finishedVisible := false
	for _, row := range viewerList.Rows {
		require.Nil(t, row.Output,
			"CanViewPayloads=false viewer must not receive any output (row %s)", row.EventType)
		if row.EventType == "FINISHED" {
			finishedVisible = true
		}
	}
	require.True(t, finishedVisible,
		"the FINISHED row itself must stay visible with only its output hidden, body: %s", body)

	// ③ 非成员 cookie（他租户 member）：读租户 A 的事件日志 → 401，不泄露数据。
	// 实测（本批 overlay 探针）：authz 的 cookie 分支对「session 用户不是本租户
	// member」回 401，文案固定为 Not authorized to view this resource。
	status, body = apiGetWithCookie(t, ctx, eventLogPath, outsiderCookie)
	require.Equal(t, http.StatusUnauthorized, status,
		"non-member cookie must be rejected with 401, body: %s", body)
	require.Contains(t, string(body), "Not authorized to view this resource",
		"the 401 must carry the authz message, body: %s", body)
	require.NotContains(t, string(body), fixture.EventKey,
		"rejected response must not leak the wait event key")
	require.NotContains(t, string(body), "WAIT_FOR",
		"rejected response must not leak wait-for entries")

	// 非成员 cookie 打无租户段路由同理拒绝（run 归租户 A），同样 401 带同一文案。
	status, body = apiGetWithCookie(t, ctx, taskEventsPath, outsiderCookie)
	require.Equal(t, http.StatusUnauthorized, status,
		"non-member cookie must be rejected with 401 on the task-events route, body: %s", body)
	require.Contains(t, string(body), "Not authorized to view this resource",
		"the 401 must carry the authz message, body: %s", body)
	require.NotContains(t, string(body), fixture.EventKey,
		"rejected response must not leak the run's data")

	// ④ cookie + 本租户不存在的 durable task（带租户段路由）：populator 按 task id
	//   查不到资源，返回 404。
	missingTaskPath := fmt.Sprintf("/api/v1/stable/tenants/%s/durable-tasks/%s",
		tenantA, uuid.NewString())
	status, body = apiGetWithCookie(t, ctx, missingTaskPath, viewerCookie)
	require.Equal(t, http.StatusNotFound, status,
		"cookie VIEWER probing a missing task in its own tenant must get 404, body: %s", body)

	// ⑤ cookie + 不存在的 run（无租户段路由）：与 ④ 同一个拒绝点，populator 按 run id
	//   查不到资源，返回 404，响应体是 populator 的 not found 消息。
	missingRunPath := fmt.Sprintf("/api/v1/stable/workflow-runs/%s/task-events", uuid.NewString())
	status, body = apiGetWithCookie(t, ctx, missingRunPath, viewerCookie)
	require.Equal(t, http.StatusNotFound, status,
		"cookie probing a missing run must get 404, body: %s", body)
	require.Contains(t, string(body), populatorNotFoundPhrase,
		"the 404 for a missing run must carry the populator's not found message, body: %s", body)
}

// createCookieUser 经真实 repository 接口创建已验证邮箱 + 密码的测试用户
// （cookie 登录流程要求的完整用户态）。
func createCookieUser(t *testing.T, ctx context.Context) *sqlcv1.User {
	t.Helper()

	verified := true
	password := "viewer-cookie-password"

	user, err := serverConfig(t).V1.User().CreateUser(ctx, &repository.CreateUserOpts{
		Email:         fmt.Sprintf("viewer-%s@example.invalid", uuid.NewString()),
		EmailVerified: &verified,
		Name:          strPtr("viewer-cookie"),
		Password:      &password,
	})
	require.NoError(t, err)

	return user
}

// addTenantMember 经真实 repository 接口把用户加进租户，角色固定 VIEWER，
// CanViewPayloads 由调用方指定（与 validateUserTenantPermissions 消费的行一致）。
func addTenantMember(t *testing.T, ctx context.Context, tenantID uuid.UUID, userID uuid.UUID, canViewPayloads bool) *sqlcv1.PopulateTenantMembersRow {
	t.Helper()

	member, err := serverConfig(t).V1.Tenant().CreateTenantMember(ctx, tenantID, &repository.CreateTenantMemberOpts{
		UserId:          userID,
		Role:            string(sqlcv1.TenantMemberRoleVIEWER),
		CanViewPayloads: &canViewPayloads,
	})
	require.NoError(t, err)

	return member
}

// sessionCookieForUser 用服务端 SessionStore 铸造真实 session cookie：写
// authenticated/user_id 两个值（与登录流程相同）、Save 落库并取回 Set-Cookie，
// 返回可直接放进 Cookie 头的 name=value 对。请求不携带任何 Authorization 头，
// 服务端 auth_strategy 必为 cookie。
func sessionCookieForUser(t *testing.T, userID uuid.UUID) string {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, apiBase(), nil)
	recorder := httptest.NewRecorder()

	session, err := serverConfig(t).SessionStore.New(req, serverConfig(t).SessionStore.GetName())
	require.NoError(t, err)

	session.Values["authenticated"] = true
	session.Values["user_id"] = userID.String()

	require.NoError(t, serverConfig(t).SessionStore.Save(req, recorder, session))

	cookieHeader := recorder.Header().Get("Set-Cookie")
	require.NotEmpty(t, cookieHeader, "session save must set the session cookie")

	// Set-Cookie 形如 "hatchet=<encoded>; Path=/; ..."，Cookie 头只要第一对。
	pair := strings.Split(cookieHeader, ";")[0]
	require.Contains(t, pair, "=",
		"session cookie header must contain a name=value pair, got: %s", cookieHeader)

	return pair
}

// apiGetWithCookie 发一个只带 Cookie 头、不带 Authorization 头的 GET，返回状态码
// 与响应体。Authorization 缺失在这里是结构保证（根本不设置该头），保证服务端
// 走 auth_strategy=cookie。
func apiGetWithCookie(t *testing.T, ctx context.Context, path string, cookie string) (int, []byte) {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiBase()+path, nil)
	require.NoError(t, err)

	req.Header.Set("Cookie", cookie)
	require.Empty(t, req.Header.Get("Authorization"),
		"cookie requests must never carry an Authorization header")

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, body
}
