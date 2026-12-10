package harness

import (
	"testing"
	"time"
)

// TestTestingAPIPort 只验证门控纯函数读取环境变量的行为，用例自身不依赖引擎：生产键
// SERVER_PORT 无论是什么值都不能触发测试 API；只有测试专用键 TESTING_API_PORT
// 是 1-65535 内的合法整数时才返回 enabled=true。本包的 TestMain 是 RunTestWithEngine，
// 任何用例开跑前它都会先起 postgres 容器和引擎，这个用例跑的时候引擎是在的，只是不被用到。
func TestTestingAPIPort(t *testing.T) {
	t.Run("production SERVER_PORT alone does not enable the testing API", func(t *testing.T) {
		t.Setenv("SERVER_PORT", "8080")
		t.Setenv("TESTING_API_PORT", "")

		port, enabled, err := testingAPIPort()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if enabled {
			t.Fatalf("expected enabled=false when only SERVER_PORT is set, got enabled=true")
		}
		if port != 0 {
			t.Fatalf("expected port=0 when disabled, got %d", port)
		}
	})

	t.Run("valid TESTING_API_PORT enables the testing API", func(t *testing.T) {
		t.Setenv("SERVER_PORT", "8080")
		t.Setenv("TESTING_API_PORT", "7321")

		port, enabled, err := testingAPIPort()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !enabled {
			t.Fatalf("expected enabled=true for TESTING_API_PORT=7321, got enabled=false")
		}
		if port != 7321 {
			t.Fatalf("expected port=7321, got %d", port)
		}
	})

	t.Run("non-numeric TESTING_API_PORT is rejected", func(t *testing.T) {
		t.Setenv("TESTING_API_PORT", "not-a-port")

		port, enabled, err := testingAPIPort()
		if err == nil {
			t.Fatalf("expected an error for %q, got nil", "not-a-port")
		}
		if enabled {
			t.Fatalf("expected enabled=false on error, got enabled=true")
		}
		if port != 0 {
			t.Fatalf("expected port=0 on error, got %d", port)
		}
	})

	t.Run("zero port is rejected", func(t *testing.T) {
		t.Setenv("TESTING_API_PORT", "0")

		_, enabled, err := testingAPIPort()
		if err == nil {
			t.Fatalf("expected an error for port 0, got nil")
		}
		if enabled {
			t.Fatalf("expected enabled=false on error, got enabled=true")
		}
	})

	t.Run("port above 65535 is rejected", func(t *testing.T) {
		t.Setenv("TESTING_API_PORT", "65536")

		_, enabled, err := testingAPIPort()
		if err == nil {
			t.Fatalf("expected an error for port 65536, got nil")
		}
		if enabled {
			t.Fatalf("expected enabled=false on error, got enabled=true")
		}
	})
}

func TestMain(m *testing.M) {
	RunTestWithEngine(m)
}

// Tests that the engine starts up and shuts down correctly without leaking
// goroutines.
func TestStartupShutdown(t *testing.T) {
	if err := WaitEngineReady(t.Context(), 120*time.Second); err != nil {
		t.Errorf("failed to bring up engine in time: %s", err)
	}
}
