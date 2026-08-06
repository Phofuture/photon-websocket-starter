package websocket

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	contribws "github.com/gofiber/contrib/websocket"
)

// stubEndpoint 是最小的 SocketEndpoint 實作，記錄各 hook 被呼叫的次數與參數。
type stubEndpoint struct {
	onCloseCount int32
	onCloseCode  int32
	onPingCount  int32
	onPongCount  int32

	mu           sync.Mutex
	closeMessage string
}

func (s *stubEndpoint) OnOpen(*WSConn) error { return nil }
func (s *stubEndpoint) OnClose(code int, message string) error {
	atomic.AddInt32(&s.onCloseCount, 1)
	atomic.StoreInt32(&s.onCloseCode, int32(code))
	s.mu.Lock()
	s.closeMessage = message
	s.mu.Unlock()
	return nil
}

// lastCloseMessage 回傳最後一次 OnClose 收到的 message（加鎖，供 -race 下讀取）。
func (s *stubEndpoint) lastCloseMessage() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeMessage
}
func (s *stubEndpoint) OnMessage(*WSConn, string) error { return nil }
func (s *stubEndpoint) OnError(*WSConn, error)          {}
func (s *stubEndpoint) OnPing(string) error             { atomic.AddInt32(&s.onPingCount, 1); return nil }
func (s *stubEndpoint) OnPong(string) error             { atomic.AddInt32(&s.onPongCount, 1); return nil }
func (s *stubEndpoint) GetEndpointPath() string         { return "/stub" }

// eventually 每 10ms 輪詢 cond，直到成立或逾時。
func eventually(t *testing.T, cond func() bool, timeout time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(msg)
}

// TestWSConn_OnCloseFiresExactlyOnce 驗證併發、重複呼叫 close() 時，
// OnClose 至多只觸發一次（Leak #1 的冪等保證）。
func TestWSConn_OnCloseFiresExactlyOnce(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()

	stub := &stubEndpoint{}
	w.instance = stub

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.close()
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt32(&stub.onCloseCount); got != 1 {
		t.Fatalf("OnClose 被呼叫 %d 次，預期 1 次", got)
	}
}

// TestWSConn_OnCloseFirstCallerWins 驗證多個觸發源（優雅 close frame 先、
// 之後 close() 的 fallback）時，第一個呼叫者的 close code 算數，且只觸發一次。
func TestWSConn_OnCloseFirstCallerWins(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()

	stub := &stubEndpoint{}
	w.instance = stub

	// 模擬優雅斷線：close frame 先透過 fireOnClose 觸發
	_ = w.fireOnClose(contribws.CloseNormalClosure, "bye")
	// 接著 startListen defer 的 close() 會再嘗試 fallback，應為 no-op
	w.close()

	if got := atomic.LoadInt32(&stub.onCloseCount); got != 1 {
		t.Fatalf("OnClose 被呼叫 %d 次，預期 1 次", got)
	}
	if got := atomic.LoadInt32(&stub.onCloseCode); got != int32(contribws.CloseNormalClosure) {
		t.Fatalf("OnClose code = %d，預期 %d（第一個呼叫者算數）", got, contribws.CloseNormalClosure)
	}
}

// TestPingPong_GoroutineExitsOnClose 驗證連線關閉後 ping goroutine 會退出，
// 不會永久 block 在 ticker.C 上（Leak #2）。
func TestPingPong_GoroutineExitsOnClose(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()
	w.instance = &stubEndpoint{}

	config.Websocket.PingIntervalSecond = 1
	defer func() { config.Websocket.PingIntervalSecond = 0 }()

	base := runtime.NumGoroutine()

	startPingPong(w)
	eventually(t, func() bool { return runtime.NumGoroutine() > base }, 2*time.Second,
		"ping goroutine 應該已啟動")

	w.close()
	eventually(t, func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second,
		"ping goroutine 在 close() 後未退出，疑似洩漏")
}
