package websocket

import (
	"sync/atomic"
	"testing"
	"time"

	fws "github.com/fasthttp/websocket"
)

// withPongTimeout 設定心跳相關的 config 並回傳還原函式。
//
// config 是 package-level 全域變數，這個 package 的測試因此不能 t.Parallel()。
func withPongTimeout(t *testing.T, pongTimeoutSecond, pingIntervalSecond int64) {
	t.Helper()
	config.Websocket.PongTimeoutSecond = pongTimeoutSecond
	config.Websocket.PingIntervalSecond = pingIntervalSecond
	t.Cleanup(func() {
		config.Websocket.PongTimeoutSecond = 0
		config.Websocket.PingIntervalSecond = 0
	})
}

// TestValidateHeartbeatConfig 驗證啟動時的設定檢查：pong 逾時門檻不大於 ping 間隔
// 是會砍掉所有健康連線的設定錯誤，必須在啟動時就 panic 攔下，不能帶病上線。
func TestValidateHeartbeatConfig(t *testing.T) {
	cases := []struct {
		name         string
		pongTimeout  int64
		pingInterval int64
		wantPanic    bool
	}{
		{"停用時不檢查，即使數值不合理", 0, 30, false},
		{"pong 門檻小於 ping 間隔", 10, 30, true},
		{"pong 門檻等於 ping 間隔", 30, 30, true},
		{"pong 門檻大於 ping 間隔", 75, 30, false},
		{"ping 未設定時以預設 30 比較——不合格", 20, 0, true},
		{"ping 未設定時以預設 30 比較——合格", 75, 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withPongTimeout(t, tc.pongTimeout, tc.pingInterval)

			defer func() {
				switch r := recover(); {
				case r == nil && tc.wantPanic:
					t.Fatal("預期 panic，實際正常返回")
				case r != nil && !tc.wantPanic:
					t.Fatalf("不該 panic，實際 panic: %v", r)
				}
			}()
			validateHeartbeatConfig()
		})
	}
}

// slowOpenEndpoint 的 OnOpen 會刻意耗時，模擬 DB 查詢或認證呼叫。
type slowOpenEndpoint struct {
	stubEndpoint
	openDelay time.Duration
}

func (s *slowOpenEndpoint) OnOpen(*WSConn) error {
	time.Sleep(s.openDelay)
	return nil
}

// TestPongTimeout_DeadlineStartsAfterOnOpen 驗證 read deadline 是在讀取迴圈開始時
// 才上膛，而不是連線建立當下。
//
// 安全邊際只有 pong-timeout-second 減 ping-interval-second（這裡是 1 秒）。
// 若 deadline 提早在 OnOpen 之前起算，OnOpen 的耗時就會把邊際吃光，第一個 ping
// 還沒送出 deadline 就到期，健康連線一踏進 ReadMessage 就被判定為 pong timeout。
func TestPongTimeout_DeadlineStartsAfterOnOpen(t *testing.T) {
	withPongTimeout(t, 2, 1) // 邊際 = 1 秒

	ep := &slowOpenEndpoint{openDelay: 1500 * time.Millisecond} // 大於邊際
	_, client, listenReturned, cleanup := newListeningTestConn(t, ep)
	defer cleanup()

	// client 持續讀取，底層才會自動回 pong。
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// deadline 若從連線建立起算，會在 2.0s 到期（第一個 ping 要到 2.5s 才送出）。
	// 正確行為下 deadline 從 1.5s 起算、3.5s 到期，而 2.5s 的 pong 會先續期。
	select {
	case <-listenReturned:
		t.Fatal("OnOpen 的耗時把安全邊際吃掉了：健康連線在讀取一開始就被判定為 pong timeout")
	case <-time.After(3200 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&ep.onPongCount); got == 0 {
		t.Fatal("測試前提不成立：整段期間都沒收到 pong")
	}
}

// TestPongTimeout_ClosesSilentConnection 驗證啟用後，完全靜默的對端會在逾時內被斷開，
// 且 OnClose 帶著可辨識的 reason。
func TestPongTimeout_ClosesSilentConnection(t *testing.T) {
	withPongTimeout(t, 1, 0)

	stub := &stubEndpoint{}
	_, _, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	// client 建立連線後不送任何東西，也沒有 ping goroutine 在跑。
	select {
	case <-listenReturned:
	case <-time.After(4 * time.Second):
		t.Fatal("靜默超過 pong-timeout-second 後連線仍未被斷開")
	}

	if got := atomic.LoadInt32(&stub.onCloseCount); got != 1 {
		t.Fatalf("OnClose 被呼叫 %d 次，預期 1 次", got)
	}
	if got := stub.lastCloseMessage(); got != pongTimeoutCloseReason {
		t.Fatalf("OnClose message = %q，預期 %q（應可與一般斷線區分）", got, pongTimeoutCloseReason)
	}
}

// TestPongTimeout_DisabledByDefault 驗證預設 0 時完全不啟用 read deadline，
// 靜默連線不會被砍。這條保證現有部署升級後零風險。
func TestPongTimeout_DisabledByDefault(t *testing.T) {
	withPongTimeout(t, 0, 0)

	stub := &stubEndpoint{}
	_, _, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	select {
	case <-listenReturned:
		t.Fatal("pong-timeout-second 為 0 時不該有任何逾時斷線")
	case <-time.After(1500 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&stub.onCloseCount); got != 0 {
		t.Fatalf("OnClose 不該被觸發，實際 %d 次", got)
	}
}

// TestPongTimeout_RealMessageRenews 驗證真實訊息也算存活證明——
// client 持續送訊息但從不回 pong，連線仍應存活。
func TestPongTimeout_RealMessageRenews(t *testing.T) {
	withPongTimeout(t, 1, 0)

	stub := &stubEndpoint{}
	_, client, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := client.WriteMessage(fws.TextMessage, []byte("alive")); err != nil {
					return
				}
			case <-stop:
				return
			}
		}
	}()

	select {
	case <-listenReturned:
		t.Fatal("持續有真實訊息進來時不該被判定為靜默逾時")
	case <-time.After(2500 * time.Millisecond): // 逾時門檻的 2.5 倍
	}
}

// TestPongTimeout_PongRenews 驗證 pong 會續期：server 每秒 ping，client 讀取
// 因而自動回 pong，連線應存活超過逾時門檻。
func TestPongTimeout_PongRenews(t *testing.T) {
	withPongTimeout(t, 2, 1)

	stub := &stubEndpoint{}
	_, client, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	// client 必須持續讀取，底層才會自動回 pong。ping goroutine 由 serveConn 啟動。
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	}()

	select {
	case <-listenReturned:
		t.Fatal("client 有回 pong 卻仍被判定為靜默逾時")
	case <-time.After(3500 * time.Millisecond): // 逾時門檻的 1.75 倍
	}

	if got := atomic.LoadInt32(&stub.onPongCount); got == 0 {
		t.Fatal("測試前提不成立：整段期間都沒收到 pong")
	}
}
