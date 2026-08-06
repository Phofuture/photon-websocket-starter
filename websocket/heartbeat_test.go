package websocket

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	fws "github.com/fasthttp/websocket"
	contribws "github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

// newListeningTestConn 起一個 server 並跑完整的 serveConn——與正式路徑同一段程式碼，
// 包含 handler 安裝、OnOpen、ping goroutine 與讀取迴圈。
//
// 這是與 newTestConn 的關鍵差異：控制訊息的 handler 只會在 ReadMessage 內被呼叫，
// 沒有讀取迴圈就永遠測不到 ping/pong 行為；而 deadline 何時上膛取決於 OnOpen 與
// startListen 的先後，沒跑完整順序也測不出來。
//
// 回傳的 listenReturned 會在 serveConn 返回時關閉，讓測試能區分
// 「連線被標記為關閉」與「讀取迴圈真的結束了」——兩者並不等價。
func newListeningTestConn(t *testing.T, instance SocketEndpoint) (*WSConn, *fws.Conn, <-chan struct{}, func()) {
	t.Helper()

	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	connCh := make(chan *WSConn, 1)
	listenReturned := make(chan struct{})

	app.Get("/ws", contribws.New(func(c *contribws.Conn) {
		conn := newWSConn(c, context.Background(), "test", instance)
		connCh <- conn
		serveConn(c, conn, instance)
		close(listenReturned)
	}))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = app.Listener(ln) }()

	url := "ws://" + ln.Addr().String() + "/ws"

	var client *fws.Conn
	for i := 0; i < 50; i++ {
		client, _, err = fws.DefaultDialer.Dial(url, nil)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	var w *WSConn
	select {
	case w = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for server conn")
	}

	cleanup := func() {
		_ = client.Close()
		// 一定要等 serveConn 真的返回。handler goroutine 會讀 package-level 的
		// config（newWSConn、startPingPong），而 withPongTimeout 的 t.Cleanup
		// 稍後會重設它；不建立 happens-before 就是 data race——而且因為 t.Cleanup
		// 在下一個測試開始前才跑，症狀會表現成「單獨跑沒事、整套跑才炸」。
		select {
		case <-listenReturned:
		case <-time.After(5 * time.Second):
			t.Error("cleanup: serveConn 未在時限內返回")
		}
		_ = app.Shutdown()
	}
	return w, client, listenReturned, cleanup
}

// TestPingWriteFailureClosesConn 驗證修正 A：ping 寫入失敗時連線會被拆掉，
// 而不是只結束 ping goroutine、留下一條寫入通道已死卻仍開著的殭屍連線。
func TestPingWriteFailureClosesConn(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()

	stub := &stubEndpoint{}
	w.instance = stub

	config.Websocket.PingIntervalSecond = 1
	defer func() { config.Websocket.PingIntervalSecond = 0 }()

	// 繞過 WSConn.close() 直接弄壞底層連線，讓 isClosed 仍為 false——
	// 模擬「WSConn 以為連線還在，但每次寫入都必定失敗」的狀態。
	//
	// 不能用 w.conn.Close()：fiber 的 websocket 跑在 fasthttp hijack 之上，
	// 拿到的 net.Conn 是 *fasthttp.hijackConn，它的 Close() 在 KeepHijackedConns
	// 為 false（預設）時直接回 nil 不關 socket，寫入照樣會成功。
	uc, ok := w.conn.NetConn().(interface{ UnsafeConn() net.Conn })
	if !ok {
		t.Fatalf("預期底層是 *fasthttp.hijackConn，實際為 %T", w.conn.NetConn())
	}
	if err := uc.UnsafeConn().Close(); err != nil {
		t.Fatalf("close underlying conn: %v", err)
	}

	startPingPong(w)

	eventually(t, w.Closed, 4*time.Second,
		"ping 寫入失敗後連線應該被 Interrupt 關閉")
	eventually(t, func() bool { return atomic.LoadInt32(&stub.onCloseCount) == 1 }, time.Second,
		"OnClose 應該剛好觸發一次")
}

// TestPingHandlerRepliesPong 驗證修正 B：覆蓋 SetPingHandler 之後仍會自動回 pong，
// 且上層的 OnPing hook 不會因此被跳過。
func TestPingHandlerRepliesPong(t *testing.T) {
	stub := &stubEndpoint{}
	_, client, _, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	pongCh := make(chan string, 1)
	client.SetPongHandler(func(appData string) error {
		select {
		case pongCh <- appData:
		default:
		}
		return nil
	})
	// pong 是控制訊息，只有在 client 讀取時才會被處理。
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	}()

	if err := client.WriteControl(fws.PingMessage, []byte("hb"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("client ping: %v", err)
	}

	select {
	case data := <-pongCh:
		if data != "hb" {
			t.Fatalf("pong payload = %q，預期 %q（應原樣回送 ping 的 payload）", data, "hb")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client 沒收到 pong——自動回 pong 的行為未恢復")
	}

	eventually(t, func() bool { return atomic.LoadInt32(&stub.onPingCount) == 1 }, time.Second,
		"回了 pong 之後仍必須呼叫上層的 OnPing hook")
}
