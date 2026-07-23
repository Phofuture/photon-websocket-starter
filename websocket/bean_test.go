package websocket

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	fws "github.com/fasthttp/websocket"
	contribws "github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

// newTestConn 起一個真實的 fiber websocket server + client，
// 回傳 server 端包好的 *WSConn 供併發測試，以及 cleanup。
//
// 需要真實連線的原因：底層 *websocket.Conn 是 concrete struct 無法 mock，
// concurrent write 的 panic 只在真正的寫入路徑上才會觸發。
func newTestConn(t *testing.T) (w *WSConn, cleanup func()) {
	t.Helper()

	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	connCh := make(chan *WSConn, 1)
	done := make(chan struct{})

	app.Get("/ws", contribws.New(func(c *contribws.Conn) {
		connCh <- &WSConn{conn: c, ctx: context.Background(), id: "test"}
		<-done // 保持 handler 存活，測試結束前不要關閉底層 conn
	}))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = app.Listener(ln) }()

	url := "ws://" + ln.Addr().String() + "/ws"

	// server 可能還沒 ready，重試幾次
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

	// client 持續 drain，避免 server 寫入塞滿 TCP buffer 而阻塞
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		for {
			if _, _, rerr := client.ReadMessage(); rerr != nil {
				return
			}
		}
	}()

	select {
	case w = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for server conn")
	}

	cleanup = func() {
		_ = client.Close()
		<-clientDone
		close(done)
		_ = app.Shutdown()
	}
	return w, cleanup
}

// hammer 併發呼叫各種寫入方法。回傳 wait 函式。
func hammer(w *WSConn, goroutines, iterations int) func() {
	var wg sync.WaitGroup

	// 資料訊息：WriteJSON + WriteMessage
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				_ = w.WriteJSON(map[string]int{"g": id, "i": i})
				_ = w.WriteMessage(contribws.TextMessage, []byte("hello"))
			}
		}(g)
	}

	// 控制訊息：模擬 ping goroutine 與資料寫入並發
	for p := 0; p < 2; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				_ = w.WriteControl(contribws.PingMessage, []byte{}, time.Now().Add(time.Second))
			}
		}()
	}

	return wg.Wait
}

// TestWSConn_ConcurrentWrite_NoPanic 驗證多 goroutine 併發寫入同一連線
// 不會觸發 "panic: concurrent write to websocket connection"，且無 data race。
// 搭配 `go test -race` 執行。
func TestWSConn_ConcurrentWrite_NoPanic(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()

	hammer(w, 20, 200)()

	if w.Closed() {
		t.Fatal("connection should still be open")
	}
}

// TestWSConn_ConcurrentWriteAndClose 驗證併發寫入的同時關閉連線是安全的：
// close() 與寫入序列化後，寫入只會回傳 nil，不會 panic，也不會與 conn.Close() 競爭。
func TestWSConn_ConcurrentWriteAndClose(t *testing.T) {
	w, cleanup := newTestConn(t)
	defer cleanup()

	wait := hammer(w, 20, 200)

	// 併發關閉；並重複呼叫驗證 close() 冪等
	var closeWg sync.WaitGroup
	for i := 0; i < 3; i++ {
		closeWg.Add(1)
		go func() {
			defer closeWg.Done()
			w.close()
		}()
	}

	wait()
	closeWg.Wait()

	if !w.Closed() {
		t.Fatal("connection should be closed")
	}
	// 關閉後的寫入必須是 no-op 回傳 nil
	if err := w.WriteMessage(contribws.TextMessage, []byte("after close")); err != nil {
		t.Fatalf("write after close should be nil, got %v", err)
	}
}
