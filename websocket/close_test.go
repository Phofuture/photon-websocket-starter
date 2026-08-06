package websocket

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestCloseUnblocksBlockedRead 驗證 close() 會強制解開阻塞中的 ReadMessage。
//
// 這條路徑很容易誤以為已經成立：close() 有呼叫 w.conn.Close()。但在 fasthttp
// hijack 之上那個 Close() 是 no-op，讀取不會醒來——連線被標記為關閉、OnClose 也
// 觸發了，startListen 卻還卡著，於是 handler 不返回、wsConnections 的 defer
// 清理不執行，留下一條佔著 goroutine 與連線表的殭屍。
//
// 因此這裡刻意分開斷言「Closed() 為 true」與「startListen 真的返回」。
func TestCloseUnblocksBlockedRead(t *testing.T) {
	stub := &stubEndpoint{}
	w, _, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	// 先確認讀取迴圈確實處於阻塞狀態，否則後面的斷言沒有意義。
	time.Sleep(150 * time.Millisecond)
	select {
	case <-listenReturned:
		t.Fatal("startListen 不該在連線仍存活時返回，測試前提不成立")
	default:
	}

	w.Interrupt(errors.New("kick"))

	if !w.Closed() {
		t.Fatal("Interrupt 之後 Closed() 應為 true")
	}

	select {
	case <-listenReturned:
	case <-time.After(3 * time.Second):
		t.Fatal("close() 之後 startListen 仍卡在 ReadMessage —— " +
			"handler 不會返回，連線表的 defer 清理不會執行")
	}

	if got := atomic.LoadInt32(&stub.onCloseCount); got != 1 {
		t.Fatalf("OnClose 被呼叫 %d 次，預期 1 次", got)
	}
}

// TestCloseUnblocksReadOnIdleConnection 驗證即使連線完全閒置（對端還在、
// 沒有任何流量、socket 健康），close() 一樣能讓讀取迴圈結束。
//
// 這是與「對端消失」不同的情境：socket 健康時 kernel 永遠不會回錯，
// 讀取只能靠 read deadline 解開。
func TestCloseUnblocksReadOnIdleConnection(t *testing.T) {
	stub := &stubEndpoint{}
	w, client, listenReturned, cleanup := newListeningTestConn(t, stub)
	defer cleanup()

	// client 保持連線但完全不送任何東西。
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	time.Sleep(150 * time.Millisecond)

	w.close()

	select {
	case <-listenReturned:
	case <-time.After(3 * time.Second):
		t.Fatal("閒置連線上 close() 未能解開 ReadMessage")
	}
}
