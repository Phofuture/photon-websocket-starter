package websocket

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"

	"github.com/Phofuture/photon-core-starter/log"
	"github.com/gofiber/contrib/websocket"
)

type WSConn struct {
	instance SocketEndpoint
	conn     *websocket.Conn
	ctx      context.Context
	id       string
	// writeMu 序列化所有對底層 conn 的寫入，並保護 isClosed。
	// fasthttp/websocket 的寫入方法非 goroutine-safe，同一連線並發寫入會 panic。
	writeMu  sync.Mutex
	isClosed bool
	// done 於連線關閉時被 close，作為 ping goroutine 等背景工作的統一結束訊號。
	done chan struct{}
	// closeOnce 保證 instance.OnClose 對每條連線至多觸發一次。
	closeOnce sync.Once
	// readTimeout 是「多久沒收到任何東西就視為斷線」的門檻，來自
	// pong-timeout-second。0 代表停用，此時完全不設 read deadline。
	readTimeout time.Duration
}

// newWSConn 是 WSConn 的唯一 constructor，負責初始化 done 這類「必須非 nil」的欄位。
// 請勿用 struct literal 直接組 WSConn，否則 done 為 nil 會在 close() 時 panic。
func newWSConn(conn *websocket.Conn, ctx context.Context, id string, instance SocketEndpoint) *WSConn {
	return &WSConn{
		instance:    instance,
		conn:        conn,
		ctx:         ctx,
		id:          id,
		done:        make(chan struct{}),
		readTimeout: time.Duration(config.Websocket.PongTimeoutSecond) * time.Second,
	}
}

// renewReadDeadline 把 read deadline 往後推一個 readTimeout。停用時是 no-op。
//
// 收到 pong 或任何真實訊息都算存活證明，兩者都會呼叫這裡；靜默超過 readTimeout
// 時 ReadMessage 會以 timeout 返回，startListen 隨即收掉連線。
//
// 借用 writeMu 是因為它同時保護 isClosed——close() 會刻意設下一個已過期的
// deadline 來解開阻塞中的讀取，這裡絕不能把它覆蓋掉，否則讀取會重新陷入阻塞。
func (w *WSConn) renewReadDeadline() {
	if w.readTimeout <= 0 {
		return
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.isClosed {
		return
	}
	_ = w.conn.SetReadDeadline(time.Now().Add(w.readTimeout))
}

// fireOnClose 保證 instance.OnClose 至多被呼叫一次，不論觸發源是 close frame、
// OnMessage 錯誤、onOpen 失敗，或 close() 的 fallback。誰先觸發誰的 code/message 算數。
//
// 注意：呼叫端「不得」持有 writeMu——OnClose 內可能回頭呼叫 WriteControl/WriteJSON
// 而搶 writeMu，在鎖內呼叫會造成死鎖。
func (w *WSConn) fireOnClose(closeType int, message string) error {
	if w.instance == nil {
		return nil
	}
	var err error
	w.closeOnce.Do(func() {
		err = w.instance.OnClose(closeType, message)
	})
	return err
}

func (w *WSConn) onOpen() error {
	if err := w.instance.OnOpen(w); err != nil {
		w.instance.OnError(w, err)
		_ = w.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseUnsupportedData, err.Error()),
			time.Now().Add(writeWait))
		_ = w.fireOnClose(websocket.CloseUnsupportedData, err.Error())
		w.close()
		return err
	}
	return nil
}

func (w *WSConn) startListen() {
	// defer close()：不論優雅或非優雅斷線，最終都會走到 close()，
	// 由 close() 統一觸發 OnClose fallback 並收掉 ping goroutine。
	defer w.close()

	// 初始 read deadline 在這裡上膛，而不是在 handler 安裝時。
	// deadline 管的是 ReadMessage，而它的安全邊際只有 pong-timeout-second 減
	// ping-interval-second（validateHeartbeatConfig 只保證前者較大，差距可以小到
	// 1 秒）。若在連線建立當下就開始計時，OnOpen 花掉的時間會直接從邊際裡扣——
	// 一次 DB 查詢就足以讓健康連線在踏進讀取迴圈的瞬間被判定為 pong timeout。
	// 綁在讀取迴圈開始的那一刻，這個順序就不可能被呼叫端寫錯。
	w.renewReadDeadline()
	for {
		_, msg, err := w.conn.ReadMessage()
		if err != nil {
			// 啟用 pong-timeout-second 時，靜默逾時會以 net.Error timeout 的形式
			// 出現在這裡。標上專屬的 close reason，讓上層分得出「對端沒回應」與
			// 一般斷線。closeOnce 讓先觸發者算數，所以這裡搶在 close() 的
			// fallback 之前，reason 就會留下來。
			//
			// 排除已關閉的情況：close() 自己也會設一個過期的 read deadline 來解開
			// 阻塞中的讀取，那同樣是 timeout，但不是對端沒回應。isClosed 在 close()
			// 內先於 deadline 設定，所以這條路徑醒來時必定已看得到 isClosed。
			var netErr net.Error
			if w.readTimeout > 0 && !w.Closed() && errors.As(err, &netErr) && netErr.Timeout() {
				_ = w.fireOnClose(websocket.CloseAbnormalClosure, pongTimeoutCloseReason)
				return
			}
			// 非優雅斷線（TCP reset、切後台、關分頁…）ReadMessage 直接回錯，
			// 不會有 close frame。OnClose 交由 defer w.close() 的 fallback 觸發。
			return
		}
		if err = w.instance.OnMessage(w, string(msg)); err != nil {
			w.instance.OnError(w, err)
			_ = w.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseUnsupportedData, err.Error()),
				time.Now().Add(writeWait))
			_ = w.fireOnClose(websocket.CloseUnsupportedData, err.Error())
			return
		}
		// 收到真實訊息同樣是存活證明，不該因為剛好沒回 pong 就被判定斷線。
		//
		// 續期刻意放在 OnMessage 之後：deadline 量的是「我等 client 等了多久」，
		// 而 OnMessage 執行期間沒有任何人在讀 socket——那段時間是 server 自己在忙，
		// 不是 client 靜默。若先續期再處理，一個比 pong-timeout-second 還慢的
		// OnMessage 會讓下一次 ReadMessage 一進去就過期，並被誤標成對端沒回應。
		//
		// （這也代表 OnMessage 期間收到的 pong 不會被處理、不會續期——因為
		// pong handler 是從 ReadMessage 內部呼叫的。所以計時只能從恢復讀取起算。）
		w.renewReadDeadline()
	}
}

func (w *WSConn) close() {
	w.writeMu.Lock()
	if w.isClosed {
		w.writeMu.Unlock()
		return
	}
	w.isClosed = true
	close(w.done) // 通知 ping goroutine 等背景工作退出

	// 強制解開阻塞中的 ReadMessage。
	//
	// 底下的 w.conn.Close() 看似足夠，實際上不是：fiber 的 websocket 跑在 fasthttp
	// hijack 之上，真正的 net.Conn 是 *fasthttp.hijackConn，而它的 Close() 在
	// KeepHijackedConns 為 false（預設）時直接回 nil 什麼都不做——socket 沒被關，
	// 阻塞中的 ReadMessage 也就不會醒來。結果是 startListen 不返回、handler 不結束、
	// wsConnections 的 defer 清理永遠不執行，留下一條已標記關閉卻仍佔著資源的連線。
	//
	// SetReadDeadline 不在 hijackConn 的覆寫範圍內（它只覆寫 Read / Close /
	// UnsafeConn），會直通真正的 net.Conn，所以設一個已過期的 deadline 能可靠地
	// 讓讀取立刻以 timeout 返回。
	_ = w.conn.SetReadDeadline(time.Now())

	err := w.conn.Close()
	w.writeMu.Unlock()

	if err != nil {
		log.Logger().Error(w.ctx, "close websocket connection error", "error", err)
	}
	// fallback：確保任何關閉路徑（含非優雅斷線、Interrupt、Shutdown）都會觸發一次 OnClose，
	// 讓上層（如 Lobby）能可靠地 unregister。務必在釋放 writeMu 後才呼叫以避免死鎖。
	_ = w.fireOnClose(websocket.CloseAbnormalClosure, "")
}

// Closed 回報連線是否已關閉（加鎖讀取，避免 data race）。
func (w *WSConn) Closed() bool {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return w.isClosed
}

func (w *WSConn) Interrupt(err error) {
	if w.Closed() {
		return
	}
	defer w.close()
	if err != nil {
		w.instance.OnError(w, err)
		_ = w.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, err.Error()),
			time.Now().Add(writeWait))
		return
	}
	_ = w.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		time.Now().Add(writeWait))
}

func (w *WSConn) WriteControl(messageType int, message []byte, deadline time.Time) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.isClosed {
		return nil
	}
	return w.conn.WriteControl(messageType, message, deadline)
}

func (w *WSConn) WriteMessage(messageType int, data []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.isClosed {
		return nil
	}
	return w.conn.WriteMessage(messageType, data)
}

func (w *WSConn) WriteJSON(v interface{}) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.isClosed {
		return nil
	}
	return w.conn.WriteJSON(v)
}

func (w *WSConn) Ctx() context.Context {
	return w.ctx
}

func (w *WSConn) Id() string {
	return w.id
}

type EndpointAndHandlers struct {
	endpoint    SocketEndpoint
	middlewares []fiber.Handler
}

var endpointAndHandlersMap = make(map[string]EndpointAndHandlers)

type SocketEndpoint interface {
	OnOpen(conn *WSConn) error
	OnClose(closeType int, message string) error
	OnMessage(*WSConn, string) error
	OnError(*WSConn, error)
	OnPing(message string) error
	OnPong(message string) error
	GetEndpointPath() string
}

func RegisterSocketEndpoint(endpoint SocketEndpoint, middlewares ...func(*fiber.Ctx) error) {
	if reflect.ValueOf(endpoint).Kind() != reflect.Ptr {
		panic("websocket endpoint must be a pointer")
	}
	endpointPath := endpoint.GetEndpointPath()
	if _, ok := endpointAndHandlersMap[endpointPath]; ok {
		panic("endpoint path repeat: " + endpointPath)
	}
	endpointAndHandlersMap[endpointPath] = EndpointAndHandlers{
		endpoint:    endpoint,
		middlewares: middlewares,
	}
}
