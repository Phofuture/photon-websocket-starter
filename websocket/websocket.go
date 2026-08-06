package websocket

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"time"

	"github.com/Phofuture/photon-core-starter/bean"
	"github.com/Phofuture/photon-core-starter/log"
	"github.com/Phofuture/photon-core-starter/utils/future"

	"github.com/google/uuid"

	// fasthttpws 只用來比對底層回傳的 sentinel error。
	// 注意：contrib 的 websocket.ErrCloseSent 是另一個獨立的 errors.New 值，
	// 拿它去 errors.Is 底層寫入路徑回傳的錯誤永遠不會成立。
	fasthttpws "github.com/fasthttp/websocket"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

func init() {
	bean.Autowire(&component)
}

var component struct {
	Server *fiber.App `autowired:"true"`
}

//var wsConnections = make([string]*WSConn)

var wsConnections sync.Map

func Shutdown(ctx context.Context) error {
	log.Logger().Info(ctx, "shutting down websocket server")
	wsConnections.Range(func(key, value interface{}) bool {
		conn := value.(*WSConn) // 你需要斷言成你的類型
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "server shutdown"),
			time.Now().Add(writeWait))
		conn.close()

		return true
	})

	return nil
}

func Start(ctx context.Context) error {
	validateHeartbeatConfig()

	path := config.Websocket.BasePath
	if config.Websocket.ContextPath != "" {
		path = path + config.Websocket.ContextPath
	}

	for key, value := range endpointAndHandlersMap {
		endpointPath := path + key
		log.Logger().Info(ctx, "Registering websocket endpoint: "+endpointPath)

		handlers := make([]fiber.Handler, len(value.middlewares)+2)
		handlers[0] = SocketUpgradeHandler
		copy(handlers[1:], value.middlewares)
		handlers[len(handlers)-1] = getEndpointHandler(value)
		component.Server.Get(endpointPath, handlers...)
	}
	return nil
}

func getEndpointHandler(endpointAndHandlers EndpointAndHandlers) fiber.Handler {

	return websocket.New(func(c *websocket.Conn) {

		instance := shallowCopy(endpointAndHandlers.endpoint)
		conn := newWSConn(c, context.Background(), generateId(c), instance)

		wsConnections.Store(conn.Id(), conn)
		defer wsConnections.Delete(conn.Id())

		serveConn(c, conn, instance)
	})
}

// configureConnHandlers 安裝連線層級的 close / ping / pong handler。
//
// 抽成獨立函式是為了讓測試能走與正式路徑完全相同的 handler 設定，
// 而不是在測試裡複製一份容易走鐘的等價實作。
func configureConnHandlers(c *websocket.Conn, conn *WSConn, instance SocketEndpoint) {
	// close frame（優雅斷線）走 fireOnClose，與其他關閉路徑共用同一個 sync.Once，
	// 避免 OnClose 被重複觸發。
	c.SetCloseHandler(func(code int, text string) error {
		return conn.fireOnClose(code, text)
	})

	// 底層預設的 ping handler 會自動回 pong；一旦我們覆蓋它，那個行為就消失了，
	// 對端會永遠收不到 pong、它那側的心跳判定跟著失效。所以這裡必須自己補回來。
	c.SetPingHandler(func(appData string) error {
		// 走 conn（WSConn）而非 c，寫入才會經過 writeMu 序列化。
		if err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(writeWait)); err != nil {
			// 對齊底層預設 handler 的語意：連線已關或暫時性網路錯誤都不該中斷讀取迴圈。
			var netErr net.Error
			if !errors.Is(err, fasthttpws.ErrCloseSent) && !errors.As(err, &netErr) {
				return err
			}
		}
		// 收到對端主動送來的 ping 同樣是存活證明——有些 client 是自己 ping server，
		// 而不是回應 server 的 ping。續期一樣放在 hook 之後。
		err := instance.OnPing(appData)
		conn.renewReadDeadline()
		return err
	})

	// 收到 pong 是對端仍在的證明，續期 read deadline。
	//
	// 續期同樣放在 hook 之後（理由見 startListen）：這個 handler 是從 ReadMessage
	// 內部被呼叫的，回來之後 ReadMessage 會沿用同一個 deadline 繼續等，所以先續期
	// 再跑一個慢的 OnPong，等於把 server 的處理時間算成 client 靜默。
	c.SetPongHandler(func(appData string) error {
		err := instance.OnPong(appData)
		conn.renewReadDeadline()
		return err
	})

	// 初始 read deadline 不在這裡設——它由 startListen 在進入讀取迴圈前上膛。
	// 詳見 startListen 的說明。
}

// serveConn 是每條連線的協定生命週期，getEndpointHandler 與測試 harness 共用同一份。
//
// 共用而不是各寫各的：這段順序有約束（OnOpen 失敗就不該啟動 ping goroutine，
// 否則得馬上再收掉；startListen 會阻塞所以必須最後），而 harness 過去是自己拼的、
// 還漏掉 onOpen 與 startPingPong——結果是任何牽涉這兩步的問題都測不出來，
// 「read deadline 過早上膛」就是這樣躲過既有四個 pong-timeout 測試的。
//
// 注意 deadline 的上膛不在這裡，而是在 startListen 開頭：那個約束由它自己守，
// 不依賴這裡的行序（理由見 startListen）。
//
// 連線表的登記/清除刻意留在 getEndpointHandler——那是 registry 記帳，不屬於單一
// 連線的協定生命週期，測試也不該碰到全域 map。
func serveConn(c *websocket.Conn, conn *WSConn, instance SocketEndpoint) {
	configureConnHandlers(c, conn, instance)

	if err := conn.onOpen(); err != nil {
		return
	}

	// ping goroutine 的生命週期綁在 conn.done 上，由 close() 統一收掉，不需另外 Stop。
	startPingPong(conn)

	conn.startListen()
}

func generateId(c *websocket.Conn) string {
	uid := uuid.New()
	headers, _ := c.Locals("headers").(map[string][]string)
	ip := c.RemoteAddr().String()
	timestamp := time.Now().UnixNano()
	key := fmt.Sprintf("%s%s%d%v", uid.String(), ip, timestamp, headers)
	sum256 := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum256[:])
}

// validateHeartbeatConfig 在 pong 逾時門檻不大於 ping 間隔時直接 panic。
//
// 這種組合會在對端來得及回 pong 之前就判定為靜默，把健康連線全數砍掉。它是設定
// 錯誤而非執行期故障，而且症狀是「服務看起來正常，但所有連線持續被斷開」——
// 上線後極難追查。與其讓它帶病啟動，不如在這裡就攔下來；這也與本 package 既有的
// 慣例一致（RegisterSocketEndpoint 對重複路徑與非指標同樣是 panic）。
//
// 這裡只驗證不修正，避免悄悄改掉使用者寫下的值。
func validateHeartbeatConfig() {
	pongTimeout := config.Websocket.PongTimeoutSecond
	if pongTimeout <= 0 {
		return // 停用，沒什麼好檢查的
	}
	pingInterval := config.Websocket.PingIntervalSecond
	if pingInterval <= 0 {
		pingInterval = defaultPingIntervalSecond
	}
	if pongTimeout <= pingInterval {
		panic(fmt.Sprintf(
			"websocket: pong-timeout-second (%d) must be larger than ping-interval-second (%d), "+
				"otherwise healthy connections are dropped before the peer can reply; "+
				"suggested value is %d",
			pongTimeout, pingInterval, pingInterval*2+15))
	}
}

func startPingPong(wsConn *WSConn) {
	duration := config.Websocket.PingIntervalSecond
	if duration <= 0 {
		duration = defaultPingIntervalSecond
	}
	ticker := time.NewTicker(time.Second * time.Duration(duration))
	future.RunAsync(func() error {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				err := wsConn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(writeWait))
				if err != nil {
					// 寫入一旦失敗，底層會把連線標記為 writeErr，之後每一次寫入都直接
					// 回同一個錯——這條連線的寫入通道已不可恢復。若只是結束 goroutine，
					// 會留下一條寫不出去、讀不醒來、卻仍佔著連線表的殭屍連線，
					// 而且從此再也沒有任何心跳去逼 kernel 放棄。所以必須主動拆掉。
					wsConn.Interrupt(err)
					return err
				}
			case <-wsConn.done:
				// 連線關閉，goroutine 正常退出，避免 goroutine 洩漏。
				return nil
			}
		}
	}).Exceptionally(func(err error) {
		// RunAsync 的 error 原本進了沒人讀的 channel，等同黑洞。至少要留下記錄。
		log.Logger().Error(wsConn.Ctx(), "websocket ping goroutine terminated with error",
			"connId", wsConn.Id(), "error", err)
	})
}

func shallowCopy[T any](t T) T {
	tt := reflect.TypeOf(t)
	if tt.Kind() != reflect.Ptr {
		return t
	}
	tt = tt.Elem()
	nt := reflect.New(tt)
	for i := 0; i < tt.NumField(); i++ {
		if !nt.Elem().Field(i).CanSet() {
			continue
		}
		nt.Elem().Field(i).Set(reflect.ValueOf(t).Elem().Field(i))
	}
	return nt.Interface().(T)
}

func SocketUpgradeHandler(ctx *fiber.Ctx) error {
	defer func() {
		if r := recover(); r != nil {
			log.Logger().Error(ctx.UserContext(), "WebsocketHandler panic", "error", r)
		}
	}()
	if !websocket.IsWebSocketUpgrade(ctx) {
		return fiber.ErrUpgradeRequired
	}
	ctx.Locals("headers", ctx.GetReqHeaders())
	return ctx.Next()
}
