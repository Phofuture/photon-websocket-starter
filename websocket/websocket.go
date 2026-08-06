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
		configureConnHandlers(c, conn, instance)

		wsConnections.Store(conn.Id(), conn)
		defer wsConnections.Delete(conn.Id())

		if err := conn.onOpen(); err != nil {
			return
		}

		// ping goroutine 的生命週期綁在 conn.done 上，由 close() 統一收掉，不需另外 Stop。
		startPingPong(conn)

		conn.startListen()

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
		return instance.OnPing(appData)
	})

	c.SetPongHandler(instance.OnPong)
}

func generateId(c *websocket.Conn) string {
	uuid := uuid.New()
	headers, _ := c.Locals("headers").(map[string][]string)
	ip := c.RemoteAddr().String()
	timestamp := time.Now().UnixNano()
	key := fmt.Sprintf("%s%s%d%v", uuid.String(), ip, timestamp, headers)
	sum256 := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum256[:])
}

func startPingPong(wsConn *WSConn) {
	duration := config.Websocket.PingIntervalSecond
	if duration <= 0 {
		duration = 30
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
