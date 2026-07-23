package websocket

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/Phofuture/photon-core-starter/bean"
	"github.com/Phofuture/photon-core-starter/log"
	"github.com/Phofuture/photon-core-starter/utils/future"

	"github.com/google/uuid"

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
			time.Now().Add(3*time.Second))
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
		// close frame（優雅斷線）走 fireOnClose，與其他關閉路徑共用同一個 sync.Once，
		// 避免 OnClose 被重複觸發。
		c.SetCloseHandler(func(code int, text string) error {
			return conn.fireOnClose(code, text)
		})
		c.SetPingHandler(instance.OnPing)
		c.SetPongHandler(instance.OnPong)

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
	if duration == 0 {
		duration = 30
	}
	ticker := time.NewTicker(time.Second * time.Duration(duration))
	future.RunAsync(func() error {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				err := wsConn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(3*time.Second))
				if err != nil {
					return err
				}
			case <-wsConn.done:
				// 連線關閉，goroutine 正常退出，避免 goroutine 洩漏。
				return nil
			}
		}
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
