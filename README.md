# photon-websocket-starter

基於 [gofiber/contrib/websocket](https://github.com/gofiber/contrib) 的 WebSocket starter，整合進 `photon-core-starter` 的生命週期（啟動 / 關閉 / 設定 / 依賴注入）。你只需要定義 endpoint 並註冊，其餘由 core starter 接管。

## 特色

- **宣告式 endpoint**：實作 `SocketEndpoint` interface 即可，一個 endpoint 對應一條路徑。
- **每連線獨立實例**：每條連線都會拿到 endpoint struct 的淺拷貝，連線層級的狀態彼此隔離。
- **併發寫入安全**：`WSConn` 內部以 mutex 序列化所有寫入，多個 goroutine 同時寫同一連線不會 panic（底層 `fasthttp/websocket` 本身非 goroutine-safe）。
- **內建 ping/pong 心跳**：可設定間隔，自動維持連線。
- **優雅關閉**：`Shutdown` 時會對所有連線送 close frame。

## 安裝

```bash
go get github.com/Phofuture/photon-websocket-starter
```

在 main 匿名匯入以觸發生命週期註冊（`starter.go` 的 `init()` 會把 `Start` / `Shutdown` 掛進 core starter）：

```go
import _ "github.com/Phofuture/photon-websocket-starter"
```

## 設定

在你的設定檔（YAML）加入：

```yaml
websocket:
  base-path: "/ws"            # WebSocket 路由前綴
  context-path: "/v1"         # 選填，接在 base-path 之後
  ping-interval-second: 30    # 心跳間隔秒數，0 或未設定時預設 30
```

最終路徑 = `base-path` + `context-path` + endpoint 的 `GetEndpointPath()`。
以上例加上一個 `GetEndpointPath()` 回傳 `/chat` 的 endpoint，實際路徑為 `/ws/v1/chat`。

## 快速開始

### 1. 定義 endpoint

實作 `SocketEndpoint` interface：

```go
package chat

import (
	"github.com/Phofuture/photon-websocket-starter/websocket"
)

type ChatEndpoint struct {
	// 連線層級狀態可放這裡，每條連線都是獨立副本
	userID string
}

func (e *ChatEndpoint) GetEndpointPath() string { return "/chat" }

func (e *ChatEndpoint) OnOpen(conn *websocket.WSConn) error {
	// 連線建立；回傳 error 會關閉連線
	return conn.WriteJSON(map[string]string{"event": "welcome", "id": conn.Id()})
}

func (e *ChatEndpoint) OnMessage(conn *websocket.WSConn, msg string) error {
	// 收到訊息；回傳 error 會關閉連線
	return conn.WriteMessage(websocket.TextMessage, []byte("echo: "+msg))
}

func (e *ChatEndpoint) OnClose(closeType int, message string) error {
	return nil
}

func (e *ChatEndpoint) OnError(conn *websocket.WSConn, err error) {
	// 記錄或處理錯誤
}

func (e *ChatEndpoint) OnPing(message string) error { return nil }
func (e *ChatEndpoint) OnPong(message string) error { return nil }
```

### 2. 註冊 endpoint

在 package 的 `init()`（或啟動前）註冊，endpoint **必須傳指標**：

```go
func init() {
	websocket.RegisterSocketEndpoint(&ChatEndpoint{})
	// 也可帶 fiber middleware：
	// websocket.RegisterSocketEndpoint(&ChatEndpoint{}, authMiddleware)
}
```

### 3. 啟動

由 `photon-core-starter` 統一啟動，無需手動建立 fiber app —— core starter 會注入 `*fiber.App` 並呼叫本 starter 的 `Start`。確保 endpoint 的 package 有被匯入即可。

## WSConn API

`OnOpen` / `OnMessage` 拿到的 `*WSConn` 提供以下方法（皆為併發安全）：

| 方法 | 說明 |
|---|---|
| `WriteMessage(messageType int, data []byte) error` | 送資料訊息（`TextMessage` / `BinaryMessage`） |
| `WriteJSON(v interface{}) error` | 將 `v` 序列化為 JSON 送出 |
| `WriteControl(messageType int, message []byte, deadline time.Time) error` | 送控制訊息（ping / pong / close） |
| `Interrupt(err error)` | 主動中斷連線；`err` 非 nil 送 InternalServerErr，否則正常關閉 |
| `Closed() bool` | 連線是否已關閉 |
| `Id() string` | 連線唯一 ID |
| `Ctx() context.Context` | 連線的 context |

連線關閉後呼叫任何 `WriteXxx` 都是 no-op，回傳 `nil`。

訊息型別常數：`TextMessage`、`BinaryMessage`、`CloseMessage`、`PingMessage`、`PongMessage`。

## 從其他 goroutine 主動推播

`WSConn` 寫入已序列化，可安全地從背景 goroutine 推播（例如廣播、事件通知）。實務上請自行保存 `*WSConn`（或以 `Id()` 建索引）以便日後推送：

```go
func (e *ChatEndpoint) OnOpen(conn *websocket.WSConn) error {
	registry.Store(conn.Id(), conn) // 你自己的連線登錄表
	return nil
}

// 背景 goroutine
func broadcast(payload any) {
	registry.Range(func(_, v any) bool {
		_ = v.(*websocket.WSConn).WriteJSON(payload)
		return true
	})
}
```

> 注意：ping、close 與資料訊息共用同一把寫入鎖。若某 client 寫入阻塞（慢速連線），其心跳 / 關閉訊息會排隊等待——不會 panic，但可能延遲。高頻廣播場景可考慮改為「每連線一個 writer goroutine + channel」的架構。

## 測試

```bash
go test -race ./...
```

`websocket/bean_test.go` 包含併發寫入 / 關閉的 race 測試，驗證同一連線多 goroutine 同時寫入不會 panic 或觸發 data race。
