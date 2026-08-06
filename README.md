# photon-websocket-starter

基於 [gofiber/contrib/websocket](https://github.com/gofiber/contrib) 的 WebSocket starter，整合進 `photon-core-starter` 的生命週期（啟動 / 關閉 / 設定 / 依賴注入）。你只需要定義 endpoint 並註冊，其餘由 core starter 接管。

## 特色

- **宣告式 endpoint**：實作 `SocketEndpoint` interface 即可，一個 endpoint 對應一條路徑。
- **每連線獨立實例**：每條連線都會拿到 endpoint struct 的淺拷貝，連線層級的狀態彼此隔離。
- **併發寫入安全**：`WSConn` 內部以 mutex 序列化所有寫入，多個 goroutine 同時寫同一連線不會 panic（底層 `fasthttp/websocket` 本身非 goroutine-safe）。
- **內建 ping/pong 心跳**：可設定間隔，自動維持連線，並自動回應對端送來的 ping。
- **靜默偵測（選用）**：設定 `pong-timeout-second` 後，對端在時限內沒有任何回應就會被斷開，不必等 kernel 十幾分鐘後才放棄。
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
  pong-timeout-second: 0      # 靜默逾時秒數，0 = 停用（預設）
```

最終路徑 = `base-path` + `context-path` + endpoint 的 `GetEndpointPath()`。
以上例加上一個 `GetEndpointPath()` 回傳 `/chat` 的 endpoint，實際路徑為 `/ws/v1/chat`。

### 靜默偵測（`pong-timeout-second`）

發 ping **不等於**偵測斷線。`WriteControl` 只要 frame 塞得進 kernel send buffer 就回 `nil`，所以對端消失後它還是會連續好幾分鐘回報成功。真正把連線清掉的是 kernel 放棄 socket，那是十幾分鐘的量級——而在 socket 仍健康的情況下（例如對端行程還在但已經不回應）則永遠不會發生。

`pong-timeout-second` 補上驗收端：超過這段時間沒有從對端收到任何東西，就判定斷線。以下都算存活證明，都會重置計時：

- 收到 pong
- 收到任何真實訊息（對端還在送資料就是活著，不必剛好回 pong）
- 收到對端主動送來的 ping（有些 client 是自己 ping server，而不是回應）

逾時後 `OnClose` 會收到 `closeType` = `CloseAbnormalClosure`、`message` = `"pong timeout"`，可據此與一般斷線區分。

**計時只涵蓋「等待對端」的時間，不含你的 handler 執行時間。** 續期發生在 `OnMessage` / `OnPong` 返回之後，所以一個很慢的 handler 不會被算成 client 靜默。

但要注意：handler 執行期間 server 不會讀取 socket，該期間抵達的 pong 要等 handler 返回後才會被處理。因此慢的 handler 會讓**偵測變慢**（不會誤斷）。若 `OnMessage` 內有長時間的 DB / API 呼叫，仍建議丟到背景 goroutine，避免整條連線的讀取被卡住。

**預設停用（0），啟用前請先確認你的 client 會回 pong。** 瀏覽器與符合規範的 WS client 會在協定層自動回應，但若你的 client 不會，開啟後所有健康連線都會被砍掉。

建議值為 ping 間隔的兩倍再加緩衝（ping 30 秒時設 75）。**若設定值不大於 ping 間隔，啟動時會直接 panic** —— 那組設定會在對端來得及回應之前就判定斷線，症狀是「服務看起來正常但連線持續被砍」，讓它啟動只會把問題留到線上。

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

> 注意：ping、pong、close 與資料訊息共用同一把寫入鎖。若某 client 寫入阻塞（慢速連線），其心跳 / 回應 / 關閉訊息會排隊等待——不會 panic，但可能延遲；由於 pong 是在讀取 goroutine 內送出的，該連線的讀取也會一併卡住。高頻廣播場景可考慮改為「每連線一個 writer goroutine + channel」的架構。

## 測試

```bash
go test -race ./...
```

`websocket/bean_test.go` 包含併發寫入 / 關閉的 race 測試，驗證同一連線多 goroutine 同時寫入不會 panic 或觸發 data race。
