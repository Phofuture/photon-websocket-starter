package websocket

import (
	"time"

	"github.com/gofiber/contrib/websocket"
)

const (
	TextMessage   = websocket.TextMessage
	BinaryMessage = websocket.BinaryMessage
	CloseMessage  = websocket.CloseMessage
	PingMessage   = websocket.PingMessage
	PongMessage   = websocket.PongMessage
)

// writeWait 是所有控制訊息寫入的 deadline。
//
// 它限制的是「等 kernel send buffer 空出位置」的時間，不是等對端回應——
// WriteControl 既不等 pong 也不等 TCP ACK。因此它偵測不到對端消失：
// 控制訊息只有 2 bytes，buffer 沒滿就會立刻寫入成功並回 nil。
const writeWait = 3 * time.Second
