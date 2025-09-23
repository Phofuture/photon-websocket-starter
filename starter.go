package websocketStarter

import (
	"github.com/Phofuture/photon-core-starter/core"
	"github.com/Phofuture/photon-websocket-starter/websocket"
)

func init() {
	core.RegisterCoreDependency(websocket.Start)
	core.RegisterShutdownCoreDependency(websocket.Shutdown)
}
