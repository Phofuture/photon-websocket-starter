package websocket

import "github.com/Phofuture/photon-core-starter/configuration"

func init() {
	configuration.Register(&config)
}

type Config struct {
	Websocket struct {
		BasePath           string `mapstructure:"base-path"`
		ContextPath        string `mapstructure:"context-path"`
		PingIntervalSecond int64  `mapstructure:"ping-interval-second"`
		// PongTimeoutSecond 啟用「對端靜默偵測」：連線上多久沒有收到任何東西
		// （pong 或真實訊息）就視為斷線。0 或未設定代表停用，維持原本行為。
		//
		// 預設停用是刻意的：若某個 consumer 的 client 不回 pong，開啟後會把
		// 健康的連線全部砍掉。確認 client 確實會回 pong 之後再開。
		//
		// 建議值 = ping 間隔 × 2 + 緩衝（ping 30 秒時設 75）。
		PongTimeoutSecond int64 `mapstructure:"pong-timeout-second"`
	} `mapstructure:"websocket"`
}

var config Config
