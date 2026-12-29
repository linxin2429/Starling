module github.com/linxin2429/Starling/sdk/device-go

go 1.27.5

require (
	github.com/eclipse/paho.golang v0.24.0
	github.com/eclipse/paho.mqtt.golang v1.5.2
	github.com/gorilla/websocket v1.5.3
	github.com/linxin2429/Starling/protocol v0.0.0-00010101000000-000000000000
)

require (
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
)

replace github.com/linxin2429/Starling/protocol => ../../protocol
