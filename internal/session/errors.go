package session

import "errors"

var errWebSocketDelivery = errors.New("WebSocket delivery failed")
var errSessionNotRunning = errors.New("session is not running")
