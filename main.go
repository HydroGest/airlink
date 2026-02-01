package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// 结构体定义，对应前端发送的 JSON
type Packet struct {
	Image     interface{} `json:"image"`
	Timestamp int64       `json:"timestamp"`
}

var (
	upgrader = websocket.Upgrader{
		ReadBufferSize:  1024 * 1024 * 50, // 50MB
		WriteBufferSize: 1024 * 1024 * 50,
		CheckOrigin:     func(r *http.Request) bool { return true },
	}

	// 客户端管理
	clients   = make(map[*websocket.Conn]bool)
	clientsMu sync.Mutex
)

func getLocalIP() string {
	addrs, _ := net.InterfaceAddrs()
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "127.0.0.1"
}

func handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer ws.Close()

	clientsMu.Lock()
	clients[ws] = true
	clientsMu.Unlock()

	fmt.Printf("\r\033[32m[+] Device Connected: %s\033[0m\n", ws.RemoteAddr())

	for {
		// 读取消息
		_, message, err := ws.ReadMessage()
		if err != nil {
			clientsMu.Lock()
			delete(clients, ws)
			clientsMu.Unlock()
			fmt.Printf("\r\033[31m[-] Disconnected: %s\033[0m\n", ws.RemoteAddr())
			break
		}

		// 广播给其他客户端
		go broadcast(ws, message)

		// 简单的性能监控 (解析 JSON 会略微消耗 CPU，生产环境建议直接转发 raw binary)
		var p Packet
		json.Unmarshal(message, &p)
		latency := time.Now().UnixMilli() - p.Timestamp
		fmt.Printf("\r\033[36m[Sync] Packet Size: %dKB | Latency: %dms \033[0m", len(message)/1024, latency)
	}
}

func broadcast(sender *websocket.Conn, message []byte) {
	clientsMu.Lock()
	defer clientsMu.Unlock()
	for client := range clients {
		if client != sender {
			err := client.WriteMessage(websocket.TextMessage, message)
			if err != nil {
				client.Close()
				delete(clients, client)
			}
		}
	}
}

func main() {
	port := "3000"
	ip := getLocalIP()

	http.HandleFunc("/ws", handleConnections)
	http.Handle("/", http.FileServer(http.Dir("./public")))

	fmt.Println("\033[1m\033[33m AirLink Core Service (Go Edition)\033[0m")
	fmt.Println("-------------------------------------------")
	fmt.Printf("Network Interface: \033[4mhttp://%s:%s\033[0m\n", ip, port)
	fmt.Println("Status: \033[32mActive & Listening\033[0m")
	fmt.Println("-------------------------------------------")

	log.Fatal(http.ListenAndServe("0.0.0.0:"+port, nil))
}
