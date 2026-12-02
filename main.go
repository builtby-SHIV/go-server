package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
)

func main() {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatalf("error in starting a tcp listener %v", err)
	}

	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Fatalf("error in listening to incoming message %v", err)
		}

		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	for {
		msg, err := reader.ReadString('\n')
		if err != nil {
			log.Printf("error in reading the incoming message %v\n", err)
			break
		}
	
		ackMsg := strings.ToUpper(strings.TrimSpace(msg))
		res := fmt.Sprintf("ACK: %s\n", ackMsg)
	
		_, err = conn.Write([]byte(res))
		if err != nil {
			log.Fatalf("error in reading the incoming message %v", err)
		}
	}
}