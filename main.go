package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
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
	var(
		headers [][]string
		content string
	)
	
	for {
		requestData := decodeMsg(reader)
		if requestData == nil {
			break
		}
		if len(requestData) == 0 {
			continue
		}
		fmt.Printf("request data:%v\n", requestData)

		header := decodeMsg(reader)
		for len(header) != 0 {
			fmt.Printf("header:%v\n", header)
			headers = append(headers, header)
			header = decodeMsg(reader)
		}

		if requestData[0] == "POST" {
			lastHeader := headers[len(headers) - 1]
			fmt.Printf("last header:%v\n", lastHeader)
			contentLength := lastHeader[len(lastHeader) - 1]
			size, err := strconv.Atoi(contentLength)
			if err != nil {
				log.Fatal(err)
			}
			fmt.Printf("size:%v\n", size)
			frame := make([]byte, size)
			if _, err := io.ReadFull(reader, frame[:]); err != nil {
				log.Printf("error in reading the incoming message %v\n", err)
			}
			content = string(frame)
			fmt.Printf("content:%v\n", content)
		}
		
		ackMsg := strings.ToUpper(strings.TrimSpace(content))
		res := fmt.Sprintf("ACK: %s\n", ackMsg)
	
		_, err := conn.Write([]byte(res))
		if err != nil {
			log.Printf("error in writing to the incoming connection %v", err)
		}
	}
}

func decodeMsg(reader *bufio.Reader) []string {
	msg, err := reader.ReadBytes('\n')
	if err != nil {
		log.Printf("error in reading the incoming message %v\n", err)
		return nil
	} else {
		newMsg := strings.TrimRight(string(msg), "\r\n")
		data := strings.Fields(newMsg)
		return data
	}
}