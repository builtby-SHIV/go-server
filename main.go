package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"time"
)

const connLimit = 100

func main() {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatalf("error in starting a tcp listener %v", err)
	}

	defer listener.Close()

	sem := make(chan struct{}, connLimit)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Fatalf("error in listening to incoming message %v", err)
		}

		if len(sem) < 100 {
			sem <- struct{}{}
			go handleConn(conn, sem)
		} else {
			_, err := conn.Write([]byte("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"))
			conn.Close()
			fmt.Printf("-------------------------------------------------------------------------------------------------\n")
			fmt.Printf("connection rejected\n")
			fmt.Printf("-------------------------------------------------------------------------------------------------\n")
			if err != nil {
				log.Printf("error in writing to the incoming connection %v", err)
			}
		}
	}
}

func handleConn(conn net.Conn, sem chan struct{}) {
	defer func() {
		conn.Close()
		<-sem
	}()

	timeout := 500 * time.Millisecond

	reader := bufio.NewReader(conn)

	for {
		if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			log.Printf("error in setting read deadline: %v", err)
			break
		}
		requestData, err := decodeMsg(reader)
		if err != nil {
			if isReadTimeout(err) {
				sendReadTimedOut(conn)
			}
			break
		}
		if requestData == "" {
			continue
		}

		header, err := decodeMsg(reader)
		contentLength := ""
		for err == nil && header != "" {
			if strings.HasPrefix(strings.ToLower(header), "content-length:") {
				fields := strings.Fields(header)
				if len(fields) > 0 {
					contentLength = fields[len(fields)-1]
				}
			}
			header, err = decodeMsg(reader)
		}
		if err != nil {
			if isReadTimeout(err) {
				sendReadTimedOut(conn)
			}
			break
		}

		var content string
		if strings.Fields(requestData)[0] == "POST" {
			size, err := strconv.Atoi(contentLength)
			if err != nil {
				log.Fatal(err)
			}
			frame := make([]byte, size)
			if _, err := io.ReadFull(reader, frame[:]); err != nil {
				log.Printf("error in reading the body %v\n", err)
			}
			content = string(frame)
		}

		ackMsg := strings.ToUpper(strings.TrimSpace(content))
		res := fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s", len(ackMsg), ackMsg)

		_, err = conn.Write([]byte(res))
		if err != nil {
			log.Printf("error in acking the message %v", err)
			break
		}
	}
}

func isReadTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func sendReadTimedOut(conn net.Conn) {
	res := fmt.Sprintf(
		"HTTP/1.1 408 Request Timeout\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		len("read timed out"),
		"read timed out",
	)
	if _, err := conn.Write([]byte(res)); err != nil {
		log.Printf("error in acking the message: %v", err)
	}
	if err := conn.Close(); err != nil {
		log.Printf("error in closing the connection: %v", err)
	}
}

func decodeMsg(reader *bufio.Reader) (string, error) {
	msg, err := reader.ReadBytes('\n')
	if err != nil {
		log.Printf("error in reading the incoming message %v\n", err)
		return "", err
	}

	newMsg := strings.TrimRight(string(msg), "\r\n")
	return newMsg, nil
}
