// 简单 KV 客户端示例：连接 gRPC，执行 Put/Get/Delete，可选 Watch。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvv1 "grpc-raft/api/gen"
)

var (
	addr = flag.String("addr", "127.0.0.1:9000", "gRPC server address")
)

func main() {
	flag.Parse()
	conn, err := grpc.Dial(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial %s: %v (若为 Access is denied，请检查：1) server 是否已启动 2) Windows 防火墙是否放行本程序 3) 以管理员运行 CMD 再试)", *addr, err)
	}
	defer conn.Close()
	client := kvv1.NewKVClient(conn)
	ctx := context.Background()

	key := []byte("hello")
	value := []byte("world")

	// Put
	fmt.Println("Put hello=world")
	putResp, err := client.Put(ctx, &kvv1.PutRequest{Key: key, Value: value})
	if err != nil {
		log.Fatalf("Put: %v", err)
	}
	fmt.Printf("  Put response: ok=%v error=%q\n", putResp.Ok, putResp.Error)

	// Get
	fmt.Println("Get hello")
	getResp, err := client.Get(ctx, &kvv1.GetRequest{Key: key})
	if err != nil {
		log.Fatalf("Get: %v", err)
	}
	fmt.Printf("  Get response: found=%v value=%q\n", getResp.Found, string(getResp.Value))

	// Watch（后台收 5 秒事件）
	go func() {
		stream, err := client.Watch(ctx, &kvv1.WatchRequest{Key: key})
		if err != nil {
			log.Printf("Watch: %v", err)
			return
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				return
			}
			if ev.GetDeleted() {
				fmt.Printf("  Watch: key deleted\n")
			} else {
				fmt.Printf("  Watch: key=%q value=%q\n", string(ev.Key), string(ev.GetValue()))
			}
		}
	}()
	time.Sleep(500 * time.Millisecond)

	// 再 Put 一次，Watch 应收到
	_, _ = client.Put(ctx, &kvv1.PutRequest{Key: key, Value: []byte("raft")})
	time.Sleep(200 * time.Millisecond)

	// Delete
	fmt.Println("Delete hello")
	delResp, err := client.Delete(ctx, &kvv1.DeleteRequest{Key: key})
	if err != nil {
		log.Fatalf("Delete: %v", err)
	}
	fmt.Printf("  Delete response: ok=%v existed=%v\n", delResp.Ok, delResp.Existed)
	time.Sleep(500 * time.Millisecond)
}
