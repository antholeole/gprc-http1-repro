package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"golang.stackrox.io/grpc-http1/client"
	grpchttp1server "golang.stackrox.io/grpc-http1/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/examples/features/proto/echo"
)

type echoService struct {
	echo.UnimplementedEchoServer
}

func (echoService) ServerStreamingEcho(in *echo.EchoRequest, stream grpc.ServerStreamingServer[echo.EchoResponse]) error {
	currentPing := 1

	for {
		fmt.Printf("sending %v\n", currentPing)
		if stream.Context().Err() != nil {
			fmt.Println("Client disconnected")
			return stream.Context().Err()
		}

		currentPing++

		if err := stream.Send(&echo.EchoResponse{
			Message: fmt.Sprintf("hello, %d", currentPing),
		}); err != nil {
			return fmt.Errorf("Failed to send ping: %v", err)
		}

		// 4. Sleep 1 second
		time.Sleep(1 * time.Second)
	}

}

func server() {

	grpcSrv := grpc.NewServer()

	echo.RegisterEchoServer(grpcSrv, echoService{})

	opts := []grpchttp1server.Option{grpchttp1server.PreferGRPCWeb(false)}
	downgradingSrv := &http.Server{}

	httpMux := http.NewServeMux()
	downgradingSrv.Handler = grpchttp1server.CreateDowngradingHandler(grpcSrv, httpMux, opts...)

	port := 8896
	lis, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		fmt.Printf("err listening to tcp port %d: %s\n", port, err)
	}

	err = downgradingSrv.Serve(lis)
	if err != nil {
		fmt.Printf("terminating grpc server: %s\n", err)
	}

}

func rclient() {
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}

	clientOpts := []client.ConnectOption{
		client.DialOpts(dialOpts...),
		client.UseWebSocket(true),
	}

	cc, err := client.ConnectViaProxy(context.Background(), "localhost:8896", nil, clientOpts...)
	if err != nil {
		fmt.Println("error building insecure client: %w", err)
	}

	c := echo.NewEchoClient(cc)

	s, err := c.ServerStreamingEcho(context.Background(), &echo.EchoRequest{})
	for {
		res, err := s.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Println("error receiving from stream")
		}

		fmt.Printf("Server Response: %s\n", res.Message)
	}

}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "server" {
		fmt.Println("server")
		server()
	} else {
		fmt.Println("cli")
		rclient()
	}

}
