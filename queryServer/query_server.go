package main

import (
	"context"
	"fmt"
	"github.com/joho/godotenv"
	pb "gitlab.engr.illinois.edu/kk77/CS425-MP1/proto"
	"google.golang.org/grpc"
	"log"
	"net"
	"os"
)

const PORT = ":5001"

type LogServer struct {
	pb.UnimplementedLogServiceServer
}

// getVMId helper function to fetch VM ID from env file
func getVMId() string {
	err := godotenv.Load(".env")
	if err != nil {
		fmt.Println("Unable to load any .env file")
	}
	vmId := os.Getenv("VM_ID")
	log.Printf("VM ID: %s\n", vmId)
	return vmId
}

// QueryLogFiles Method which handles client side queries
func (s *LogServer) QueryLogFiles(ctx context.Context, input *pb.QueryInput) (*pb.QueryResult, error) {
	log.Printf("Searching query : %s\n", input.GetQuery())
	lines, count, err := scanLogs(input.GetQuery(), input.GetIsRegex())
	return &pb.QueryResult{LogLines: lines, Count: count, VmId: getVMId()}, err
}

func main() {
	lis, err := net.Listen("tcp", PORT)
	if err != nil {
		log.Fatalf("Failed to listen to port 5001: %v", err)
	}

	// Initiating Server
	grpcServer := grpc.NewServer()
	pb.RegisterLogServiceServer(grpcServer, &LogServer{}) // Binding Server with LogServer type
	fmt.Printf("Server listening at %v\n", lis.Addr())

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve %v", err)
	}
}
