package main

import (
	"bufio"
	"context"
	"fmt"
	pb "gitlab.engr.illinois.edu/kk77/CS425-MP1/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

// List of all VMs
const (
	PORT      = ":5001"
	localhost = "localhost" + PORT
	VM1       = "fa22-cs425-5901.cs.illinois.edu" + PORT
	VM2       = "fa22-cs425-5902.cs.illinois.edu" + PORT
	VM3       = "fa22-cs425-5903.cs.illinois.edu" + PORT
	VM4       = "fa22-cs425-5904.cs.illinois.edu" + PORT
	VM5       = "fa22-cs425-5905.cs.illinois.edu" + PORT
	VM6       = "fa22-cs425-5906.cs.illinois.edu" + PORT
	VM7       = "fa22-cs425-5907.cs.illinois.edu" + PORT
	VM8       = "fa22-cs425-5908.cs.illinois.edu" + PORT
	VM9       = "fa22-cs425-5909.cs.illinois.edu" + PORT
	VM10      = "fa22-cs425-5910.cs.illinois.edu" + PORT
)

// Waitgroup is used for waiting for all the goroutines to finish
var wg sync.WaitGroup

// QueryResponse Datatype for storing the response from the VM
type QueryResponse struct {
	*pb.QueryResult
	error
}

func displayVMError(address string, err error) string {
	return "Error from VM: " + address + ", Error: " + err.Error()
}

// Recovery function to handle any panics from failed goroutine during execution
func cleanup() {
	defer wg.Done()
	if r := recover(); r != nil {
		fmt.Println(r)
	}
}

func main() {
	query, isRegex := getInputArgs()
	vmList := []string{VM2, VM3, VM4, VM5, VM6, VM7, VM8, VM9, VM10}

	//Make a channel to store the results from the VMs with buffer size 100 to avoid blocking
	result := make(chan QueryResponse, 100)

	for _, vmAddress := range vmList {
		wg.Add(1) // Adding threads to wait group
		// Create a go routine for querying on the VM address
		go connectServers(query, vmAddress, result, isRegex)
	}

	wg.Wait() // Wait for all the go routines to finish

	close(result) // Initiate the close function to close result channel

	// Print output from collected results
	resultMap := make(map[string]int32)
	for item := range result {
		if item.error != nil {
			log.Printf("Possible error with regex %v", item.error)
		} else {
			resultMap[item.VmId] = item.Count
			printResult(item)
		}
	}
	printSummary(resultMap)

}

// connectServers synchronizes to send the queries to the VMs and fetches the response
func connectServers(query string, address string, result chan QueryResponse, isRegex bool) {
	defer cleanup() // Notify the wait group that this particular go routine is done, which is deferred at the end of this function
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
	defer cancel()

	conn, err := grpc.DialContext(ctx, address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		panic(displayVMError(address, err)) // Calling panic in case of any server connection error
	}
	defer conn.Close()

	c := pb.NewLogServiceClient(conn)
	maxSize := grpc.MaxCallRecvMsgSize(32 * 10e6)
	response, err := c.QueryLogFiles(ctx, &pb.QueryInput{Query: query, IsRegex: isRegex}, maxSize)

	if err != nil {
		panic(displayVMError(address, err)) // Calling panic in case of any server querying error ex. malformed regex
	}

	fmt.Printf("Finished Collecting response from VM: %s \n", address)
	result <- QueryResponse{response, err}
}

// getInputArgs gets the Query Inputs from the user and parses it
func getInputArgs() (string, bool) {
	fmt.Print("Enter query: ")
	reader := bufio.NewReader(os.Stdin)
	query, _ := reader.ReadString('\n')
	query = strings.TrimSuffix(query, "\n")

	fmt.Print("Is regex? (y/n): ")
	reader = bufio.NewReader(os.Stdin)
	input, _ := reader.ReadString('\n')
	input = strings.TrimSuffix(input, "\n")
	if input == "y" || input == "Y" || input == "yes" || input == "Yes" {
		return query, true
	} else {
		return query, false
	}
}

// printResult prints the result from the VM
func printResult(item QueryResponse) {
	count := item.Count
	vmID := item.VmId
	fmt.Printf("VM ID: %s, Count: %d \n", vmID, count)
	for _, line := range item.LogLines {
		fmt.Printf("Matching Lines: %s\n", line)
	}
	fmt.Printf("********** END of VM:%s RESULT **********\n", vmID)
}

// printSummary prints the summary of the result at the end after completion of all VM results
func printSummary(resultMap map[string]int32) {
	fmt.Println("********** SUMMARY **********")
	for key, value := range resultMap {
		fmt.Printf("VM ID: %s, Count: %d \n", key, value)
	}
	fmt.Println("********** END OF SUMMARY **********")
}
