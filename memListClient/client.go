package memListClient

import (
	"bufio"
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/fileClient"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/replicationService"
	"net"
	"sync"
	"time"
)

var wg sync.WaitGroup

func cleanup() {
	defer wg.Done()
	if r := recover(); r != nil {
		fmt.Println(r)
	}
}

func MemListClient() {
	if utils.VMID != utils.IntroducerAddr {
		s, err := net.ResolveUDPAddr("udp4", utils.GetUDPMemberFromTimestampedMember(utils.IntroducerAddr))
		conn, err := net.DialUDP("udp4", nil, s)

		if err != nil {
			fmt.Println(err)
			return
		}
		join(conn)
	}
	utils.UpdateSuccessors()
	fmt.Println("Updated succesors after joining", utils.SuccessorList)
	pingServers()
}

func join(conn *net.UDPConn) {
	requestString := utils.Join + "|" + utils.VMID
	_, err := conn.Write([]byte(requestString))

	response := make([]byte, utils.ByteSize)
	n, _, err := conn.ReadFromUDP(response)

	utils.RegisterMembersFromResponse(response)
	conn.Close()
	// _, err1 := bufio.NewReader(conn).Read(response)
	if err == nil {
		fmt.Printf("Response from server: %s\n", string(response[0:n]))
	} else {
		fmt.Printf("Some error %v\n", err)
	}
}

func pingServers() {
	for {
		for member, failArray := range utils.LocalTimerList {
			// fmt.Println("Member: ", member, "FailArray: ", failArray)
			if len(failArray) >= 3 {
				fmt.Println("\n \n I HAVE DECIDED TO REMOVE THIS MEMBER: " + member + "\n \n")
				HandleNodeFailure(member)
			}
		}
		for server, isPresent := range utils.SuccessorList {
			if isPresent {
				wg.Add(1)
				go ping(server)
			}
		}
		wg.Wait()
		time.Sleep(time.Second * 2)
	}
}

func ping(server string) {
	defer wg.Done()
	fmt.Println("Pinging server: ", utils.GetUDPMemberFromTimestampedMember(server))
	udpConn, err := net.Dial("udp", utils.GetUDPMemberFromTimestampedMember(server))
	defer udpConn.Close()
	if err != nil {
		utils.LocalTimerList[server] = append(utils.LocalTimerList[server], "F")
		fmt.Println("Connection dialed error", server, utils.GetUDPMemberFromTimestampedMember(server))
		fmt.Println(err)
	} else {
		// Find current K successors/servers to ping
		requestString := utils.Ping + "|" + utils.VMID
		_, err1 := udpConn.Write([]byte(requestString))

		response := make([]byte, utils.ByteSize)
		_, err2 := bufio.NewReader(udpConn).Read(response)

		//if err1 != nil || err2 != nil {
		//	handleNodeFailure(server)
		//}
		if err1 == nil && err2 == nil {
			//if len(string(response)) > 0 {
			//	fmt.Printf("Response from VM: %s\n", string(response[0:n]))
			//} else {
			//	fmt.Printf("Response is empty %s\n", string(response[0:n]))
			//}
			// diff := time.Now().Sub(utils.LocalTimerList[server])
			// fmt.Printf("Difference for server- %s, DIFF- %s", server, diff)
			utils.LocalTimerList[server] = []string{}
		} else {
			utils.NonCoordinatorFailure = time.Now()
			utils.NonCoordinatorFailureTime = true
			fmt.Println("\n\nTIME CURRENTLY")
			fmt.Println(utils.NonCoordinatorFailure.UnixMilli())
			fmt.Println("\n\n")
			utils.LocalTimerList[server] = append(utils.LocalTimerList[server], "F")
			fmt.Println("Another try for suspecting VM", server)
		}
	}
}

func RelayInfoToSuccessors() {
	for server, isPresent := range utils.SuccessorList {
		if isPresent {
			go addNewFoundNode(server)
		}
	}
}

func addNewFoundNode(server string) {
	fmt.Println("Adding new found node to server: ", utils.GetUDPMemberFromTimestampedMember(server))
	udpConn, err := net.Dial("udp", utils.GetUDPMemberFromTimestampedMember(server))
	if err != nil {
		fmt.Println("Connection dialed error", server)
		fmt.Println(err)
	}
	fmt.Println("Sending New Node info to : ", server)
	requestBytes := []byte(utils.AddNodeToList + "|")
	requestBytes = append(requestBytes, utils.GetMembershipListBytes()...)
	_, err1 := udpConn.Write(requestBytes)

	response := make([]byte, utils.ByteSize)
	_, err2 := bufio.NewReader(udpConn).Read(response)
	if err1 != nil {
		fmt.Printf("Some error from server %v\n", err1)
	}
	if err2 != nil {
		fmt.Println("Read error")
		fmt.Println(err2)
	}
	defer udpConn.Close()
}

func HandleNodeFailure(removedServer string) {
	// TODO: Add file replication logic here, if this node is the leader
	current := time.Now()
	oldCoordinator := utils.GetCoordinator()
	utils.RemoveFaultyNode(removedServer)
	fmt.Println("\n\nTIME at removing node")
	fmt.Println(time.Now().UnixMilli())
	fmt.Println("\n\n")
	if utils.AreEqualMembers(oldCoordinator, removedServer) && utils.AreEqualMembers(utils.VMID, utils.GetCoordinator()) {
		utils.FailureTime = time.Now()
		fmt.Println("\n\nTIME at becoming coordinator after failure")
		fmt.Println(utils.FailureTime.UnixMilli())
		fmt.Println("\n\n")
		utils.HasFailed = true
	}

	// Calling File replication after updating memList
	// COORDINATOR CHECK

	if utils.AreEqualMembers(utils.VMID, utils.GetCoordinator()) {
		start := time.Now()
		replicationService.ReplicateFiles(removedServer)

		fmt.Printf("ENDING REPLICATION: %s\n")
		elapsed := time.Since(start)

		fmt.Printf("REPLICATION TIME: %s\n", elapsed)
		delayTime := time.Since(current)
		fmt.Println("\n\n  Time taken to resume normal operation after non-coordinator failure ", delayTime)
		fmt.Println("\n\n")
	}

	if utils.AreEqualMembers(oldCoordinator, removedServer) && utils.AreEqualMembers(utils.VMID, utils.GetCoordinator()) {
		replicationService.GetSDFSInformation()
		delayTime := time.Since(current)
		go fileClient.DoEvery(10*time.Second, fileClient.DistributionAlgorithm)
		fmt.Println("\n\n  Time taken to resume normal operation after coordinator failure ", delayTime)
		fmt.Println("\n\n")
	}

	utils.UpdateSuccessors()
	fmt.Println("Updated successors after removing node", utils.SuccessorList)
	for server, isPresent := range utils.SuccessorList {
		if isPresent {
			go removeNode(server, removedServer)
		}
	}
}

func removeNode(server string, removedServer string) {
	fmt.Println("Removing node from server: ", utils.GetUDPMemberFromTimestampedMember(server))
	udpConn, err := net.Dial("udp", utils.GetUDPMemberFromTimestampedMember(server))
	defer udpConn.Close()

	if err != nil {
		fmt.Println("Connection dialed error", server)
		fmt.Println(err)
	}

	requestBytes := []byte(utils.RemoveNodeUpdate + "|" + removedServer)

	_, err1 := udpConn.Write(requestBytes)

	response := make([]byte, utils.ByteSize)
	_, err2 := bufio.NewReader(udpConn).Read(response)
	if err1 != nil {
		fmt.Printf("Some error from server %v\n", err1)
	}
	if err2 != nil {
		fmt.Println("Read error")
		fmt.Println(err2)
	}
}
