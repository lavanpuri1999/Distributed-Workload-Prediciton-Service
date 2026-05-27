package memListServer

import (
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/memListClient"
	"net"
)

func sendResponseBytes(conn *net.UDPConn, addr *net.UDPAddr, message []byte) {
	//_, err := conn.WriteToUDP([]byte("{server1_1210434803480}:{60},{server1_1210434803480}:{63}"), addr)
	// fmt.Printf("Sending response to client now %v \n", string(message))
	_, err := conn.WriteToUDP(message, addr)
	if err != nil {
		fmt.Printf("Couldn't send response %v", err)
	}
}

func MemListServer() {

	if utils.VMID == utils.IntroducerAddr { // is introducer
		fmt.Printf("I am the introducer\n")
		utils.MembershipList = initiateMembershipList()
		fmt.Println(utils.MembershipList)
	}

	s, err := net.ResolveUDPAddr("udp4", ":1234")
	if err != nil {
		fmt.Println(err)
		return
	}

	connection, err := net.ListenUDP("udp4", s)
	if err != nil {
		fmt.Println(err)
		return
	}

	defer connection.Close()

	for {
		clientMsgBytes := make([]byte, 4096)
		n, addr, err1 := connection.ReadFromUDP(clientMsgBytes)
		if err1 != nil {
			fmt.Printf("Some error reading client message %v", err1)
			continue
		}

		var response []byte

		msg := string(clientMsgBytes)
		RequestID := msg[0:1]
		if RequestID == utils.Join { //node reaches out to introducer for adding them to the group
			fmt.Printf("--------%v--------> Join Request by VM: %s \n", addr, string(clientMsgBytes[0:n]))
			utils.MembershipList = addMemberToList(string(clientMsgBytes), n)
			utils.UpdateSuccessors()
			response = utils.GetMembershipListBytes()
		} else if RequestID == utils.Ping {
			member := string(clientMsgBytes)[2:n]
			isNewMember := true
			for _, existingMember := range utils.MembershipList {
				if utils.AreEqualMembers(member, existingMember) {
					isNewMember = false
				}
			}

			if isNewMember {
				fmt.Println("New Member detected to be trasnmitted: ", member)
				utils.MembershipList = addMemberToList(string(clientMsgBytes), n)
				memListClient.RelayInfoToSuccessors()
				utils.UpdateSuccessors()
			}
			// fmt.Printf("--------%v--------> Ping by VM: %s \n", addr, string(clientMsgBytes[0:n]))
			response = []byte(utils.VMID + " --> ACK")
		} else if RequestID == utils.AddNodeToList {
			memberList := clientMsgBytes[2:n]
			if !utils.CheckIfSuccessor(memberList) && !utils.IsNodeAlreadyPresent(memberList) {
				utils.RegisterMembersFromResponse(memberList)
				fmt.Println("ADDED NEW NODE TO MY LIST", utils.MembershipList)
				memListClient.RelayInfoToSuccessors()
				utils.UpdateSuccessors()
			}
		} else if RequestID == utils.RemoveNodeUpdate {
			removedNode := string(clientMsgBytes[2:n])
			response = []byte(utils.VMID + " --> REMOVED, TY")
			if utils.IsMemberPresent(removedNode) {
				fmt.Println("\n I HAVE TO REMOVE THIS NODE: ", removedNode)
				memListClient.HandleNodeFailure(removedNode)
			}
		}

		go sendResponseBytes(connection, addr, response)
	}
}
