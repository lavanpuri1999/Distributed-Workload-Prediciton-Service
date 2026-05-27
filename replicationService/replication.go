package replicationService

import (
	"context"
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	pb "gitlab.engr.illinois.edu/kk77/CS425-MP1/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

//Replication.go
// If it is not in the map for the file, and in the memList then you need to send the all versions of file for replication.
// If it is not in the map for the file, and not in the memList then ignore/pass
// for each file, we will calc the hash of the file and recalculate the replicaAddresses.
//		- Find the difference of the recalculated replicaAddresses and existing replicas for the file and
//		- Send the file only to them
//      Need to create

func cleanup() {
	if r := recover(); r != nil {
		fmt.Println(r)
	}
}

func ReplicateFiles(failedServer string) {
	files := utils.GetFileNamesFromVM(failedServer)

	for _, file := range files {
		// finding nodes which have the file already
		currentReplicas := utils.CoordinatorFileMap[file]
		replicaAddresses := utils.GetReplicaTargets(file)
		// fmt.Println("Replica Addresses for file", file, "are", replicaAddresses)
		// fmt.Println("Current replicas for file", file, "are", currentReplicas)
		// fmt.Println("Source Replica for file", file, "is", sourceReplicaAddress)
		for _, replicaAddress := range replicaAddresses {
			var res *pb.SendFileToReplicaResponse
			res = nil
			for _, sourceReplicaAddress := range currentReplicas {
				if !utils.Contains(replicaAddress, currentReplicas) {
					// fmt.Println("Replicating file: ", file, " to ", replicaAddress)
					res = AddFilesToReplica(file, replicaAddress, sourceReplicaAddress)
					if res != nil {
						break
					}
				}
			}
		}
		utils.CoordinatorFileMap[file] = replicaAddresses
		// fmt.Printf(" \n New File Locations %v\n", utils.CoordinatorFileMap[file])
	}
	// fmt.Printf("\n Final File Coordinator Map %v\n", utils.CoordinatorFileMap)
}

func getActiveReplicaWithFile(file string, VMToIgnore string) string {
	sourceReplica := ""
	for _, replicaAddress := range utils.CoordinatorFileMap[file] {
		//fmt.Println("Checking replicaAddress", replicaAddress)
		if !utils.AreEqualMembers(replicaAddress, VMToIgnore) && utils.IsMemberPresent(replicaAddress) {
			// Returns the first replica that is active, isn't the failedServer and has the file
			return replicaAddress
		}
	}
	return sourceReplica
}

func AddFilesToReplica(file string, targetReplicaAddress string, sourceReplicaAddress string) *pb.SendFileToReplicaResponse {

	conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(sourceReplicaAddress), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Can't talk to sourceReplicaAddr %v", err)
	}
	c := pb.NewFileServiceClient(conn)
	// fmt.Println("Sending file", file, "from", sourceReplicaAddress)
	response, err := c.SendFileToReplica(context.Background(), &pb.SendFileToReplicaRequest{Filename: file, TargetAddress: targetReplicaAddress})
	// fmt.Println(response, err)
	// fmt.Println("Response from SendFileToReplica", response)
	conn.Close()
	return response
}

func GetSDFSInformation() {
	defer cleanup()
	for _, member := range utils.MembershipList {
		conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(member), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("Can't talk to member %v", err)
		}
		c := pb.NewFileServiceClient(conn)
		response, err := c.GetFileInformationFromMembers(context.Background(), &pb.GetFileInformationFromMembersRequest{RequestString: "GetFileInformationFromMembers"})
		fileList := response.GetFiles()
		vmId := response.GetVmId()

		for _, file := range fileList {
			utils.CoordinatorFileMap[file] = append(utils.CoordinatorFileMap[file], vmId)
		}

		conn.Close()
	}

	for file, currentReplicas := range utils.CoordinatorFileMap {
		if len(currentReplicas) < 4 {
			replicaAddresses := utils.GetReplicaTargets(file)
			//fmt.Println("Replica Addresses for file", file, "are", replicaAddresses)
			//fmt.Println("Current replicas for file", file, "are", currentReplicas)
			// fmt.Println("Source Replica for file", file, "is", sourceReplicaAddress)
			for _, replicaAddress := range replicaAddresses {
				var res *pb.SendFileToReplicaResponse
				res = nil
				for _, sourceReplicaAddress := range currentReplicas {
					if !utils.Contains(replicaAddress, currentReplicas) {
						// fmt.Println("Replicating file: ", file, " to ", replicaAddress)
						res = AddFilesToReplica(file, replicaAddress, sourceReplicaAddress)
						if res != nil {
							break
						}
					}
				}
			}
			utils.CoordinatorFileMap[file] = replicaAddresses
		}
	}
	// fmt.Printf(" \n New File Locations %v\n", utils.CoordinatorFileMap)
}
