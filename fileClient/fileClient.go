package fileClient

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	pb "gitlab.engr.illinois.edu/kk77/CS425-MP1/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const address = "localhost:5001"

func cleanup() {
	// fmt.Println("Reached cleanup")
	if r := recover(); r != nil {
		fmt.Println(r)
	}
}

func FileClient(wgo sync.WaitGroup) {
	defer wgo.Done()
	coordinator := ""

	trained := false

	for {
		reader := bufio.NewReader(os.Stdin)
		query, _ := reader.ReadString('\n')
		query = strings.TrimSuffix(query, "\n")
		fmt.Println("Query: " + query)
		queryArray := strings.Split(query, " ")

		if !utils.AreEqualMembers(coordinator, utils.GetCoordinator()) {
			// TODO: handle logic when coordinator changes
			coordinator = utils.GetCoordinator()
		}

		if queryArray[0] == utils.PUT {
			// Handling client side PUT logic
			start := time.Now()
			fmt.Printf("Inside PUT\n")
			localFileName := queryArray[1]
			requestedFileName := queryArray[2]
			conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				fmt.Printf("Cant hear you %v", err)
			}
			c := pb.NewFileServiceClient(conn)

			//ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
			response, err := c.RequestReplicaNodes(context.Background(), &pb.CreateReplicaRequest{Filename: requestedFileName})
			replicaAddresses := response.GetAddresses()
			versionedFileName := response.GetFilenameWithVersion()

			conn.Close()
			SendFiletoReplicas(replicaAddresses, localFileName, versionedFileName)
			elapsed := time.Since(start)
			fmt.Printf("INSERT/UPDATE took %s", elapsed)

		} else if queryArray[0] == utils.GET {
			// Handling client side GET logic
			start := time.Now()
			requestedGetFileName := queryArray[1]
			localFileName := queryArray[2]
			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			_, err := c.GetSDFSFile(context.Background(), &pb.GetSDFSFileRequest{RequestedFilename: requestedGetFileName, LocalFilename: localFileName, TargetAddress: utils.GetVMId()})
			conn.Close()
			if err != nil {
				fmt.Println(err.Error())
			}
			//fmt.Println(response.GetStatus())
			elapsed := time.Since(start)
			fmt.Printf("GET/READ took %s", elapsed)
		} else if queryArray[0] == utils.DELETE {
			requestedDeleteFileName := queryArray[1]
			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			response, err := c.DeleteFile(context.Background(), &pb.DeleteFileRequest{Filename: requestedDeleteFileName})
			conn.Close()
			if err == nil {
				fmt.Println("Sent request to DELETE file " + requestedDeleteFileName + " to coordinator")
			}
			fmt.Println(response.GetStatus())
		} else if queryArray[0] == utils.LS {
			requestedSdfsFileName := queryArray[1]
			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			response, err := c.GetReplicasWithFileName(context.Background(), &pb.GetReplicasWithFileNameRequest{Filename: requestedSdfsFileName})
			conn.Close()
			if err == nil {
				fmt.Println("\n \n <-------> VM File " + requestedSdfsFileName + " exists on the following VMs:" + strings.Join(response.GetAddresses(), ", ") + " <-------> \n \n")
			} else {
				fmt.Println("\n \n " + requestedSdfsFileName + ": " + err.Error() + " \n \n")
			}
		} else if queryArray[0] == utils.STORE {
			fileList := ListFilesInSDFS("../sdfs")
			if fileList != nil {
				fmt.Println("\n \n <-------> Files in this VM: " + strings.Join(fileList, ", ") + " <-------> \n \n")
			} else {
				fmt.Printf("\n \n No files in this VM \n \n")
			}
		} else if queryArray[0] == utils.GET_VERSIONS {
			start := time.Now()
			requestedSDFSFileName := queryArray[1]
			numVersions := queryArray[2]
			localFileName := queryArray[3]

			numVersionInt, err := strconv.Atoi(numVersions)
			if err != nil {
				fmt.Println("Invalid number of versions. Defaulting to 1")
				numVersionInt = 1
			}

			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			response, err := c.GetMultipleFileVersions(context.Background(), &pb.GetMultipleFileVersionsRequest{
				RequestedFilename: requestedSDFSFileName,
				NumVersions:       int32(numVersionInt),
				LocalFilename:     localFileName,
				TargetAddress:     utils.GetVMId(),
			})
			conn.Close()
			if err != nil {
				fmt.Println("Error getting last " + numVersions + " versions of " + requestedSDFSFileName + ": " + err.Error())
			}
			fmt.Printf("Response: %s", response.GetStatus())
			elapsed := time.Since(start)
			fmt.Printf("GET VERSIONS took %s", elapsed)
		} else if queryArray[0] == utils.LIST_MEM {
			fmt.Println("\n \n <-------> Membership List \n " + strings.Join(utils.MembershipList, ", ") + " \n <-------> \n \n")
		} else if queryArray[0] == utils.LIST_SELF {
			fmt.Println("\n \n <-------> Self VM ID: " + utils.FindVMId() + " <-------> \n \n")
		} else if queryArray[0] == utils.LEAVE {
			fmt.Printf("\n\n <-------> Leaving the group <-------> \n\n")
			os.Exit(0)
		} else if queryArray[0] == utils.SUCCESSORS {
			fmt.Println("\n \n <-------> Successors: ")
			fmt.Println(utils.SuccessorList, ", ")

			//  ***************************************** ML GRPC Client Side ************************************************* //

		} else if queryArray[0] == utils.TRAIN && !trained {
			if utils.AreEqualMembers(utils.GetVMId(), utils.GetCoordinator()) {
				// handle uploading test datasets
				MigrateDataToSDFS()
			}
			trained = true
		} else if queryArray[0] == utils.PREDICT {
			inceptionBatch := queryArray[1]
			resnetBatch := queryArray[2]
			var err error

			utils.INCEPTION_BATCH_SIZE, err = strconv.Atoi(inceptionBatch)
			if err != nil {
				fmt.Println("Invalid batch size. Defaulting to 10")
			}

			utils.RESNET_BATCH_SIZE, err = strconv.Atoi(resnetBatch)
			if err != nil {
				fmt.Println("Invalid batch size. Defaulting to 10")
			}

			fmt.Println("Sending JOB REQUEST to coordinator")

			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			_, err = c.SendJobInformationToCoordinator(context.Background(), &pb.SendJobInformationToCoordinatorRequest{
				Request: "Start Job",
			})
			err = conn.Close()

			fmt.Println("Sent JOB REQUEST to coordinator")

			if err != nil {
				fmt.Println("Error sending Job to coordinator: " + err.Error())
			}

		} else if queryArray[0] == utils.TESTING_STORE {
			// ../testingData
			fileList := ListFilesInSDFS("../testingData")
			if fileList != nil {
				fmt.Println("\n \n <-------> Files in this VM: " + strings.Join(fileList, ", ") + " <-------> \n \n")
			} else {
				fmt.Printf("\n \n No files in this VM \n \n")
			}
		} else if queryArray[0] == utils.RESNET_SPEEDS {
			fmt.Printf("\n\n %v \n\n", utils.ResnetQueryTimes)
		} else if queryArray[0] == utils.INCEPTION_SPEEDS {
			fmt.Printf("\n\n %v \n\n", utils.InceptionQueryTimes)
		} else if queryArray[0] == utils.VM_DIST {
			fmt.Printf("\n\n %q \n\n", utils.VMJobsMap)
		} else if queryArray[0] == utils.JOB_DIST {
			fmt.Printf("\n\n %q \n\n", utils.JobsMap)
		} else if queryArray[0] == utils.QUERY_RATE {
			fmt.Printf("\n %f \n", utils.InceptionQueryRates)
			fmt.Printf("\n %f \n", utils.ResnetQueryRates)
		} else if queryArray[0] == utils.RESULTS {
			fmt.Println("\n\n Receiving files from the SDFS \n\n")
			conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(coordinator), grpc.WithTransportCredentials(insecure.NewCredentials()))
			c := pb.NewFileServiceClient(conn)
			_, err := c.ReceiveFilesToFetchForResults(context.Background(), &pb.ReceiveFilesToFetchForResultsRequest{Request: "Please share results files", Address: utils.GetVMId()})
			err = conn.Close()
			if err != nil {
				fmt.Println("Error sending Prediction Results request to coordinator: " + err.Error())
			}
			fmt.Println("\n\n Received files from the SDFS \n\n")
			putResultsInOneFile()
		} else if queryArray[0] == utils.SPEEDSTATS {
			FetchJobSpeedStats()
		} else if queryArray[0] == utils.CURRENT_RATES {
			fmt.Printf("\n\n %f \n\n", utils.InceptionQueryRates[len(utils.InceptionQueryRates)-1])
			fmt.Printf("\n\n %f \n\n", utils.ResnetQueryRates[len(utils.ResnetQueryRates)-1])
		} else {
			fmt.Println("Invalid command. Please try again.")
		}
		//Flush queryArray
		queryArray = nil
	}

}

func UploadFileToServer(c pb.FileServiceClient, fileName string, versionedFileName string, ctx context.Context, err error, fromSdfsDir bool, saveToSdfsDir bool, saveToResults bool) {
	defer cleanup()

	var file *os.File
	// fmt.Println("Uploading file: " + fileName)
	fileLocation := fileName
	if fromSdfsDir {
		fileLocation = "../sdfs/" + fileName
	}

	file, err = os.Open(fileLocation)

	defer file.Close()
	if err != nil {
		fmt.Print(err)
	}

	stream, err := c.UploadFile(ctx, grpc.MaxCallSendMsgSize(32*10e9))
	if err != nil {
		fmt.Printf("Error while calling UploadFile RPC: %v", err)
		panic(err)
	}

	reader := bufio.NewReader(file)
	buffer := make([]byte, 1024*1024*100)

	for {
		n, err := reader.Read(buffer)
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Printf("Error while reading file: %v", err)
			break
		}
		request := &pb.UploadFileRequest{
			Filename:      versionedFileName,
			File:          buffer[:n],
			SaveToSDFS:    saveToSdfsDir,
			SaveToResults: saveToResults,
		}
		err = stream.Send(request)
		if err != nil {
			fmt.Printf("Error while sending data to server: %v", err)
			panic(err)
		}
	}

	_, err = stream.CloseAndRecv()
	if err == io.EOF {
		// log.Printf("Reached EOF. Data sent successfully")
	}

	// log.Printf("UploadFile %s Response: %s", res.GetFilename(), res.GetStatus())
}

func UploadMultipleFilesDataToClient(c pb.FileServiceClient, fileList []string, versionedFileName string, ctx context.Context, err error) {
	stream, err := c.UploadFile(ctx, grpc.MaxCallSendMsgSize(32*10e9))
	if err != nil {
		fmt.Printf("Error while calling UploadFile RPC: %v", err)
	}

	for _, fileName := range fileList {
		var file *os.File
		fmt.Println("Uploading file: " + fileName)
		fileLocation := "../sdfs/" + fileName

		file, err = os.Open(fileLocation)
		fmt.Println(file)
		defer file.Close()
		if err != nil {
			fmt.Print(err)
		}

		reader := bufio.NewReader(file)
		buffer := make([]byte, 1024*1024*100)

		for {
			n, err := reader.Read(buffer)
			if err == io.EOF {
				eofData := bytes.Buffer{}
				//eofBuffer := make([]byte, len([]byte("\n\n\n***EOVersion***\n\n\n")))
				//eofBuffer = append(eofBuffer, []byte("\n\n\n***EOVersion***\n\n\n")...)
				buffLen, err := eofData.Write([]byte("\n\n\n***EOVersion***\n\n\n"))

				request := &pb.UploadFileRequest{
					Filename:   versionedFileName,
					File:       eofData.Bytes()[:buffLen],
					SaveToSDFS: false,
				}
				err = stream.Send(request)
				if err != nil {
					fmt.Printf("Error while sending data to server: %v", err)
				}
				break
			}
			if err != nil {
				fmt.Printf("Error while reading file: %v", err)
				break
			}
			request := &pb.UploadFileRequest{
				Filename:   versionedFileName,
				File:       buffer[:n],
				SaveToSDFS: false,
			}
			err = stream.Send(request)
			if err != nil {
				fmt.Printf("Error while sending data to server: %v", err)
			}
		}
	}
	res, err := stream.CloseAndRecv()
	if err == io.EOF {
		log.Printf("Reached EOF. Data sent successfully")
	}
	log.Printf("UploadFile %s Response: %s", res.GetFilename(), res.GetStatus())
}

// SendFiletoReplicas Send the file to the received replica addresses with the versioned file name (received from coordinator)
func SendFiletoReplicas(replicaAddress []string, fileName string, versionedFileName string) {
	for _, replicaAddress := range replicaAddress {
		conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(replicaAddress), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("Cant hear you %v", err)
		}
		c := pb.NewFileServiceClient(conn)

		ctx, cancel := context.WithCancel(context.Background())
		UploadFileToServer(c, fileName, versionedFileName, ctx, err, false, true, false)

		conn.Close()
		cancel()
	}
}

// ListFilesInSDFS List all the files in the SDFS / passed in directory , "../testingData" / "../sdfs"
func ListFilesInSDFS(directory string) []string {
	dir, err := os.ReadDir(directory)
	if err != nil {
		fmt.Println(err)
		return nil
	}
	var fileNames []string

	for _, file := range dir {
		fileNames = append(fileNames, file.Name())
	}

	return fileNames
}

func GetUniqueFilesInVM() []string {
	fileList := ListFilesInSDFS("../sdfs")
	uniqueFileNames := make(map[string]int)

	for _, fileName := range fileList {
		sdfsFileName := utils.GetFileName(fileName) + "." + utils.GetFileExtension(fileName)
		if uniqueFileNames[sdfsFileName] == 0 {
			uniqueFileNames[sdfsFileName] = 1
		}
	}

	var uniqueFileNamesList []string
	for fileName := range uniqueFileNames {
		uniqueFileNamesList = append(uniqueFileNamesList, fileName)
	}
	return uniqueFileNamesList
}

// *********************** ML GRPC Client Functions *********************** //

func RunInceptionModel(filenames []string) []string {
	addr := "localhost:8080"
	timestamp := time.Now()
	conn, err := grpc.Dial(addr, grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		fmt.Println(err)
	}
	defer conn.Close()
	client := pb.NewClassifierServiceClient(conn)
	req := pb.Request{
		Filenames: filenames,
	}

	resp, err := client.GetInceptionPrediction(context.Background(), &req)
	if err != nil {
		fmt.Println(err)
	}
	elapsed := time.Since(timestamp)
	fmt.Println("Elapsed - inception:", elapsed)
	log.Printf("Predicted - inception: %v", resp.Results)
	return resp.Results
}

func RunResnetModel(filenames []string) []string {
	addr := "localhost:8080"
	timestamp := time.Now()
	conn, err := grpc.Dial(addr, grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		fmt.Println(err)
	}
	defer conn.Close()
	client := pb.NewClassifierServiceClient(conn)
	req := pb.Request{
		Filenames: filenames,
	}

	resp, err := client.GetResnetPrediction(context.Background(), &req)
	if err != nil {
		fmt.Println(err)
	}
	elapsed := time.Since(timestamp)
	fmt.Println("Elapsed - resnet:", elapsed)
	log.Printf("Predicted - resnet: %v", resp.Results)
	return resp.Results
}

// MigrateDataToSDFS Dumps data into sdfs folder
func MigrateDataToSDFS() {
	dir, err := os.ReadDir("../initialData")
	if err != nil {
		fmt.Println(err)
	}
	var files []string
	for _, file := range dir {
		fileName := file.Name()
		replicaAddrs := utils.GetReplicaTargets(fileName)
		sdfsFileName := utils.GetFileNameFromUnversionedFile(fileName) + "_v1." + utils.GetFileExtension(fileName)
		SendFiletoReplicas(replicaAddrs, "../initialData/"+fileName, sdfsFileName)
		utils.UpdateCoordinatorFileMap(fileName, replicaAddrs)
		files = append(files, fileName)
	}
	fmt.Println("Done migrating data to SDFS")
}

// ScheduleJobTasks Tell each of the VMs to get respective files in their testingData folder
func ScheduleJobTasks() {
	defer cleanup()
	var fileList []string

	for file, _ := range utils.CoordinatorFileMap {
		fileList = append(fileList, file)
	}

	var inceptionJobDistribution [][]string
	var resnetJobDistribution [][]string

	for i := 0; i < len(fileList); i += utils.INCEPTION_BATCH_SIZE {
		end := i + utils.INCEPTION_BATCH_SIZE
		if end > len(fileList) {
			end = len(fileList)
		}
		inceptionJobDistribution = append(inceptionJobDistribution, fileList[i:end])
	}

	for i := 0; i < len(fileList); i += utils.RESNET_BATCH_SIZE {
		end := i + utils.RESNET_BATCH_SIZE
		if end > len(fileList) {
			end = len(fileList)
		}
		resnetJobDistribution = append(resnetJobDistribution, fileList[i:end])
	}

	utils.TotalInceptionJobsList = inceptionJobDistribution
	utils.TotalResnetJobsList = resnetJobDistribution

	// Initialize both the models with Job Distribution
	utils.JobsMap[utils.INCEPTION] = inceptionJobDistribution
	utils.JobsMap[utils.RESNET] = resnetJobDistribution

	// Initialize both the jobs with 5 VMs each
	for i, member := range utils.MembershipList {
		if i < (len(utils.MembershipList) / 2) {
			utils.VMJobsMap[utils.INCEPTION] = append(utils.VMJobsMap[utils.INCEPTION], member)
		} else {
			utils.VMJobsMap[utils.RESNET] = append(utils.VMJobsMap[utils.RESNET], member)
		}
	}

	fmt.Println("\n \n Job Distribution: ", utils.JobsMap)
	fmt.Println("\n \n VM Distribution: ", utils.VMJobsMap)

	updatedInceptionDistribution := utils.JobsMap[utils.INCEPTION]
	for i, member := range utils.VMJobsMap[utils.INCEPTION] {
		conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(member), grpc.WithTransportCredentials(insecure.NewCredentials()))
		c := pb.NewFileServiceClient(conn)
		fmt.Println("\n\n Sending INCEPTION prediction for file to member: ", member, " \n\n ")
		vmAddresses := GetVMAddressesForReplica(utils.JobsMap[utils.INCEPTION][i])

		response, err := c.SendInceptionPredictionTask(context.Background(), &pb.SendPredictionTaskRequest{Filenames: utils.JobsMap[utils.INCEPTION][i], Addresses: vmAddresses})
		if err != nil {
			fmt.Println(err)
		}
		if len(updatedInceptionDistribution) > 1 {
			updatedInceptionDistribution = updatedInceptionDistribution[1:]
		}
		fmt.Println(response.GetStatus())
		conn.Close()
	}
	utils.JobsMap[utils.INCEPTION] = updatedInceptionDistribution

	updatedResnetDistribution := utils.JobsMap[utils.RESNET]
	for i, member := range utils.VMJobsMap[utils.RESNET] {
		conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(member), grpc.WithTransportCredentials(insecure.NewCredentials()))
		c := pb.NewFileServiceClient(conn)
		fmt.Println("\n\n Sending RESNET prediction for file ", fileList[i], "to member: ", member, " \n\n ")
		vmAddresses := GetVMAddressesForReplica(utils.JobsMap[utils.RESNET][i])

		response, err := c.SendResnetPredictionTask(context.Background(), &pb.SendPredictionTaskRequest{Filenames: utils.JobsMap[utils.RESNET][i], Addresses: vmAddresses})
		if err != nil {
			fmt.Println(err)
		}
		if len(updatedResnetDistribution) > 1 {
			updatedResnetDistribution = updatedResnetDistribution[1:]
		}
		fmt.Println(response.GetStatus())
		conn.Close()
	}
	utils.JobsMap[utils.RESNET] = updatedResnetDistribution

	SendInformationToBackUpCoordinator()

	go DoEvery(10*time.Second, DistributionAlgorithm)
}

func DistributionAlgorithm(t time.Time) {
	fmt.Printf("%v: Running Algo!\n", t)

	inceptionAvgSpeed := utils.CalculateAvgSpeed(utils.InceptionQueryTimes)
	resnetAvgSpeed := utils.CalculateAvgSpeed(utils.ResnetQueryTimes)

	inceptionQueryRate := float32(utils.INCEPTION_BATCH_SIZE*len(utils.VMJobsMap[utils.INCEPTION])) / inceptionAvgSpeed
	resnetQueryRate := float32(utils.RESNET_BATCH_SIZE*len(utils.VMJobsMap[utils.RESNET])) / resnetAvgSpeed
	fmt.Println("\n Inception Query Rate: ", inceptionQueryRate)
	fmt.Println("\n Resnet Query Rate: ", resnetQueryRate)
	utils.InceptionQueryRates = append(utils.InceptionQueryRates, inceptionQueryRate)
	utils.ResnetQueryRates = append(utils.ResnetQueryRates, resnetQueryRate)

	inceptionAvgSpeed = inceptionAvgSpeed / float32(utils.INCEPTION_BATCH_SIZE) // Can be undone if we want to use the average speed of the entire batch
	resnetAvgSpeed = resnetAvgSpeed / float32(utils.RESNET_BATCH_SIZE)          // Can be undone if we want to use the average speed of the entire batch

	inceptionVMpercentage := inceptionAvgSpeed / (inceptionAvgSpeed + resnetAvgSpeed)
	// resnetVMprecentage := 1 - inceptionVMpercentage

	inceptionVMCount := int((float32(len(utils.MembershipList)) * inceptionVMpercentage) + 0.5)
	// resnetVMCount := len(utils.MembershipList) - inceptionVMCount

	var newInceptionVMs []string
	var newResnetVMs []string
	for i := 0; i < len(utils.MembershipList); i++ {
		if i < inceptionVMCount {
			newInceptionVMs = append(newInceptionVMs, utils.MembershipList[i])
		} else {
			newResnetVMs = append(newResnetVMs, utils.MembershipList[i])
		}
	}
	utils.VMJobsMap[utils.INCEPTION] = newInceptionVMs
	utils.VMJobsMap[utils.RESNET] = newResnetVMs
}

func SendInformationToBackUpCoordinator() {
	conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(utils.GetBackupCoordinator()), grpc.WithTransportCredentials(insecure.NewCredentials()))
	c := pb.NewFileServiceClient(conn)

	_, err := c.SendDistributionInfoToBackupCoordinator(context.Background(), &pb.SendDistributionInfoToBackupCoordinatorRequest{
		InceptionVMs:           utils.VMJobsMap[utils.INCEPTION],
		ResnetVMs:              utils.VMJobsMap[utils.RESNET],
		InceptionJobs:          utils.PackList(utils.JobsMap[utils.INCEPTION]),
		ResnetJobs:             utils.PackList(utils.JobsMap[utils.RESNET]),
		TotalInceptionJobsList: utils.PackList(utils.TotalInceptionJobsList),
		TotalResnetJobsList:    utils.PackList(utils.TotalResnetJobsList),
		ResnetQueryRates:       utils.ResnetQueryRates,
		InceptionQueryRates:    utils.InceptionQueryTimes,
		ResnetQueryTimes:       utils.ResnetQueryTimes,
		InceptionQueryTimes:    utils.InceptionQueryTimes,
		InceptionBatchSize:     int32(utils.INCEPTION_BATCH_SIZE),
		ResnetBatchSize:        int32(utils.RESNET_BATCH_SIZE),
	})

	if err != nil {
		fmt.Println(err)
	}

	// fmt.Println(response.GetStatus())
	conn.Close()
}

func DoEvery(d time.Duration, f func(time.Time)) {
	for x := range time.Tick(d) {
		f(x)
	}
}

func GetVMAddressesForReplica(fileList []string) []string {
	var vmAddresses []string
	for _, file := range fileList {
		replicaAddressesWithFile := utils.CoordinatorFileMap[file]
		vmAddresses = append(vmAddresses, replicaAddressesWithFile[0])
	}
	return vmAddresses
}

func putResultsInOneFile() {
	dir, err := os.ReadDir("../results")
	if err != nil {
		fmt.Println(err)
	}

	inceptionNewFile, err := os.Create("INCEPTION|RESULTS.txt")
	resnetNewFile, err := os.Create("RESNET|RESULTS.txt")

	for _, file := range dir {
		currentFile, err := os.Open("../results/" + file.Name())
		if err != nil {
			fmt.Println("Could not open file: ", err)
			return
		}
		if strings.Contains(file.Name(), "INCEPTION") {
			_, err = io.Copy(inceptionNewFile, currentFile)
			if err != nil {
				fmt.Println(err)
			}
			_, err := inceptionNewFile.Write([]byte("\n"))
			if err != nil {
				fmt.Println(err)
			}
		}
		if strings.Contains(file.Name(), "RESNET") {
			_, err = io.Copy(resnetNewFile, currentFile)
			if err != nil {
				fmt.Println(err)
			}
			_, err := resnetNewFile.Write([]byte("\n"))
			if err != nil {
				fmt.Println(err)
			}
		}
		currentFile.Close()
	}

	inceptionNewFile.Close()
	resnetNewFile.Close()
}

type Person struct {
	name        string
	age         int
	city, phone string
}

func (p Person) SayHello() {
	fmt.Printf("Hi, I am %s, from %s\n", p.name, p.city)
}

func (p Person) GetDetails() {
	fmt.Printf("[Name: %s, Age: %d, City: %s, Phone: %s]\n", p.name, p.age, p.city, p.phone)
}

func FetchJobSpeedStats() {
	conn, _ := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(utils.GetCoordinator()), grpc.WithTransportCredentials(insecure.NewCredentials()))
	c := pb.NewFileServiceClient(conn)

	response, err := c.GetJobStatsFromCoordinator(context.Background(), &pb.GetJobStatsFromCoordinatorRequest{})
	inceptionAvg := response.GetInceptionAverage()
	inceptionMedian := response.GetInceptionMedian()
	inceptionStdDev := response.GetInceptionStandardDeviation()
	inceptionNinetyPercentile := response.GetInceptionNinetyPercentile()
	inceptionNinetyFivePercentile := response.GetInceptionNinetyFivePercentile()
	inceptionNinetyNinePercentile := response.GetInceptionNinetyNinePercentile()
	inceptionQueryCount := response.GetInceptionQueryCount()

	resnetAvg := response.GetResnetAverage()
	resnetMedian := response.GetResnetMedian()
	resnetStdDev := response.GetResnetStandardDeviation()
	resnetNinetyPercentile := response.GetResnetNinetyPercentile()
	resnetNinetyFivePercentile := response.GetResnetNinetyFivePercentile()
	resnetNinetyNinePercentile := response.GetResnetNinetyNinePercentile()
	resnetQueryCount := response.GetResnetQueryCount()
	conn.Close()

	fmt.Println("\n\nStatistics for Inception in the System:")
	fmt.Printf("\nAverage: %f\n Median: %f\n Standard Deviation: %f\n 90th Percentile: %f\n 95th Percentile: %f\n 99th Percentile: %f\n Inception Query Count: %d\n", inceptionAvg, inceptionMedian, inceptionStdDev, inceptionNinetyPercentile, inceptionNinetyFivePercentile, inceptionNinetyNinePercentile, inceptionQueryCount)
	fmt.Println("\n\nStatistics for Resnet in the System:")
	fmt.Printf("\nAverage: %f\n Median: %f\n Standard Deviation: %f\n 90th Percentile: %f\n 95th Percentile: %f\n 99th Percentile: %f\n Resnet Query Count: %d\n", resnetAvg, resnetMedian, resnetStdDev, resnetNinetyPercentile, resnetNinetyFivePercentile, resnetNinetyNinePercentile, resnetQueryCount)
	fmt.Println("**************************************************************************************************")

	if err != nil {
		fmt.Println(err)
	}

}
