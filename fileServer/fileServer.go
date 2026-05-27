package fileServer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/fileClient"
	pb "gitlab.engr.illinois.edu/kk77/CS425-MP1/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"io"
	"log"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	port = ":5001"
)

type FileGrpcServer struct {
	pb.UnimplementedFileServiceServer
}

func cleanup() {
	// fmt.Println("Reached cleanup")
	if r := recover(); r != nil {
		fmt.Println(r)
	}
}

func FileServer() {
	lis, err := net.Listen("tcp", port)
	if err != nil {
		fmt.Printf("Failed to listen to port 5001: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(32 * 10e9))
	pb.RegisterFileServiceServer(grpcServer, &FileGrpcServer{})
	fmt.Printf("Server listening at %v\n", lis.Addr())

	if err := grpcServer.Serve(lis); err != nil {
		fmt.Printf("Failed to serve %v", err)
	}
}

func (s *FileGrpcServer) UploadFile(stream pb.FileService_UploadFileServer) error {
	defer cleanup()
	fileData := bytes.Buffer{}
	var fileName string
	// log.Printf("Starting to download from client: \n")
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			// log.Printf("no more data from client")
			break
		}
		if err != nil {
			log.Printf("Error while reading client stream: %v", err)
			panic(err)
		}

		chunk := req.GetFile()
		fileName = req.GetFilename()
		saveToSDFS := req.GetSaveToSDFS()
		saveToResults := req.GetSaveToResults()

		_, err = fileData.Write(chunk)

		if saveToSDFS {
			fileName = "../sdfs/" + fileName
		} else if saveToResults {
			fileName = "../results/" + fileName
		} else {
			fileName = "../testingData/" + fileName
		}

		err = os.WriteFile(fileName, fileData.Bytes(), 0600)
		if err != nil {
			fmt.Printf("Error %s", err)
			panic(err)
		}
	}
	response := &pb.UploadFileResponse{
		Filename: fileName,
		Status:   "Success",
	}

	err := stream.SendAndClose(response)
	if err != nil {
		fmt.Printf("Error while sending response to client: %v", err)
	}

	return nil
}

// RequestReplicaNodes Compute the VM addresses which are supposed to have the file requested to PUT by client
func (s *FileGrpcServer) RequestReplicaNodes(ctx context.Context, input *pb.CreateReplicaRequest) (*pb.CreateReplicaResponse, error) {

	fileName := input.GetFilename()
	replicaAddrs := utils.GetReplicaTargets(fileName)
	// print("*****************Starting getLatestFileVersion**************")
	correctFileName := getLatestFileVersion(fileName)
	utils.UpdateCoordinatorFileMap(fileName, replicaAddrs)
	// fmt.Println(utils.CoordinatorFileMap, "**************UPDATED FILE MAP**************")
	//replicaAddrs = []string{"vm-1:5001", "vm-2:5001", "vm-3:5001"}
	// fmt.Println("Replica addrs: ", replicaAddrs)
	return &pb.CreateReplicaResponse{
		FilenameWithVersion: correctFileName,
		Addresses:           replicaAddrs,
	}, nil
}

func (s *FileGrpcServer) GetLatestFileVersion(ctx context.Context, input *pb.GetLatestFileVersionRequest) (*pb.GetLatestFileVersionResponse, error) {
	fileName := input.GetFilename()

	newFileName := utils.GetFileNameFromUnversionedFile(fileName)
	newFileExtension := utils.GetFileExtension(fileName)

	maxVer := getLatestVersion(newFileName, newFileExtension)

	return &pb.GetLatestFileVersionResponse{
		FilenameWithVersion: newFileName + "_v" + strconv.Itoa(maxVer+1) + "." + newFileExtension,
	}, nil
}

func getLatestVersion(newFileName string, newFileExtension string) int {
	dir, err := os.ReadDir("../sdfs")
	if err != nil {
		fmt.Println(err)
		return 0
	}

	maxVer := 0

	for _, file := range dir {

		existingFileName := utils.GetFileName(file.Name())
		existingFileExtension := utils.GetFileExtension(file.Name())
		// fmt.Println(maxVer, "<--maxVer------fileVer-->", utils.GetFileVersion(file.Name()))
		if existingFileName == newFileName && existingFileExtension == newFileExtension {
			// fmt.Println(maxVer, "<--maxVer------fileVer-->", utils.GetFileVersion(file.Name()))
			if maxVer < utils.GetFileVersion(file.Name()) {
				maxVer = utils.GetFileVersion(file.Name())
			}
		}
	}
	return maxVer
}

func (s FileGrpcServer) SendFileToReplica(ctx context.Context, input *pb.SendFileToReplicaRequest) (*pb.SendFileToReplicaResponse, error) {
	inputFileName := input.GetFilename()
	dir, err := os.ReadDir("../sdfs")
	if err != nil {
		fmt.Printf("Error %s", err)
		return nil, err
	}
	for _, file := range dir {
		fileName := utils.GetFileName(file.Name())
		fileExtension := utils.GetFileExtension(file.Name())
		targetFileName := utils.GetFileNameFromUnversionedFile(inputFileName)
		targetFileExtension := utils.GetFileExtension(inputFileName)
		// fmt.Println("fileName: ", fileName, "fileExtension: ", fileExtension, "targetFileName: ", targetFileName, "targetFileExtension: ", targetFileExtension)
		if fileName == targetFileName && fileExtension == targetFileExtension {
			//fileData, err := os.ReadFile("../sdfs/" + file.Name())
			// Stream all the file versions to the replica inside the sdfs folder here
			newReplicaAddress := utils.GetGRPCMemberFromTimestampedMember(input.GetTargetAddress())
			conn, err := grpc.Dial(newReplicaAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				fmt.Printf("Cant hear you %v", err)
				return nil, err
			}
			c := pb.NewFileServiceClient(conn)
			// fmt.Println(file.Name(), "**************FILE NAME**************")
			ctx, cancel := context.WithCancel(context.Background())
			fileClient.UploadFileToServer(c, file.Name(), file.Name(), ctx, err, true, true, false)
			// fmt.Printf("Streamed file %s to replica %s", file.Name(), input.GetTargetAddress())

			conn.Close()
			cancel()
		}
	}
	return &pb.SendFileToReplicaResponse{Status: "success"}, nil
}

func getLatestFileVersion(fileName string) string {
	var sdfsFileName string
	if val, ok := utils.CoordinatorFileMap[fileName]; ok {
		fileCheckUpNode := val[0]
		fmt.Println(fileCheckUpNode, val, val[0])
		fmt.Println(utils.GetGRPCMemberFromTimestampedMember(fileCheckUpNode), "-------------Address---------")
		conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(fileCheckUpNode), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		if err != nil {
			fmt.Printf("Unable to connect for file version check up %v", err)
		}
		c := pb.NewFileServiceClient(conn)

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		response, err := c.GetLatestFileVersion(ctx, &pb.GetLatestFileVersionRequest{Filename: fileName})
		sdfsFileName = response.GetFilenameWithVersion()
		fmt.Println("SDFS file name: ", sdfsFileName)
		cancel()
		conn.Close()
	} else {
		sdfsFileName = utils.GetFileNameFromUnversionedFile(fileName) + "_v1." + utils.GetFileExtension(fileName)
	}
	return sdfsFileName
}

// GetSDFSFile Relays the request File details to the correct VM replica that has the file
func (s *FileGrpcServer) GetSDFSFile(ctx context.Context, input *pb.GetSDFSFileRequest) (*pb.GetSDFSFileResponse, error) {
	requestedFileName := input.GetRequestedFilename()
	localFileName := input.GetLocalFilename()
	targetVMAddress := input.GetTargetAddress()
	fmt.Printf("Coordinator file map during gettttt: %v", utils.CoordinatorFileMap)
	if replicaAddressesWithFile, ok := utils.CoordinatorFileMap[requestedFileName]; ok {
		replicaAddress := replicaAddressesWithFile[0]

		fmt.Println("Replica address: ", replicaAddress)
		conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(replicaAddress), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		if err != nil {
			fmt.Printf("Unable to connect for sending GET file request to replica VM%v", err)
		}
		c := pb.NewFileServiceClient(conn)

		response, err := c.SendGetRequestToReplica(ctx, &pb.SendGetRequestToReplicaRequest{RequestedFilename: requestedFileName, LocalFilename: localFileName, TargetAddress: targetVMAddress, SaveToResults: false})
		conn.Close()
		if err != nil {
			fmt.Println("Error in sending GET request to replica VM", err)
			return &pb.GetSDFSFileResponse{
				Status: "Failure",
			}, err
		}

		return &pb.GetSDFSFileResponse{
			Status: response.GetStatus(),
		}, nil

	} else {
		fmt.Println("File not found in any replica VM")
		return &pb.GetSDFSFileResponse{
			Status: "File does not exist",
		}, errors.New("File does not exist")
	}
}

func (s *FileGrpcServer) SendGetRequestToReplica(ctx context.Context, input *pb.SendGetRequestToReplicaRequest) (*pb.SendGetRequestToReplicaResponse, error) {
	requestedFileName := input.GetRequestedFilename()
	localFileName := input.GetLocalFilename()
	targetVMAddress := input.GetTargetAddress()
	saveToResults := input.GetSaveToResults()

	newFileName := utils.GetFileNameFromUnversionedFile(requestedFileName)
	newFileExtension := utils.GetFileExtension(requestedFileName)

	maxVer := getLatestVersion(newFileName, newFileExtension)
	latestVersionedFileName := newFileName + "_v" + strconv.Itoa(maxVer) + "." + newFileExtension
	//fmt.Println("Latest versioned file name: ", latestVersionedFileName)

	conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(targetVMAddress), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Cant hear you %v", err)
		return &pb.SendGetRequestToReplicaResponse{
			Status: "Failure",
		}, err
	}
	c := pb.NewFileServiceClient(conn)

	ctx, cancel := context.WithCancel(context.Background())
	fileClient.UploadFileToServer(c, latestVersionedFileName, localFileName, ctx, err, true, false, saveToResults)

	conn.Close()
	cancel()
	return &pb.SendGetRequestToReplicaResponse{
		Status: "File sent",
	}, nil
}

func (s *FileGrpcServer) DeleteFile(ctx context.Context, input *pb.DeleteFileRequest) (*pb.DeleteFileResponse, error) {
	requestedDeleteFileName := input.GetFilename()
	responseMsg := "File deleted successfully"

	if replicaAddresses, ok := utils.CoordinatorFileMap[requestedDeleteFileName]; ok {
		for _, replicaAddress := range replicaAddresses {
			conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(replicaAddress), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
			if err != nil {
				fmt.Printf("Unable to connect for sending DELETE file request to replica VM%v", err)
			}
			c := pb.NewFileServiceClient(conn)

			response, err := c.SendDeleteRequestToReplica(ctx, &pb.SendDeleteRequestToReplicaRequest{Filename: requestedDeleteFileName})
			conn.Close()
			if err != nil {
				fmt.Println("Error in sending DELETE request to replica VM", err)
				return &pb.DeleteFileResponse{
					Status: "Failure",
				}, err
			}

			if response.GetStatus() == "Failure" {
				return &pb.DeleteFileResponse{
					Status: "Failure",
				}, err
			}
		}
		fmt.Printf("*****BEFORE****** %s", utils.CoordinatorFileMap)
		delete(utils.CoordinatorFileMap, requestedDeleteFileName)
		fmt.Printf("*****AFTER****** %s", utils.CoordinatorFileMap)
	} else {
		responseMsg = "File not found"
	}
	return &pb.DeleteFileResponse{
		Status: responseMsg,
	}, nil
}

func (s *FileGrpcServer) SendDeleteRequestToReplica(ctx context.Context, input *pb.SendDeleteRequestToReplicaRequest) (*pb.SendDeleteRequestToReplicaResponse, error) {
	requestedFileName := input.GetFilename()

	deleteFileName := utils.GetFileNameFromUnversionedFile(requestedFileName)
	deleteFileExtension := utils.GetFileExtension(requestedFileName)

	dir, err := os.ReadDir("../sdfs")

	for _, file := range dir {
		existingFileName := utils.GetFileName(file.Name())
		existingFileExtension := utils.GetFileExtension(file.Name())

		if existingFileName == deleteFileName && existingFileExtension == deleteFileExtension {
			err = os.Remove("../sdfs/" + file.Name())
			if err != nil {
				fmt.Println("Error deleting file", err)
				return &pb.SendDeleteRequestToReplicaResponse{
					Status: "Failure",
				}, err
			}
		}
	}

	if err != nil {
		fmt.Println("Error in deleting file", err)
		return &pb.SendDeleteRequestToReplicaResponse{
			Status: "Failure",
		}, err
	}

	return &pb.SendDeleteRequestToReplicaResponse{
		Status: "File deleted",
	}, nil
}

func (s *FileGrpcServer) GetReplicasWithFileName(ctx context.Context, input *pb.GetReplicasWithFileNameRequest) (*pb.GetReplicasWithFileNameResponse, error) {
	requestedSDFSFileName := input.GetFilename()
	if replicaAddresses, ok := utils.CoordinatorFileMap[requestedSDFSFileName]; ok {
		return &pb.GetReplicasWithFileNameResponse{
			Addresses: replicaAddresses,
		}, nil
	} else {
		return &pb.GetReplicasWithFileNameResponse{
			Addresses: nil,
		}, errors.New("File not found")
	}
}

func (s FileGrpcServer) GetMultipleFileVersions(ctx context.Context, input *pb.GetMultipleFileVersionsRequest) (*pb.GetMultipleFileVersionsResponse, error) {
	requestedSDFSFileName := input.GetRequestedFilename()
	localFileName := input.GetLocalFilename()
	targetVMAddress := input.GetTargetAddress()
	numVersions := input.GetNumVersions()

	firstReplicaAddress := utils.CoordinatorFileMap[requestedSDFSFileName][0]
	conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(firstReplicaAddress), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Error connecting to the replica for getting last file versions %v", err)
		return &pb.GetMultipleFileVersionsResponse{
			Status: "Failure",
		}, err
	}
	c := pb.NewFileServiceClient(conn)
	response, err := c.SendGetMultipleFileVersionsRequestToReplica(ctx, &pb.SendGetMultipleFileVersionsRequestToReplicaRequest{
		RequestedFilename: requestedSDFSFileName,
		LocalFilename:     localFileName,
		TargetAddress:     targetVMAddress,
		NumVersions:       numVersions,
	})
	conn.Close()
	if err != nil {
		fmt.Println("Error in sending GET request to replica VM", err)
		return &pb.GetMultipleFileVersionsResponse{
			Status: "Failure",
		}, err
	}
	return &pb.GetMultipleFileVersionsResponse{
		Status: response.GetStatus(),
	}, err
}

func (s *FileGrpcServer) SendGetMultipleFileVersionsRequestToReplica(ctx context.Context, input *pb.SendGetMultipleFileVersionsRequestToReplicaRequest) (*pb.SendGetMultipleFileVersionsRequestToReplicaResponse, error) {
	requestedSDFSFileName := input.GetRequestedFilename()
	localFileName := input.GetLocalFilename()
	targetVMAddress := input.GetTargetAddress()
	numVersions := int(input.GetNumVersions())

	// Get all the versions of the file
	dir, err := os.ReadDir("../sdfs")
	if err != nil {
		fmt.Println("Error in reading directory", err)
		return &pb.SendGetMultipleFileVersionsRequestToReplicaResponse{
			Status: "Failure",
		}, err
	}

	var fileVersions []string
	SDFSFileName := utils.GetFileNameFromUnversionedFile(requestedSDFSFileName)
	SDFSFileExtension := utils.GetFileExtension(requestedSDFSFileName)

	for _, file := range dir {
		fileName := utils.GetFileName(file.Name())
		fileExtension := utils.GetFileExtension(file.Name())
		if fileName == SDFSFileName && fileExtension == SDFSFileExtension {
			fileVersions = append(fileVersions, file.Name())
		}
	}

	// Sort the file versions in descending order
	sort.Slice(fileVersions, func(i, j int) bool {
		return fileVersions[i] > fileVersions[j]
	})

	// Send the last numVersions to the target VM

	conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(targetVMAddress), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Error connecting to the target VM for sending last file versions %v", err)
		return &pb.SendGetMultipleFileVersionsRequestToReplicaResponse{
			Status: "Failure",
		}, err
	}
	sliceLength := numVersions
	if numVersions > len(fileVersions) {
		sliceLength = len(fileVersions)
	}
	c := pb.NewFileServiceClient(conn)
	fileClient.UploadMultipleFilesDataToClient(c, fileVersions[:sliceLength], localFileName, ctx, err)
	conn.Close()

	return &pb.SendGetMultipleFileVersionsRequestToReplicaResponse{
		Status: "Success",
	}, nil
}

func (s *FileGrpcServer) GetFileInformationFromMembers(ctx context.Context, input *pb.GetFileInformationFromMembersRequest) (*pb.GetFileInformationFromMembersResponse, error) {
	defer cleanup()

	return &pb.GetFileInformationFromMembersResponse{
		Files: fileClient.GetUniqueFilesInVM(),
		VmId:  utils.GetVMId(),
	}, nil
}

// *********************************************************************************************************************

// *********************************************  ML GRPC SERVER  *************************************************** //

// *********************************************************************************************************************

func (s *FileGrpcServer) SendJobInformationToCoordinator(ctx context.Context, in *pb.SendJobInformationToCoordinatorRequest) (*pb.SendJobInformationToCoordinatorResponse, error) {

	fileClient.ScheduleJobTasks()
	return &pb.SendJobInformationToCoordinatorResponse{
		Response: "Success",
	}, nil
}

//var wgFetchPredictionDataFile sync.WaitGroup
//
//func getPredictionDataFileCleanup() {
//	wgFetchPredictionDataFile.Done()
//	if r := recover(); r != nil {
//		fmt.Println(r)
//	}
//}

// Sending coordinator information about time taken to run the model
func sendPredictionTimeToCoordinator(endTime time.Duration, model string, results []string) {
	defer cleanup()
	fmt.Println("Done with prediction, sending time to coordinator \n")

	timestamp := time.Now()
	fileString := model + "|" + strconv.FormatInt(timestamp.UnixNano(), 10) + ".txt"
	var response *pb.SendPredictionResultResponse
	recievedResponse := false
	for {
		conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(utils.GetCoordinator()), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("Unable to connect for sending coordinator batch time%v", err)
		}
		c := pb.NewFileServiceClient(conn)
		// fmt.Println("Requested sdfs file name", fileString)
		response, err = c.SendPredictionResult(context.Background(), &pb.SendPredictionResultRequest{BatchTime: float32(endTime.Seconds()), VmAddress: utils.GetVMId(), CurrentModel: model, RequestedSdfsName: fileString})
		if err != nil {
			fmt.Println("Error in sending Prediction time, retrying", err)
		} else {
			recievedResponse = true
		}
		conn.Close()
		if recievedResponse {
			break
		}
		// time.Sleep(1 * time.Second)
	}
	// fmt.Println("Response from coordinator", response.GetVersionedFilename(), response.GetReplicaAddresses())
	writeFileAndPutIntoSdfs(results, response.GetVersionedFilename(), response.GetReplicaAddresses())

	if response.NewModel == utils.RESNET && len(response.GetFilenames()) > 0 {
		fetchFilesAndPredictResnet(response.GetFilenames(), response.GetAddresses())
	}
	if response.NewModel == utils.INCEPTION && len(response.GetFilenames()) > 0 {
		fetchFilesAndPredictInception(response.GetFilenames(), response.GetAddresses())
	}
}

func fetchFilesAndPredictInception(fileNames []string, addresses []string) {
	current := time.Now()
	fmt.Println("\nFetching files from other VMs")
	for _, fileName := range fileNames {
		// wgFetchPredictionDataFile.Add(1)
		validReplicaAdresses := utils.GetReplicaTargets(fileName)
		for _, address := range validReplicaAdresses {
			successfulTransfer := getFilesFromVMs(address, fileName)
			if successfulTransfer {
				break
			}
		}
	}

	// wgFetchPredictionDataFile.Wait()
	fmt.Println("\nTime taken to fetch files from other VMs", time.Since(current))

	results := fileClient.RunInceptionModel(fileNames)
	endTime := time.Since(current)
	fmt.Println("\n Time Inception Model", endTime)
	sendPredictionTimeToCoordinator(endTime, utils.INCEPTION, results)
}

func fetchFilesAndPredictResnet(fileNames []string, addresses []string) {
	current := time.Now()
	fmt.Println("\nFetching files from other VMs")
	for _, fileName := range fileNames {
		// wgFetchPredictionDataFile.Add(1)
		validReplicaAdresses := utils.GetReplicaTargets(fileName)
		for _, address := range validReplicaAdresses {
			successfulTransfer := getFilesFromVMs(address, fileName)
			if successfulTransfer {
				break
			}
		}
	}

	// wgFetchPredictionDataFile.Wait()
	fmt.Println("\nTime taken to fetch files from other VMs", time.Since(current))
	delayTime := time.Since(current)
	fmt.Println("\n\n Time to start prediction for Resnet Model", delayTime)
	fmt.Println("\n\n")
	results := fileClient.RunResnetModel(fileNames)
	endTime := time.Since(current)
	fmt.Println("Time Resnet Model", endTime)
	sendPredictionTimeToCoordinator(endTime, utils.RESNET, results)
}

func getFilesFromVMs(address string, fileName string) bool {
	defer cleanup()
	fmt.Println("Fetching file from VM", address)
	conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(address), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Unable to connect for sending GET file request to replica VM%v", err)
	}
	c := pb.NewFileServiceClient(conn)

	_, err = c.SendGetRequestToReplica(context.Background(), &pb.SendGetRequestToReplicaRequest{RequestedFilename: fileName, LocalFilename: fileName, TargetAddress: utils.GetVMId(), SaveToResults: false})
	if err != nil {
		fmt.Println("Error in sending GET request to replica VM", err)
	}
	fmt.Println("Done fetching file from VM", address)
	conn.Close()
	if err != nil {
		return false
	}
	return true
}

func (s *FileGrpcServer) SendInceptionPredictionTask(ctx context.Context, in *pb.SendPredictionTaskRequest) (*pb.SendPredictionTaskResponse, error) {
	defer cleanup()

	fileNames := in.GetFilenames()
	addresses := in.GetAddresses()

	go fetchFilesAndPredictInception(fileNames, addresses)

	return &pb.SendPredictionTaskResponse{Status: "Predicting"}, nil
}

func (s *FileGrpcServer) SendResnetPredictionTask(ctx context.Context, in *pb.SendPredictionTaskRequest) (*pb.SendPredictionTaskResponse, error) {
	defer cleanup()

	fileNames := in.GetFilenames()
	addresses := in.GetAddresses()

	go fetchFilesAndPredictResnet(fileNames, addresses)

	return &pb.SendPredictionTaskResponse{Status: "Predicting"}, nil
}

func (s *FileGrpcServer) SendPredictionResult(ctx context.Context, in *pb.SendPredictionResultRequest) (*pb.SendPredictionResultResponse, error) {
	defer cleanup()

	batchTime := in.GetBatchTime()
	vmAddress := in.GetVmAddress()
	requestedSdfsName := in.GetRequestedSdfsName()
	var model = in.GetCurrentModel()

	if model == utils.INCEPTION {
		utils.InceptionQueryTimes = append(utils.InceptionQueryTimes, batchTime)
		model = utils.INCEPTION
	}
	if model == utils.RESNET {
		utils.ResnetQueryTimes = append(utils.ResnetQueryTimes, batchTime)
		model = utils.RESNET
	}

	var newModelForVM string
	for modelName, vmList := range utils.VMJobsMap {
		if utils.ContainsVMInList(vmAddress, vmList) {
			if modelName == utils.INCEPTION {
				newModelForVM = utils.INCEPTION
				break
			}
			if modelName == utils.RESNET {
				newModelForVM = utils.RESNET
				break
			}
		}
	}

	var fileList []string

	if len(utils.JobsMap[newModelForVM]) == 0 {

		fmt.Println("\n \n----------------All queries completed------------------------\n \n")

	} else if len(utils.JobsMap[newModelForVM]) == 1 {

		fileList = utils.JobsMap[newModelForVM][0]
		utils.JobsMap[newModelForVM] = [][]string{}
		if newModelForVM == utils.INCEPTION {
			utils.JobsMap[newModelForVM] = utils.TotalInceptionJobsList
		}
		if newModelForVM == utils.RESNET {
			utils.JobsMap[newModelForVM] = utils.TotalResnetJobsList
		}

		fmt.Println("\n \n Jobs List about to end", len(utils.JobsMap[newModelForVM]), "\n")

	} else {

		fileList = utils.JobsMap[newModelForVM][0]
		utils.JobsMap[newModelForVM] = utils.JobsMap[newModelForVM][1:]

	}

	vmAddresses := fileClient.GetVMAddressesForReplica(fileList)

	replicaAddrs := utils.GetReplicaTargets(requestedSdfsName)
	correctFileName := getLatestFileVersion(requestedSdfsName)
	utils.UpdateCoordinatorFileMap(requestedSdfsName, replicaAddrs)

	fileClient.SendInformationToBackUpCoordinator()
	if utils.HasFailed {
		fmt.Println("\n\nCoordinator has failed, checking time taken to send next batch")
		fmt.Println(time.Since(utils.FailureTime))
		fmt.Println("\n\n")
		utils.HasFailed = false
	}
	// fmt.Println("Correct File Name", correctFileName)
	return &pb.SendPredictionResultResponse{Filenames: fileList, Addresses: vmAddresses, NewModel: newModelForVM, VersionedFilename: correctFileName, ReplicaAddresses: replicaAddrs}, nil
}

func writeFileAndPutIntoSdfs(responseList []string, versionedFileName string, replicaAddresses []string) {
	newFile, err := os.Create("temporaryResult.txt")
	if err != nil {
		fmt.Println(err)
		return
	}

	for _, responseElement := range responseList {
		_, err2 := newFile.Write([]byte(responseElement + " , "))
		if err != nil {
			fmt.Println(err2)
		}
	}

	err = newFile.Close()
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("Sending file to servers", replicaAddresses)
	fileClient.SendFiletoReplicas(replicaAddresses, "temporaryResult.txt", versionedFileName)
}

func (s *FileGrpcServer) SendDistributionInfoToBackupCoordinator(ctx context.Context, in *pb.SendDistributionInfoToBackupCoordinatorRequest) (*pb.SendDistributionInfoToBackupCoordinatorResponse, error) {
	defer cleanup()

	resnetJobs := in.GetResnetJobs()
	inceptionJobs := in.GetInceptionJobs()
	resnetVMs := in.GetResnetVMs()
	inceptionVMs := in.GetInceptionVMs()
	totalInceptionJobsList := in.GetTotalInceptionJobsList()
	totalResnetJobsList := in.GetTotalResnetJobsList()

	utils.InceptionQueryRates = in.GetInceptionQueryRates()
	utils.ResnetQueryRates = in.GetResnetQueryRates()
	utils.InceptionQueryTimes = in.GetInceptionQueryTimes()
	utils.ResnetQueryTimes = in.GetResnetQueryTimes()

	utils.JobsMap[utils.INCEPTION] = utils.UnpackList(inceptionJobs)
	utils.JobsMap[utils.RESNET] = utils.UnpackList(resnetJobs)
	utils.TotalInceptionJobsList = utils.UnpackList(totalInceptionJobsList)
	utils.TotalResnetJobsList = utils.UnpackList(totalResnetJobsList)

	utils.VMJobsMap[utils.RESNET] = resnetVMs
	utils.VMJobsMap[utils.INCEPTION] = inceptionVMs
	utils.INCEPTION_BATCH_SIZE = int(in.GetInceptionBatchSize())
	utils.RESNET_BATCH_SIZE = int(in.GetResnetBatchSize())

	return &pb.SendDistributionInfoToBackupCoordinatorResponse{Status: "Succes"}, nil
}

func (s *FileGrpcServer) ReceiveFilesToFetchForResults(ctx context.Context, in *pb.ReceiveFilesToFetchForResultsRequest) (*pb.ReceiveFilesToFetchForResultsResponse, error) {
	defer cleanup()
	fmt.Println("\n \n Starting to fetch files for results \n \n")
	for filename, replicaAddresses := range utils.CoordinatorFileMap {
		if strings.Contains(filename, "INCEPTION") {
			conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(replicaAddresses[0]), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
			if err != nil {
				fmt.Printf("Unable to connect for sending GET file request to replica VM%v", err)
			}
			c := pb.NewFileServiceClient(conn)

			_, err = c.SendGetRequestToReplica(ctx, &pb.SendGetRequestToReplicaRequest{RequestedFilename: filename, LocalFilename: filename, TargetAddress: in.GetAddress(), SaveToResults: true})
			conn.Close()
			if err != nil {
				fmt.Println("Error in sending GET request to replica VM", err)
			}
		}
		if strings.Contains(filename, "RESNET") {
			conn, err := grpc.Dial(utils.GetGRPCMemberFromTimestampedMember(replicaAddresses[0]), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
			if err != nil {
				fmt.Printf("Unable to connect for sending GET file request to replica VM%v", err)
			}
			c := pb.NewFileServiceClient(conn)

			_, err = c.SendGetRequestToReplica(ctx, &pb.SendGetRequestToReplicaRequest{RequestedFilename: filename, LocalFilename: filename, TargetAddress: in.GetAddress(), SaveToResults: true})
			conn.Close()
			if err != nil {
				fmt.Println("Error in sending GET request to replica VM", err)
			}
		}
	}
	fmt.Println("\n \n Done with sending files to ", in.GetAddress())
	return &pb.ReceiveFilesToFetchForResultsResponse{Status: "Success"}, nil
}

func (s *FileGrpcServer) GetJobStatsFromCoordinator(ctx context.Context, in *pb.GetJobStatsFromCoordinatorRequest) (*pb.GetJobStatsFromCoordinatorResponse, error) {
	defer cleanup()
	return &pb.GetJobStatsFromCoordinatorResponse{
		InceptionAverage:              utils.CalculateAvgSpeedPerQuery(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetAverage:                 utils.CalculateAvgSpeedPerQuery(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionMedian:               utils.CalculateMedianSpeed(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetMedian:                  utils.CalculateMedianSpeed(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionStandardDeviation:    utils.CalculateStdDevSpeed(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetStandardDeviation:       utils.CalculateStdDevSpeed(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionNinetyPercentile:     utils.Calculate90PercentileSpeed(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetNinetyPercentile:        utils.Calculate90PercentileSpeed(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionNinetyFivePercentile: utils.Calculate95PercentileSpeed(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetNinetyFivePercentile:    utils.Calculate95PercentileSpeed(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionNinetyNinePercentile: utils.Calculate99PercentileSpeed(utils.InceptionQueryTimes, utils.INCEPTION_BATCH_SIZE),
		ResnetNinetyNinePercentile:    utils.Calculate99PercentileSpeed(utils.ResnetQueryTimes, utils.RESNET_BATCH_SIZE),
		InceptionQueryCount:           int32(utils.TotalInceptionQueryCount()),
		ResnetQueryCount:              int32(utils.TotalResnetQueryCount()),
	}, nil
}
