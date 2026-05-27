# server tools & grpc
from concurrent.futures import ThreadPoolExecutor

from datetime import datetime

from prediction_pb2 import Response
from prediction_pb2_grpc import ClassifierServiceServicer, add_ClassifierServiceServicer_to_server
import logging
import grpc

import torch
from PIL import Image
from torchvision import transforms


#  pipenv run python3 -m grpc_tools.protoc -I../proto ../proto/prediction.proto --python_out=. --grpc_python_out=.
# test_file = "sample.jpg"
PATH_PREFIX = "../testingData/"

inception_model = torch.load('inception_v3.pt')
inception_model.eval()

resnet_model = torch.load('resnet50.pt')
resnet_model.eval()


def predict_inception(filename: str):
    file_with_path = PATH_PREFIX + filename
    print("Predicting for file: " + file_with_path)
    input_image = Image.open(file_with_path).convert('RGB')
    preprocess = transforms.Compose([
        transforms.Resize(299),
        transforms.CenterCrop(299),
        transforms.ToTensor(),
        transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
    ])
    input_tensor = preprocess(input_image)
    input_batch = input_tensor.unsqueeze(0)  # create a mini-batch as expected by the model

    with torch.no_grad():
        output = inception_model(input_batch)

    probabilities = torch.nn.functional.softmax(output[0], dim=0)

    with open("imagenet_classes.txt", "r") as f:
        categories = [s.strip() for s in f.readlines()]

    top_prob, top_catid = torch.topk(probabilities, 1)
    print(categories[top_catid], top_prob.item())
    return f"{categories[top_catid]} {top_prob.item()}"


def predict_resnet(filename: str):
    file_with_path = PATH_PREFIX + filename
    print("Predicting for file: " + file_with_path)
    input_image = Image.open(file_with_path).convert('RGB')
    preprocess = transforms.Compose([
        transforms.Resize(256),
        transforms.CenterCrop(224),
        transforms.ToTensor(),
        transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
    ])
    input_tensor = preprocess(input_image)
    input_batch = input_tensor.unsqueeze(0)  # create a mini-batch as expected by the model

    with torch.no_grad():
        output = resnet_model(input_batch)

    probabilities = torch.nn.functional.softmax(output[0], dim=0)

    with open("imagenet_classes.txt", "r") as f:
        categories = [s.strip() for s in f.readlines()]

    top_prob, top_catid = torch.topk(probabilities, 1)
    print(categories[top_catid], top_prob.item())
    return f"{categories[top_catid]} {top_prob.item()}"


class ClassifierServer(ClassifierServiceServicer):
    def __init__(self):
        print("Starting Classifier")

    def GetInceptionPrediction(self, request, context):
        test_X = request.filenames
        results = []
        print("Inception prediction")
        current_time = datetime.now()
        for test_file in test_X:
            result = predict_inception(test_file)
            results.append(result)
        elapsed_time = datetime.now() - current_time
        print(f"Elapsed time: {elapsed_time}")
        resp = Response(results=results)
        return resp

    def GetResnetPrediction(self, request, context):
        test_X = request.filenames
        results = []
        print("Resnet prediction")
        current_time = datetime.now()
        for test_file in test_X:
            result = predict_resnet(test_file)
            results.append(result)
        elapsed_time = datetime.now() - current_time
        print(f"Elapsed time: {elapsed_time}")
        resp = Response(results=results)
        return resp


if __name__ == '__main__':
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
    )
    server = grpc.server(ThreadPoolExecutor())
    add_ClassifierServiceServicer_to_server(ClassifierServer(), server)
    port = 8080
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    logging.info('server ready on port %r', port)
    server.wait_for_termination()
