#!/usr/local/bin/python
from datetime import datetime

import torch
from PIL import Image
from torchvision import transforms

testing_data = "sample.jpg"
PATH = '../IDunnoService/inception_v3.pt'
model = torch.load(PATH)
model.eval()


def predict(filename: str):
    input_image = Image.open(filename).convert('RGB')
    preprocess = transforms.Compose([
        transforms.Resize(299),
        transforms.CenterCrop(299),
        transforms.ToTensor(),
        transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
    ])
    input_tensor = preprocess(input_image)
    input_batch = input_tensor.unsqueeze(0)  # create a mini-batch as expected by the model

    with torch.no_grad():
        output = model(input_batch)

    probabilities = torch.nn.functional.softmax(output[0], dim=0)

    with open("../IDunnoService/imagenet_classes.txt", "r") as f:
        categories = [s.strip() for s in f.readlines()]

    top_prob, top_catid = torch.topk(probabilities, 1)
    print(categories[top_catid], top_prob.item())


current_time = datetime.now()
predict(testing_data)
print(datetime.now() - current_time)
