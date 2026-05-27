import torch
import requests
model = torch.hub.load('pytorch/vision:v0.10.0', 'inception_v3', pretrained=True)
print("Starting download")
PATH = '../IDunnoService/inception_v3.pt'
torch.save(model, PATH)


# Get labels
url = 'https://raw.githubusercontent.com/pytorch/hub/master/imagenet_classes.txt'
response = requests.get(url)
open("../IDunnoService/imagenet_classes.txt", "wb").write(response.content)

print(PATH)
