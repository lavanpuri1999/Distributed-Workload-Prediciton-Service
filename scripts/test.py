#!/usr/local/bin/python

print("Insidee Python")
import torch

# Load an En-Fr Transformer model trained on WMT'14 data :
en2fr = torch.hub.load('pytorch/fairseq', 'transformer.wmt14.en-fr', tokenizer='moses', bpe='subword_nmt')
print("Finished importing torch")
PATH = "nmt-en2fr.pt"
torch.save(en2fr, PATH)

model = torch.load(PATH)
model.eval()

fr = model.translate('Hello world!', beam=5)
print(fr)