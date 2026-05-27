#!/bin/sh
cd scripts || exit;
pipenv shell;

echo "Starting prediction";
pipenv run python3 predict_inception.py;