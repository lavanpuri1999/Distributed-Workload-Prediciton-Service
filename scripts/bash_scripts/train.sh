#!/bin/sh
cd scripts || exit;
pipenv install;

echo "Starting training";
pipenv run python3 fetch_inception.py;