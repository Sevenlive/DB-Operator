.PHONY: setup-venv run-local apply-crd delete-crd build-image deploy-operator test-deploy clean help helm-lint helm-package

VENV = .venv
PYTHON = $(VENV)/bin/python
PIP = $(VENV)/bin/pip
KOPF = $(VENV)/bin/kopf

help:
	@echo "Available commands:"
	@echo "  setup-venv      - Create virtual environment and install requirements"
	@echo "  apply-crd       - Apply Custom Resource Definition to cluster"
	@echo "  delete-crd      - Delete Custom Resource Definition from cluster"
	@echo "  run-local       - Run the operator locally using Kopf"
	@echo "  test-deploy     - Apply sample database definitions (mysql, postgres, mongodb)"
	@echo "  clean-test      - Delete sample database definitions"
	@echo "  build-image     - Build operator Docker image"
	@echo "  helm-lint       - Lint Helm chart"
	@echo "  helm-package    - Package Helm chart"

setup-venv:
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt

apply-crd:
	kubectl apply -f crd.yaml

delete-crd:
	kubectl delete -f crd.yaml

run-local: apply-crd
	$(KOPF) run operator.py --verbose

test-deploy:
	kubectl apply -f samples/mysql.yaml
	kubectl apply -f samples/postgres.yaml
	kubectl apply -f samples/mongodb.yaml

clean-test:
	kubectl delete -f samples/mysql.yaml --ignore-not-found=true
	kubectl delete -f samples/postgres.yaml --ignore-not-found=true
	kubectl delete -f samples/mongodb.yaml --ignore-not-found=true

build-image:
	docker build -t db-operator:latest .

helm-lint:
	helm lint charts/db-operator

helm-package:
	helm package charts/db-operator -d dist/
