ifeq ($(OS),Windows_NT)
PYTHON ?= .venv/Scripts/python.exe
else
PYTHON ?= .venv/bin/python
endif

.PHONY: seed test dev dev-backend dev-frontend
seed:
	$(PYTHON) scripts/seed_sample_db.py

test:
	$(PYTHON) -m pytest -q

dev:
	$(PYTHON) scripts/dev.py

dev-backend:
	$(PYTHON) scripts/dev.py backend

dev-frontend:
	$(PYTHON) scripts/dev.py frontend
