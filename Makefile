ifeq ($(OS),Windows_NT)
BASH ?= "C:/Program Files/Git/bin/bash.exe"
else
BASH ?= bash
endif

.PHONY: up down grafana-password

up:
	$(BASH) scripts/up.sh

down:
	$(BASH) scripts/down.sh

grafana-password:
	@$(BASH) scripts/grafana-password.sh
