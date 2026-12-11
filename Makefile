ifeq ($(OS),Windows_NT)
BASH ?= "C:/Program Files/Git/bin/bash.exe"
else
BASH ?= bash
endif

.PHONY: up down

up:
	$(BASH) scripts/up.sh

down:
	$(BASH) scripts/down.sh
