BASH ?= bash

.PHONY: up down

up:
	$(BASH) scripts/up.sh

down:
	$(BASH) scripts/down.sh
