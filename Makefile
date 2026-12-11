ifeq ($(OS),Windows_NT)
BASH ?= "C:/Program Files/Git/bin/bash.exe"
else
BASH ?= bash
endif

.PHONY: up down add-group chaos-start chaos-stop chaos-kill-leader

up:
	$(BASH) scripts/up.sh

down:
	$(BASH) scripts/down.sh

add-group:
	$(BASH) scripts/groups.sh add

chaos-start:
	$(BASH) scripts/chaos.sh start

chaos-stop:
	$(BASH) scripts/chaos.sh stop

chaos-kill-leader:
	$(BASH) scripts/chaos.sh kill-leader
