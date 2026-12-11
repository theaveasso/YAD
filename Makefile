ifeq ($(OS),Windows_NT)
BASH ?= "C:/Program Files/Git/bin/bash.exe"
else
BASH ?= bash
endif

.PHONY: up down add-group chaos-start chaos-stop chaos-kill-leader backup restore list-backups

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

backup:
	$(BASH) scripts/backup.sh

list-backups:
	$(BASH) scripts/restore.sh list

restore:
	$(BASH) scripts/restore.sh $(BACKUP)
