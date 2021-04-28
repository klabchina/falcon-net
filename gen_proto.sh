#!/usr/bin/env bash
protoc --go_out=./ -I=. protocol.proto