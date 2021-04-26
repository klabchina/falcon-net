#!/usr/bin/env bash
protoc --go_out=./proto -I=. protocol.proto